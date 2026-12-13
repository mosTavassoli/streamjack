package io.github.mostavassoli.streamjack.sharedlq;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AlterConfigOp;
import org.apache.kafka.clients.admin.ConfigEntry;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.AcknowledgeType;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaShareConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.common.errors.UnknownTopicOrPartitionException;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.testcontainers.kafka.KafkaContainer;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

/**
 * One scheduled trial of the registered plan (docs/share-dlq-study-plan.md), in order: provision, produce, reject
 * once, infer archival from coordinator lag, snapshot the DLQ before repair, repair, run a same-group replacement
 * for 90 s with sentinels at 5 s and 75 s, then drain the DLQ again (bounded to 30 s). Every step's evidence is
 * kept; classification never turns missing evidence into loss.
 */
final class ShareDlqTrial {
    static final Duration ARCHIVE_TIMEOUT = Duration.ofSeconds(120);
    static final Duration OBSERVATION = Duration.ofSeconds(90);
    static final Duration DRAIN_TIMEOUT = Duration.ofSeconds(30);
    static final int REPAIRED_MAX_BYTES = 1_048_576;

    enum Status { RESULT, INCONCLUSIVE, MISSED }

    private ShareDlqTrial() {
    }

    static Trial run(Admin admin, KafkaContainer broker, ShareDlqFixture.Arm arm, int number) throws Exception {
        String bootstrap = broker.getBootstrapServers();
        var snapshot = ShareDlqFixture.provision(admin, broker, arm);
        String group = snapshot.groupId();
        String dlq = snapshot.dlq().name();
        List<String> reasons = new ArrayList<>();
        String trialId = UUID.randomUUID().toString();
        int size = arm.name().startsWith("L2") ? 65_536 : 256;
        var source = ShareRejector.produce(bootstrap, snapshot.source().name(), trialId, ShareRejector.payload(size));

        // The original consumer is closed when rejectFirst returns: it is stopped before its replacement starts.
        var rejection = ShareRejector.rejectFirst(bootstrap, group, source, Duration.ofSeconds(60));
        boolean triggered = rejection.acquired() && rejection.deliveries().size() == 1
                && Integer.valueOf(1).equals(rejection.deliveries().getFirst().deliveryCount())
                && !rejection.commitResults().isEmpty()
                && rejection.commitResults().values().stream().allMatch("OK"::equals);
        if (!triggered) {
            reasons.add("explicit REJECT on the first acquisition was not confirmed: " + rejection);
            return new Trial(arm.name(), number, trialId, group, source, Status.MISSED, reasons, snapshot,
                    rejection, null, null, null, null, null, null, null);
        }

        var archive = ArchiveEvidence.await(admin, group, source, ARCHIVE_TIMEOUT);
        if (archive.verdict() != ArchiveEvidence.Verdict.ARCHIVED_INFERRED) {
            reasons.add("archival not inferred: " + archive.verdict());
        }
        boolean dedicated = true;
        var beforeRepair = dlqState(admin, bootstrap, dlq, source, group, dedicated);
        Repair repair = repair(admin, arm, dlq);
        if (!repair.verified()) {
            reasons.add("repair not verified: " + repair);
        }
        var replacement = replace(admin, bootstrap, group, source);
        if (!replacement.assigned()) {
            reasons.add("replacement was not assigned the partition");
        }
        if (!replacement.sentinelsAccepted()) {
            reasons.add("sentinels not both delivered and accepted: " + replacement.sentinels());
        }
        var afterObservation = dlqState(admin, bootstrap, dlq, source, group, dedicated);
        if (!afterObservation.exists() || !afterObservation.drain().complete()) {
            reasons.add("final DLQ drain incomplete or destination missing after repair");
        }
        Status status = reasons.isEmpty() ? Status.RESULT : Status.INCONCLUSIVE;
        var outcome = afterObservation.classification() == null ? null : afterObservation.classification().outcome();
        return new Trial(arm.name(), number, trialId, group, source, status, reasons, snapshot, rejection, archive,
                beforeRepair, repair, replacement, afterObservation, outcome,
                replacement.originalRedeliveries());
    }

    /** Existence, end offset and classified rows of the DLQ; a missing topic is recorded, not drained. */
    private static DlqState dlqState(Admin admin, String bootstrap, String dlq, ShareRejector.Source source,
            String group, boolean dedicated) throws Exception {
        if (!exists(admin, dlq)) {
            return new DlqState(false, null, null);
        }
        var drain = DlqObserver.drain(bootstrap, dlq, DRAIN_TIMEOUT);
        return new DlqState(true, drain, DlqObserver.classify(drain, source, group, dedicated));
    }

    /** L1: create the valid opted-in destination. L2 and L2e: raise the limit to 1 MiB. Others unchanged. */
    private static Repair repair(Admin admin, ShareDlqFixture.Arm arm, String dlq) throws Exception {
        String action;
        if (arm == ShareDlqFixture.Arm.L1) {
            action = "create";
            admin.createTopics(List.of(new NewTopic(dlq, 1, (short) 1).configs(Map.of("cleanup.policy", "delete",
                    ShareDlqFixture.DLQ_OPT_IN, "true", ShareDlqFixture.MAX_BYTES,
                    Integer.toString(REPAIRED_MAX_BYTES))))).all().get(25, TimeUnit.SECONDS);
        } else if (arm == ShareDlqFixture.Arm.L2 || arm == ShareDlqFixture.Arm.L2e) {
            action = "raise max.message.bytes";
            var resource = new ConfigResource(ConfigResource.Type.TOPIC, dlq);
            admin.incrementalAlterConfigs(Map.of(resource, List.of(new AlterConfigOp(new ConfigEntry(
                    ShareDlqFixture.MAX_BYTES, Integer.toString(REPAIRED_MAX_BYTES)), AlterConfigOp.OpType.SET))))
                    .all().get(25, TimeUnit.SECONDS);
        } else {
            return new Repair("none", true, null);
        }
        if (!exists(admin, dlq)) {
            return new Repair(action, false, null);
        }
        var config = admin.describeConfigs(List.of(new ConfigResource(ConfigResource.Type.TOPIC, dlq))).all()
                .get(25, TimeUnit.SECONDS).values().iterator().next();
        String maxBytes = config.get(ShareDlqFixture.MAX_BYTES).value();
        String optIn = config.get(ShareDlqFixture.DLQ_OPT_IN).value();
        boolean verified = Integer.toString(REPAIRED_MAX_BYTES).equals(maxBytes) && "true".equals(optIn);
        return new Repair(action, verified, Map.of(ShareDlqFixture.MAX_BYTES, maxBytes,
                ShareDlqFixture.DLQ_OPT_IN, optIn));
    }

    /**
     * Same-group replacement: waits for its assignment, then polls for 90 s. Sentinels are sent at 5 s and 75 s
     * after assignment and accepted; a redelivery of the original is recorded and released untouched.
     */
    private static Replacement replace(Admin admin, String bootstrap, String group, ShareRejector.Source source)
            throws Exception {
        var partition = new TopicPartition(source.topic(), source.partition());
        Map<String, Object> config = Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap,
                ConsumerConfig.GROUP_ID_CONFIG, group,
                ConsumerConfig.SHARE_ACKNOWLEDGEMENT_MODE_CONFIG, "explicit",
                ConsumerConfig.MAX_PARTITION_FETCH_BYTES_CONFIG, Integer.toString(2 * 1024 * 1024),
                ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName(),
                ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        Map<String, Object> producerConfig = Map.of(
                ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap,
                ProducerConfig.ACKS_CONFIG, "all",
                ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName(),
                ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        Map<String, Sentinel> sentinels = new TreeMap<>();
        List<ShareRejector.Delivery> originals = new ArrayList<>();
        try (var consumer = new KafkaShareConsumer<byte[], byte[]>(config);
             var producer = new KafkaProducer<byte[], byte[]>(producerConfig)) {
            consumer.subscribe(List.of(source.topic()));
            long assignDeadline = System.nanoTime() + Duration.ofSeconds(60).toNanos();
            Long assignedAt = null;
            while (assignedAt == null && System.nanoTime() < assignDeadline) {
                handle(consumer.poll(Duration.ofMillis(500)), consumer, source, sentinels, originals);
                if (owns(admin, group, partition)) {
                    assignedAt = System.nanoTime();
                }
            }
            if (assignedAt == null) {
                return new Replacement(false, Map.copyOf(sentinels), List.copyOf(originals));
            }
            long end = assignedAt + OBSERVATION.toNanos();
            for (long sendAt : new long[] {5, 75}) {
                long at = assignedAt + TimeUnit.SECONDS.toNanos(sendAt);
                while (System.nanoTime() < at) {
                    handle(consumer.poll(Duration.ofMillis(500)), consumer, source, sentinels, originals);
                }
                String key = "sentinel-" + sendAt + "s";
                var sent = producer.send(new ProducerRecord<>(source.topic(), source.partition(),
                        key.getBytes(StandardCharsets.US_ASCII), key.getBytes(StandardCharsets.US_ASCII)))
                        .get(30, TimeUnit.SECONDS);
                sentinels.put(key, new Sentinel(sent.offset(), false, null));
            }
            while (System.nanoTime() < end) {
                handle(consumer.poll(Duration.ofMillis(500)), consumer, source, sentinels, originals);
            }
        }
        return new Replacement(true, Map.copyOf(sentinels), List.copyOf(originals));
    }

    private static void handle(Iterable<ConsumerRecord<byte[], byte[]>> records,
            KafkaShareConsumer<byte[], byte[]> consumer, ShareRejector.Source source,
            Map<String, Sentinel> sentinels, List<ShareRejector.Delivery> originals) {
        Set<String> accepted = new java.util.HashSet<>();
        for (var record : records) {
            if (record.offset() == source.offset() && record.partition() == source.partition()) {
                originals.add(new ShareRejector.Delivery(record.partition(), record.offset(),
                        record.deliveryCount().map(Short::intValue).orElse(null), true));
                consumer.acknowledge(record, AcknowledgeType.RELEASE);
            } else {
                String key = record.key() == null ? "" : new String(record.key(), StandardCharsets.US_ASCII);
                consumer.acknowledge(record, AcknowledgeType.ACCEPT);
                accepted.add(key);
            }
        }
        if (accepted.isEmpty() && originals.isEmpty()) {
            return;
        }
        var results = consumer.commitSync(Duration.ofSeconds(30));
        boolean ok = !results.isEmpty() && results.values().stream().allMatch(java.util.Optional::isEmpty);
        for (String key : accepted) {
            var sentinel = sentinels.get(key);
            if (sentinel != null) {
                sentinels.put(key, new Sentinel(sentinel.offset(), ok, ok ? "OK" : results.toString()));
            }
        }
    }

    private static boolean owns(Admin admin, String group, TopicPartition partition) throws Exception {
        var description = admin.describeShareGroups(List.of(group)).describedGroups().get(group)
                .get(25, TimeUnit.SECONDS);
        return description.members().stream().anyMatch(m -> m.assignment().topicPartitions().contains(partition));
    }

    private static boolean exists(Admin admin, String topic) throws Exception {
        try {
            admin.describeTopics(List.of(topic)).allTopicNames().get(25, TimeUnit.SECONDS);
            return true;
        } catch (ExecutionException e) {
            if (e.getCause() instanceof UnknownTopicOrPartitionException) {
                return false;
            }
            throw e;
        }
    }

    record DlqState(boolean exists, DlqObserver.Drain drain, DlqObserver.Classification classification) {
    }

    record Repair(String action, boolean verified, Map<String, String> effective) {
    }

    record Sentinel(long offset, boolean accepted, String commitResult) {
    }

    record Replacement(boolean assigned, Map<String, Sentinel> sentinels,
                       List<ShareRejector.Delivery> originalRedeliveries) {
        boolean sentinelsAccepted() {
            return sentinels.size() == 2 && sentinels.values().stream().allMatch(Sentinel::accepted);
        }
    }

    record Trial(String arm, int number, String trialId, String group, ShareRejector.Source source, Status status,
                 List<String> reasons, ShareDlqFixture.Snapshot settings, ShareRejector.Rejection rejection,
                 ArchiveEvidence.Result archive, DlqState beforeRepair, Repair repair, Replacement replacement,
                 DlqState afterObservation, DlqObserver.Outcome dlqOutcome,
                 List<ShareRejector.Delivery> sameGroupRedeliveries) {
    }
}
