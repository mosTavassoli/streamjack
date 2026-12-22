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
import java.util.Optional;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

/**
 * One scheduled trial of the registered plan (studies/share-dlq-fixture/share-dlq-study-plan.md), in order: provision and validate,
 * produce, reject once, infer archival from coordinator lag, snapshot the DLQ before repair, repair, run a same-group
 * replacement for 90 s with sentinels at 5 s and 75 s, then drain the DLQ again (bounded to 30 s).
 *
 * <p>Evidence is kept as it is collected: if a later step fails or throws, the trial is returned with everything
 * observed so far. Missing evidence is INCONCLUSIVE, a demonstrably failed trigger is MISSED, never loss. Repair and
 * replacement run only after archival was inferred, so a repair can never rescue a write that was still pending.
 */
final class ShareDlqTrial {
    static final Duration ARCHIVE_TIMEOUT = Duration.ofSeconds(120);
    static final Duration OBSERVATION = Duration.ofSeconds(90);
    static final Duration DRAIN_TIMEOUT = Duration.ofSeconds(30);
    static final int REPAIRED_MAX_BYTES = 1_048_576;

    enum Status { RESULT, INCONCLUSIVE, MISSED }

    private ShareDlqTrial() {
    }

    static Trial run(Admin admin, KafkaContainer broker, ShareDlqFixture.Arm arm, int number) {
        var t = new Builder(arm.name(), number);
        try {
            collect(t, admin, broker, arm);
        } catch (Exception failure) {
            if (failure instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
            t.inconclusive("runner failure after the evidence above: " + failure);
        }
        return t.build();
    }

    private static void collect(Builder t, Admin admin, KafkaContainer broker, ShareDlqFixture.Arm arm)
            throws Exception {
        String bootstrap = broker.getBootstrapServers();
        // Trials run one at a time on this broker: its log lines after this point belong to this trial.
        int logStart = BrokerLog.lineCount(broker.getLogs());
        t.settings = ShareDlqFixture.provision(admin, broker, arm);
        List<String> setup = setupProblems(t.settings, arm);
        if (!setup.isEmpty()) {
            setup.forEach(problem -> t.missed("setup does not match the arm: " + problem));
            return;
        }
        t.group = t.settings.groupId();
        String dlq = t.settings.dlq().name();
        t.trialId = UUID.randomUUID().toString();
        int size = arm.name().startsWith("L2") ? 65_536 : 256;
        t.source = ShareRejector.produce(bootstrap, t.settings.source().name(), t.trialId,
                ShareRejector.payload(size));

        // The original consumer is closed when rejectFirst returns: it is stopped before its replacement starts.
        t.rejection = ShareRejector.rejectFirst(bootstrap, t.group, t.source, Duration.ofSeconds(60));
        if (!t.rejection.acquired()) {
            t.inconclusive("the study record was not acquired within 60 s");
            return;
        }
        var first = t.rejection.deliveries().stream().filter(ShareRejector.Delivery::target).toList();
        if (first.size() != 1 || !Integer.valueOf(1).equals(first.getFirst().deliveryCount())) {
            t.missed("the REJECT was not applied to a single first acquisition: " + t.rejection.deliveries());
            return;
        }
        if (t.rejection.commitResults().isEmpty()) {
            // No partition result is missing evidence, not a demonstrated failure.
            t.inconclusive("the explicit REJECT commit returned no partition result");
            return;
        }
        if (!t.rejection.commitResults().values().stream().allMatch("OK"::equals)) {
            t.missed("the explicit REJECT commit reported a failure: " + t.rejection.commitResults());
            return;
        }

        t.archive = ArchiveEvidence.await(admin, t.group, t.source, ARCHIVE_TIMEOUT);
        // The broker's DLQ error lines for this trial, recorded separately from archival.
        t.brokerLogBeforeRepair = BrokerLog.correlated(broker.getLogs(), logStart, List.of(t.group, dlq,
                t.settings.source().name()));
        if (t.archive.verdict() != ArchiveEvidence.Verdict.ARCHIVED_INFERRED) {
            // Do not repair or replace: that could rescue a pending write. Keep what the DLQ shows now.
            t.inconclusive("archival not inferred: " + t.archive.verdict());
            t.beforeRepair = dlqState(admin, bootstrap, dlq, t.source, t.group);
            return;
        }
        t.beforeRepair = dlqState(admin, bootstrap, dlq, t.source, t.group);
        if (t.beforeRepair.exists() && !t.beforeRepair.drain().complete()) {
            t.inconclusive("the DLQ drain before repair did not reach the end offset");
        }
        if (arm == ShareDlqFixture.Arm.L1c) {
            t.autoCreated = autoCreated(admin, dlq);
            if (!t.autoCreated.verified()) {
                t.inconclusive("auto-created destination not verified: " + t.autoCreated);
            }
        }
        t.repair = repair(admin, arm, dlq);
        if (!t.repair.verified()) {
            t.inconclusive("repair not verified: " + t.repair);
            return;
        }
        // The state belongs to the builder, so redeliveries and sentinels seen before a failure are kept.
        t.replacementState = new ReplacementState();
        replace(admin, bootstrap, t.group, t.source, t.replacementState);
        t.replacement = t.replacementState.result(t.replacementState.assignedAt != null);
        if (!t.replacement.assigned()) {
            t.inconclusive("the replacement was not assigned the partition");
        } else if (!t.replacement.sentinelsAccepted()) {
            t.inconclusive("sentinels not both delivered and accepted: " + t.replacement.sentinels());
        }
        t.afterObservation = dlqState(admin, bootstrap, dlq, t.source, t.group);
        if (!t.afterObservation.exists() || !t.afterObservation.drain().complete()) {
            t.inconclusive("the final DLQ drain was incomplete or the destination is missing");
        }
        t.brokerLogFinal = BrokerLog.correlated(broker.getLogs(), logStart, List.of(t.group, dlq,
                t.settings.source().name()));
    }

    /** The provisioned settings, read back via Admin, must match the arm before any record is produced. */
    static List<String> setupProblems(ShareDlqFixture.Snapshot settings, ShareDlqFixture.Arm arm) {
        List<String> problems = new ArrayList<>();
        boolean dlqExpected = arm.dlqMaxBytes != null;
        if (settings.dlq().exists() != dlqExpected) {
            problems.add("DLQ exists=" + settings.dlq().exists() + ", expected " + dlqExpected);
        }
        if (dlqExpected && settings.dlq().exists()) {
            var max = settings.dlq().configs().get(ShareDlqFixture.MAX_BYTES);
            if (max == null || !arm.dlqMaxBytes.toString().equals(max.value())) {
                problems.add("DLQ max.message.bytes=" + max + ", expected " + arm.dlqMaxBytes);
            }
            var optIn = settings.dlq().configs().get(ShareDlqFixture.DLQ_OPT_IN);
            if (optIn == null || !"true".equals(optIn.value())) {
                problems.add("DLQ opt-in=" + optIn);
            }
        }
        var copy = settings.groupConfigs().get(ShareDlqFixture.DLQ_COPY);
        if (copy == null || !Boolean.toString(arm.copy).equals(copy.value())) {
            problems.add("copy=" + copy + ", expected " + arm.copy);
        }
        var autoCreate = settings.clusterConfigs().get(ShareDlqFixture.DLQ_AUTO_CREATE);
        if (autoCreate == null || !Boolean.toString(arm.autoCreate).equals(autoCreate.value())) {
            problems.add("DLQ auto-create=" + autoCreate + ", expected " + arm.autoCreate);
        }
        if (settings.source().partitions().size() != 1) {
            problems.add("source partitions=" + settings.source().partitions().size());
        }
        return problems;
    }

    private static DlqState dlqState(Admin admin, String bootstrap, String dlq, ShareRejector.Source source,
            String group) throws Exception {
        if (!exists(admin, dlq)) {
            return new DlqState(false, null, null);
        }
        var drain = DlqObserver.drain(bootstrap, dlq, DRAIN_TIMEOUT);
        // Every destination in this study is dedicated to one trial's group.
        return new DlqState(true, drain, DlqObserver.classify(drain, source, group, true));
    }

    private static AutoCreated autoCreated(Admin admin, String dlq) throws Exception {
        if (!exists(admin, dlq)) {
            return new AutoCreated(false, 0, null);
        }
        int partitions = admin.describeTopics(List.of(dlq)).allTopicNames().get(25, TimeUnit.SECONDS).get(dlq)
                .partitions().size();
        String optIn = admin.describeConfigs(List.of(new ConfigResource(ConfigResource.Type.TOPIC, dlq))).all()
                .get(25, TimeUnit.SECONDS).values().iterator().next().get(ShareDlqFixture.DLQ_OPT_IN).value();
        return new AutoCreated(true, partitions, optIn);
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
            return new Repair("none (destination unchanged)", true, null);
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
     * after assignment and accepted. A redelivered original must be acknowledged in explicit mode; it is released
     * and every such release is recorded as an intervention, because releases count toward the delivery limit.
     */
    private static void replace(Admin admin, String bootstrap, String group, ShareRejector.Source source,
            ReplacementState state) throws Exception {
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
        try (var consumer = new KafkaShareConsumer<byte[], byte[]>(config);
             var producer = new KafkaProducer<byte[], byte[]>(producerConfig)) {
            consumer.subscribe(List.of(source.topic()));
            long assignDeadline = System.nanoTime() + Duration.ofSeconds(60).toNanos();
            while (state.assignedAt == null && System.nanoTime() < assignDeadline) {
                handle(consumer.poll(Duration.ofMillis(500)), consumer, source, state);
                if (owns(admin, group, partition)) {
                    state.assignedAt = System.nanoTime();
                }
            }
            if (state.assignedAt == null) {
                return;
            }
            for (long sendAt : new long[] {5, 75}) {
                long at = state.assignedAt + TimeUnit.SECONDS.toNanos(sendAt);
                while (System.nanoTime() < at) {
                    handle(consumer.poll(Duration.ofMillis(500)), consumer, source, state);
                }
                String key = "sentinel-" + sendAt + "s";
                var sent = producer.send(new ProducerRecord<>(source.topic(), source.partition(),
                        key.getBytes(StandardCharsets.US_ASCII), key.getBytes(StandardCharsets.US_ASCII)))
                        .get(30, TimeUnit.SECONDS);
                state.sentinels.put(key, new Sentinel(sent.offset(), state.elapsedMillis(), null, null));
            }
            long end = state.assignedAt + OBSERVATION.toNanos();
            while (System.nanoTime() < end) {
                handle(consumer.poll(Duration.ofMillis(500)), consumer, source, state);
            }
        }
    }

    /** Acknowledges this poll's records and commits only when this poll staged acknowledgements. */
    private static void handle(Iterable<ConsumerRecord<byte[], byte[]>> records,
            KafkaShareConsumer<byte[], byte[]> consumer, ShareRejector.Source source, ReplacementState state) {
        Map<String, Long> acceptedNow = new TreeMap<>();
        boolean staged = false;
        for (var record : records) {
            staged = true;
            if (record.offset() == source.offset() && record.partition() == source.partition()) {
                state.originals.add(new ShareRejector.Delivery(record.partition(), record.offset(),
                        record.deliveryCount().map(Short::intValue).orElse(null), true));
                consumer.acknowledge(record, AcknowledgeType.RELEASE);
                state.interventions.add("released redelivered original (delivery "
                        + record.deliveryCount().orElse(null) + ") at " + state.elapsedMillis() + " ms");
            } else {
                String key = record.key() == null ? "" : new String(record.key(), StandardCharsets.US_ASCII);
                consumer.acknowledge(record, AcknowledgeType.ACCEPT);
                acceptedNow.put(key, record.offset());
            }
        }
        if (!staged) {
            return;
        }
        var results = consumer.commitSync(Duration.ofSeconds(30));
        String key = source.topic() + "-" + source.partition();
        Optional<String> partitionResult = results.entrySet().stream()
                .filter(e -> (e.getKey().topic() + "-" + e.getKey().partition()).equals(key))
                .map(e -> e.getValue().map(err -> err.getClass().getSimpleName() + ": " + err.getMessage())
                        .orElse("OK"))
                .findFirst();
        acceptedNow.forEach((sentinelKey, offset) -> {
            var sentinel = state.sentinels.get(sentinelKey);
            if (sentinel != null && sentinel.offset() == offset) {
                state.sentinels.put(sentinelKey, new Sentinel(offset, sentinel.sentAtMillis(), state.elapsedMillis(),
                        partitionResult.orElse("no result for the partition")));
            } else {
                state.interventions.add("accepted unexpected record " + sentinelKey + "@" + offset);
            }
        });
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

    private static final class ReplacementState {
        Long assignedAt;
        final Map<String, Sentinel> sentinels = new TreeMap<>();
        final List<ShareRejector.Delivery> originals = new ArrayList<>();
        final List<String> interventions = new ArrayList<>();

        Long elapsedMillis() {
            return assignedAt == null ? null : TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - assignedAt);
        }

        Replacement result(boolean assigned) {
            return new Replacement(assigned, Map.copyOf(sentinels), List.copyOf(originals), List.copyOf(interventions));
        }
    }

    /** Collects evidence step by step, so a failure keeps everything observed before it. */
    private static final class Builder {
        final String arm;
        final int number;
        final List<String> reasons = new ArrayList<>();
        boolean missed;
        String trialId;
        String group;
        ShareDlqFixture.Snapshot settings;
        ShareRejector.Source source;
        ShareRejector.Rejection rejection;
        ArchiveEvidence.Result archive;
        DlqState beforeRepair;
        AutoCreated autoCreated;
        Repair repair;
        Replacement replacement;
        ReplacementState replacementState;
        DlqState afterObservation;
        List<String> brokerLogBeforeRepair;
        List<String> brokerLogFinal;

        Builder(String arm, int number) {
            this.arm = arm;
            this.number = number;
        }

        void missed(String reason) {
            missed = true;
            reasons.add(reason);
        }

        void inconclusive(String reason) {
            reasons.add(reason);
        }

        Trial build() {
            if (replacement == null && replacementState != null) {
                // The replacement failed part-way: keep what it observed.
                replacement = replacementState.result(replacementState.assignedAt != null);
            }
            Status status = missed ? Status.MISSED : reasons.isEmpty() ? Status.RESULT : Status.INCONCLUSIVE;
            // Observed positives are kept even on partial trials.
            DlqState latest = afterObservation != null ? afterObservation : beforeRepair;
            var outcome = latest == null || latest.classification() == null ? null
                    : latest.classification().outcome();
            return new Trial(arm, number, trialId, group, source, status, List.copyOf(reasons), settings, rejection,
                    archive, beforeRepair, autoCreated, repair, replacement, afterObservation, outcome,
                    replacement == null ? null : replacement.originalRedeliveries(),
                    brokerLogBeforeRepair, brokerLogFinal,
                    brokerLogBeforeRepair != null && BrokerLog.reportsDlqFailure(brokerLogBeforeRepair));
        }
    }

    record DlqState(boolean exists, DlqObserver.Drain drain, DlqObserver.Classification classification) {
    }

    record AutoCreated(boolean exists, int partitions, String optIn) {
        boolean verified() {
            return exists && partitions >= 1 && "true".equals(optIn);
        }
    }

    record Repair(String action, boolean verified, Map<String, String> effective) {
    }

    /** {@code sentAtMillis}/{@code acceptedAtMillis}: time after the replacement's assignment. */
    record Sentinel(long offset, Long sentAtMillis, Long acceptedAtMillis, String commitResult) {
        boolean accepted() {
            return acceptedAtMillis != null && "OK".equals(commitResult);
        }
    }

    record Replacement(boolean assigned, Map<String, Sentinel> sentinels,
                       List<ShareRejector.Delivery> originalRedeliveries, List<String> interventions) {
        boolean sentinelsAccepted() {
            return sentinels.size() == 2 && sentinels.values().stream().allMatch(Sentinel::accepted);
        }
    }

    record Trial(String arm, int number, String trialId, String group, ShareRejector.Source source, Status status,
                 List<String> reasons, ShareDlqFixture.Snapshot settings, ShareRejector.Rejection rejection,
                 ArchiveEvidence.Result archive, DlqState beforeRepair, AutoCreated autoCreated, Repair repair,
                 Replacement replacement, DlqState afterObservation, DlqObserver.Outcome dlqOutcome,
                 List<ShareRejector.Delivery> sameGroupRedeliveries, List<String> brokerLogBeforeRepair,
                 List<String> brokerLogFinal, boolean brokerReportedDlqFailure) {
    }
}
