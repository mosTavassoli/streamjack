package io.github.mostavassoli.streamjack.lossfuzzer;

import static io.github.mostavassoli.streamjack.core.history.HistoryEvent.Type.*;
import static io.github.mostavassoli.streamjack.lossfuzzer.LossHistory.AFTER;
import static io.github.mostavassoli.streamjack.lossfuzzer.LossHistory.BEFORE;
import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import io.github.mostavassoli.streamjack.core.check.delivery.DeliveryChecks;
import io.github.mostavassoli.streamjack.core.check.delivery.DeliveryChecks.RecordResult;
import io.github.mostavassoli.streamjack.core.check.delivery.DeliveryChecks.Result;
import io.github.mostavassoli.streamjack.core.check.delivery.DeliveryChecks.Verdict;
import io.github.mostavassoli.streamjack.core.history.HistoryEvent;
import io.github.mostavassoli.streamjack.core.history.HistoryEvent.Coordinates;
import io.github.mostavassoli.streamjack.core.history.HistoryReader;
import io.smallrye.reactive.messaging.kafka.KafkaConnector;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.MemberDescription;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;
import org.testcontainers.kafka.KafkaContainer;

/**
 * Kills a SmallRye Kafka consumer mid-flight, restarts it in the same group, and checks where every record ended up.
 *
 * <p>Both cases use {@code failure-strategy=delayed-retry-topic} (one retry topic, one retry, a dead-letter topic) and
 * the default throttled commit strategy, and send the same four records in the same order. They differ only in
 * processing: {@code control-sequential} handles one message at a time, {@code retry-in-flight} handles them
 * concurrently. Every record is expected to be processed: each {@code fail-*} record fails once and succeeds on its
 * retry.
 *
 * <p>The evidence for each record (attempts before the kill and after the restart, retry-topic offset, dead-letter
 * topic, committed offsets of both groups) is written as a delivery history alongside the reports and application
 * logs in {@code target/loss-fuzzer/}. The assertions describe what was observed
 * with SmallRye Reactive Messaging 5.0.0 (smallrye/smallrye-reactive-messaging#3655); a fix is expected to change the
 * {@code retry-in-flight} outcome.
 */
class LossExperimentIT {

    static final List<String> SEND_ORDER = List.of("fail-slow", "fail-fast", "fast-ok", "slow-ok");
    static final Duration CRASH_AFTER = Duration.ofSeconds(4);
    static final Duration QUIET = Duration.ofMillis(Workload.SLOW_MILLIS + 5_000);
    static final String MAIN_GROUP_SUFFIX = "-group";
    static final String RETRY_GROUP_PREFIX = "kafka-delayed-retry-topic-";

    private final Path app = Path.of(System.getProperty("loss.app.jar", "target/quarkus-app/quarkus-run.jar"));
    private final Path work = Path.of(System.getProperty("loss.work.dir", "target/loss-fuzzer"));

    record Case(String name, String channel) {
    }

    record RecordEvidence(String payload, long sourceOffset, int effects, int attemptsBeforeKill,
            int attemptsAfterRestart, Long retryOffset, boolean deadLettered) {
    }

    record CaseEvidence(String name, String processing, Map<String, Long> committedBeforeKill,
            Map<String, Long> committedAfterRestart, List<RecordEvidence> records, String logBeforeKill,
            String logAfterRestart, Result delivery, String historyFile) {
    }

    @Test
    void killMidFlightAndRestart() throws Exception {
        Files.createDirectories(work);
        List<CaseEvidence> cases = new ArrayList<>();
        try (KafkaContainer kafka = new KafkaContainer("apache/kafka:4.2.1")) {
            kafka.start();
            cases.add(run(kafka.getBootstrapServers(), new Case("control-sequential", "seq")));
            cases.add(run(kafka.getBootstrapServers(), new Case("retry-in-flight", "par")));
        }
        writeReport(cases);
        for (CaseEvidence c : cases) {
            assertThat(c.delivery().completenessReasons()).as("%s completeness", c.name()).isEmpty();
            assertThat(c.delivery().unsettledRecordIds()).as("%s unsettled", c.name()).isEmpty();
            assertThat(c.delivery().records()).extracting(RecordResult::recordId)
                    .containsExactlyElementsOf(SEND_ORDER);
            for (RecordResult r : c.delivery().records()) {
                boolean expectedMissing = c.name().equals("retry-in-flight") && r.recordId().equals("fail-slow");
                assertThat(r.verdict()).as("%s/%s: %s, events %s", c.name(), r.recordId(), r.message(),
                        r.eventSequences()).isEqualTo(expectedMissing ? Verdict.FAIL : Verdict.PASS);
                if (!expectedMissing) {
                    assertThat(record(c, r.recordId()).effects()).as("%s/%s effects", c.name(), r.recordId())
                            .isPositive();
                }
            }
        }

        CaseEvidence inFlight = cases.get(1);
        RecordEvidence failSlow = record(inFlight, "fail-slow");
        assertThat(failSlow.retryOffset()).as("fail-slow was being retried when the process was killed").isNotNull();
        assertThat(failSlow.attemptsAfterRestart()).as("fail-slow is not delivered again after the restart").isZero();
        assertThat(failSlow.deadLettered()).as("fail-slow is not on the dead-letter topic").isFalse();
        assertThat(inFlight.committedBeforeKill().get("retry"))
                .as("the retry group had committed past fail-slow's retry record before the kill")
                .isGreaterThan(failSlow.retryOffset());
    }

    private CaseEvidence run(String bootstrap, Case c) throws Exception {
        String topic = c.name() + "-in";
        String retryTopic = topic + "_retry_1000";
        String dlq = topic + "_dlq";
        String group = c.name() + MAIN_GROUP_SUFFIX;
        String retryGroup = RETRY_GROUP_PREFIX + group;
        try (Admin admin = admin(bootstrap)) {
            admin.createTopics(List.of(new NewTopic(topic, 1, (short) 1), new NewTopic(retryTopic, 1, (short) 1),
                    new NewTopic(dlq, 1, (short) 1))).all().get(30, TimeUnit.SECONDS);
        }
        String p = "-Dmp.messaging.incoming." + c.channel() + ".";
        List<String> props = List.of("-Dkafka.bootstrap.servers=" + bootstrap, p + "enabled=true", p + "topic=" + topic,
                p + "group.id=" + group, p + "failure-strategy=delayed-retry-topic",
                p + "delayed-retry-topic.topics=" + retryTopic, p + "delayed-retry-topic.max-retries=1",
                p + "dead-letter-queue.topic=" + dlq,
                // A short session timeout lets the restarted process get the partition soon after the kill.
                p + "session.timeout.ms=6000", p + "heartbeat.interval.ms=1000");
        Path log1 = work.resolve(c.name() + "-before-kill.log");
        Path log2 = work.resolve(c.name() + "-after-restart.log");
        Path events1 = work.resolve(c.name() + "-" + BEFORE + ".jsonl");
        Path events2 = work.resolve(c.name() + "-" + AFTER + ".jsonl");
        Files.writeString(events1, "");
        Files.writeString(events2, "");

        Map<String, Coordinates> originals = new LinkedHashMap<>();
        List<String> reasons = new ArrayList<>();
        Map<String, Long> committedBefore;
        Map<String, Long> committedAfter;
        Process first = null;
        Process second = null;
        try {
            first = start(props, log1, events1, BEFORE);
            await(log1, "Installed features", Duration.ofSeconds(90));
            Thread.sleep(3000);
            try (KafkaProducer<String, String> producer = new KafkaProducer<>(Map.of("bootstrap.servers", bootstrap,
                    "key.serializer", StringSerializer.class, "value.serializer", StringSerializer.class))) {
                for (String payload : SEND_ORDER) {
                    var sent = producer.send(new ProducerRecord<>(topic, 0, payload, payload)).get(10, TimeUnit.SECONDS);
                    originals.put(payload, new Coordinates(sent.topic(), sent.partition(), sent.offset()));
                }
            }
            Thread.sleep(CRASH_AFTER.toMillis());
            Set<String> ownersBefore = owners(bootstrap, group, topic);
            Set<String> retryOwnersBefore = owners(bootstrap, retryGroup, retryTopic);
            assertThat(retryOwnersBefore).as("%s retry partition owner before the kill", c.name()).isNotEmpty();
            committedBefore = committed(bootstrap, group, topic, retryTopic);
            first.destroyForcibly().waitFor();

            second = start(props, log2, events2, AFTER);
            await(log2, "Installed features", Duration.ofSeconds(90));
            awaitReassigned(bootstrap, group, topic, ownersBefore);
            awaitReassigned(bootstrap, retryGroup, retryTopic, retryOwnersBefore);
            if (!awaitQuiet(events2, second)) {
                reasons.add("restarted consumer exited or did not become quiet before the deadline");
            }
            committedAfter = committed(bootstrap, group, topic, retryTopic);
        } finally {
            for (Process process : new Process[] { first, second }) {
                if (process != null) {
                    process.destroyForcibly().waitFor();
                }
            }
        }

        String before = read(log1);
        String after = read(log2);
        List<String> deadLetters = deadLetterKeys(bootstrap, dlq, reasons);
        var collector = new LossHistory(c.name() + "-" + UUID.randomUUID(), group, retryGroup,
                retryTopic, originals, reasons);
        collector.readProcess(events1, BEFORE, before);
        collector.commits(committedBefore, BEFORE);
        collector.transition(STOPPED, BEFORE);
        collector.transition(RESTARTED, AFTER);
        collector.readProcess(events2, AFTER, after);
        collector.commits(committedAfter, AFTER);
        deadLetters.forEach(collector::deadLetter);
        var history = collector.history();
        Path historyFile = work.resolve(c.name() + ".json");
        new ObjectMapper().enable(SerializationFeature.INDENT_OUTPUT).writeValue(historyFile.toFile(), history);
        Result delivery = DeliveryChecks.missingExpectedDestination(new HistoryReader().read(historyFile));
        List<RecordEvidence> records = new ArrayList<>();
        for (String payload : SEND_ORDER) {
            var observed = history.events().stream().filter(e -> payload.equals(e.recordId())).toList();
            var startsBefore = observed.stream().filter(e -> e.type() == HANDLER_STARTED && BEFORE.equals(e.phase()))
                    .toList();
            int startsAfter = (int) observed.stream()
                    .filter(e -> e.type() == HANDLER_STARTED && AFTER.equals(e.phase())).count();
            int effects = (int) observed.stream().filter(e -> e.type() == EFFECT_RECORDED).count();
            Long retryOffset = startsBefore.stream().map(HistoryEvent::retryCoordinates)
                    .filter(cds -> cds != null).map(Coordinates::offset).findFirst().orElse(null);
            records.add(new RecordEvidence(payload, originals.get(payload).offset(), effects, startsBefore.size(),
                    startsAfter, retryOffset, observed.stream().anyMatch(e -> e.type() == DLQ_OBSERVED)));
        }
        return new CaseEvidence(c.name(), c.channel().equals("par") ? "concurrent" : "sequential", committedBefore,
                committedAfter, records, log1.getFileName().toString(), log2.getFileName().toString(), delivery,
                historyFile.getFileName().toString());
    }

    private static RecordEvidence record(CaseEvidence c, String payload) {
        return c.records().stream().filter(r -> r.payload().equals(payload)).findFirst().orElseThrow();
    }

    private void writeReport(List<CaseEvidence> cases) throws IOException {
        Map<String, Object> report = new LinkedHashMap<>();
        report.put("smallryeReactiveMessaging", version());
        report.put("kafkaImage", "apache/kafka:4.2.1");
        report.put("sendOrder", SEND_ORDER);
        report.put("killAfterSendMillis", CRASH_AFTER.toMillis());
        report.put("cases", cases);
        new ObjectMapper().enable(SerializationFeature.INDENT_OUTPUT).writeValue(work.resolve("report.json").toFile(), report);

        List<String> md = new ArrayList<>();
        md.add("# Loss experiment report");
        md.add("");
        md.add("SmallRye Reactive Messaging `" + version() + "`, Kafka `apache/kafka:4.2.1`. Records sent in the order "
                + SEND_ORDER + "; the process is killed " + CRASH_AFTER.toMillis() + " ms after sending and restarted.");
        for (CaseEvidence c : cases) {
            md.add("");
            md.add("## " + c.name() + " (" + c.processing() + ")");
            md.add("");
            md.add("Committed before kill: " + c.committedBeforeKill() + ". After restart: " + c.committedAfterRestart()
                    + ". Logs: `" + c.logBeforeKill() + "`, `" + c.logAfterRestart() + "`. History: `"
                    + c.historyFile() + "`.");
            md.add("");
            md.add("Missing destination check: **" + c.delivery().verdict() + "** (" + c.delivery().passed()
                    + " pass, " + c.delivery().failed() + " fail, " + c.delivery().inconclusive() + " inconclusive, "
                    + c.delivery().unsettledCount() + " unsettled).");
            md.add("");
            md.add("| Record | Source offset | Verdict | Effects | Attempts before kill | Attempts after restart "
                    + "| Retry-topic offset before kill | Dead-lettered | Evidence events |");
            md.add("|---|---|---|---|---|---|---|---|---|");
            for (RecordEvidence r : c.records()) {
                var verdict = c.delivery().records().stream().filter(v -> v.recordId().equals(r.payload()))
                        .findFirst();
                md.add("| " + r.payload() + " | " + r.sourceOffset() + " | "
                        + verdict.map(v -> v.verdict() + ": " + v.message()).orElse("unsettled") + " | "
                        + r.effects() + " | " + r.attemptsBeforeKill() + " | "
                        + r.attemptsAfterRestart() + " | " + (r.retryOffset() == null ? "-" : r.retryOffset()) + " | "
                        + r.deadLettered() + " | " + verdict.map(v -> v.eventSequences().toString()).orElse("-") + " |");
            }
        }
        Files.write(work.resolve("report.md"), md, StandardCharsets.UTF_8);
        md.forEach(System.out::println);
    }

    private static String version() {
        String v = KafkaConnector.class.getPackage().getImplementationVersion();
        if (v != null) {
            return v;
        }
        String location = KafkaConnector.class.getProtectionDomain().getCodeSource().getLocation().getPath();
        Matcher m = Pattern.compile("smallrye-reactive-messaging-kafka-([^/]+)\\.jar").matcher(location);
        return m.find() ? m.group(1) : "unknown";
    }

    private static Map<String, Long> committed(String bootstrap, String group, String topic, String retryTopic)
            throws Exception {
        Map<String, Long> result = new LinkedHashMap<>();
        result.put("main", committedOffset(bootstrap, group, topic));
        result.put("retry", committedOffset(bootstrap, RETRY_GROUP_PREFIX + group, retryTopic));
        return result;
    }

    private static Long committedOffset(String bootstrap, String group, String topic) throws Exception {
        try (Admin admin = admin(bootstrap)) {
            OffsetAndMetadata offset = admin.listConsumerGroupOffsets(group).partitionsToOffsetAndMetadata()
                    .get(10, TimeUnit.SECONDS).get(new TopicPartition(topic, 0));
            return offset == null ? null : offset.offset();
        }
    }

    /** Member ids in the group that own partition 0 of the topic. */
    private static Set<String> owners(String bootstrap, String group, String topic) throws Exception {
        TopicPartition tp = new TopicPartition(topic, 0);
        try (Admin admin = admin(bootstrap)) {
            return admin.describeConsumerGroups(List.of(group)).all().get(10, TimeUnit.SECONDS).get(group).members()
                    .stream().filter(m -> m.assignment().topicPartitions().contains(tp))
                    .map(MemberDescription::consumerId).collect(Collectors.toSet());
        }
    }

    private static void awaitReassigned(String bootstrap, String group, String topic, Set<String> before)
            throws Exception {
        long deadline = System.nanoTime() + Duration.ofSeconds(120).toNanos();
        Set<String> now = owners(bootstrap, group, topic);
        while (now.isEmpty() || before.containsAll(now)) {
            if (System.nanoTime() > deadline) {
                throw new AssertionError("partition " + topic + "-0 was not reassigned to the restarted process");
            }
            Thread.sleep(500);
            now = owners(bootstrap, group, topic);
        }
    }

    /** Waits until the restarted process has logged nothing new for longer than the slowest step (max 3 minutes). */
    private static boolean awaitQuiet(Path observations, Process process) throws Exception {
        long hardDeadline = System.nanoTime() + Duration.ofMinutes(3).toNanos();
        long last = -1;
        long lastChange = System.nanoTime();
        while (process.isAlive() && System.nanoTime() < hardDeadline) {
            long size = Files.size(observations);
            if (size != last) {
                last = size;
                lastChange = System.nanoTime();
            } else if (System.nanoTime() - lastChange >= QUIET.toNanos()) {
                return true;
            }
            Thread.sleep(500);
        }
        return false;
    }

    private Process start(List<String> props, Path log, Path events, String phase) throws IOException {
        List<String> command = new ArrayList<>();
        command.add(Path.of(System.getProperty("java.home"), "bin", "java").toString());
        command.addAll(props);
        command.add("-Dloss.history.file=" + events.toAbsolutePath());
        command.add("-Dloss.history.source=consumer-" + phase);
        command.add("-jar");
        command.add(app.toString());
        return new ProcessBuilder(command).redirectErrorStream(true).redirectOutput(log.toFile()).start();
    }

    private static List<String> deadLetterKeys(String bootstrap, String topic, List<String> reasons) {
        Properties props = new Properties();
        props.put("bootstrap.servers", bootstrap);
        props.put("key.deserializer", StringDeserializer.class.getName());
        props.put("value.deserializer", StringDeserializer.class.getName());
        List<String> keys = new ArrayList<>();
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)) {
            TopicPartition tp = new TopicPartition(topic, 0);
            consumer.assign(List.of(tp));
            consumer.seekToBeginning(List.of(tp));
            long end = consumer.endOffsets(List.of(tp)).get(tp);
            long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
            while (consumer.position(tp) < end && System.nanoTime() < deadline) {
                for (ConsumerRecord<String, String> record : consumer.poll(Duration.ofMillis(200))) {
                    if (record.offset() < end) {
                        keys.add(record.key());
                    }
                }
            }
            if (consumer.position(tp) < end) {
                reasons.add("DLQ scan timed out before reaching the observed end offset");
            }
        }
        return keys;
    }

    private static Admin admin(String bootstrap) {
        return Admin.create(Map.of("bootstrap.servers", bootstrap));
    }

    private static String read(Path log) throws IOException {
        return Files.exists(log) ? Files.readString(log, StandardCharsets.UTF_8) : "";
    }

    private static void await(Path log, String text, Duration timeout) throws Exception {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (!read(log).contains(text)) {
            if (System.nanoTime() > deadline) {
                throw new AssertionError("timed out waiting for '" + text + "' in " + log);
            }
            Thread.sleep(200);
        }
    }
}
