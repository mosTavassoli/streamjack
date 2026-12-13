package io.github.mostavassoli.streamjack.consumer;

import static io.github.mostavassoli.streamjack.consumer.TrialSummary.Reason.*;
import static org.junit.jupiter.api.Assertions.*;

import io.github.mostavassoli.streamjack.core.check.delivery.DeliveryChecks.Verdict;
import io.github.mostavassoli.streamjack.core.history.History;
import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.testcontainers.kafka.KafkaContainer;

class EvidenceCompletenessIT {
    private static final KafkaContainer KAFKA = new KafkaContainer("apache/kafka:4.2.1")
            .withEnv("KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR", "1")
            .withEnv("KAFKA_TRANSACTION_STATE_LOG_MIN_ISR", "1");

    @BeforeAll
    static void startBroker() {
        KAFKA.start();
    }

    @AfterAll
    static void stopBroker() {
        KAFKA.close();
    }

    @Test
    void coveringCommitWithNoNewDestinationFailsEvenWhenOlderOutputAndDlqHaveSameKey(@TempDir Path temp) throws Exception {
        var config = config("missing", temp, "drop");
        create(config.topics().all());
        try (var producer = new KafkaProducer<String, String>(Map.of(
                "bootstrap.servers", config.bootstrap(),
                "key.serializer", StringSerializer.class.getName(),
                "value.serializer", StringSerializer.class.getName()))) {
            for (String topic : List.of(config.topics().output(), config.topics().dlq())) {
                producer.send(new ProducerRecord<>(topic, "drop", "old effect")).get(10, TimeUnit.SECONDS);
            }
        }

        var trial = run(config);
        assertEquals(History.Status.COMPLETE, trial.completeness().status(), trial::text);
        assertEquals(TrialSummary.Status.NOT_CLEAN, trial.status());
        assertEquals(Verdict.FAIL, trial.missingExpectedDestination().verdict());
        assertEquals(List.of(new TrialSummary.Input("drop", true, 0, 0, false, List.of(MISSING_DESTINATION))), trial.inputs());
    }

    @Test
    void outputBeforeKillAndAfterRedeliveryCountsAsTwoAppends(@TempDir Path temp) throws Exception {
        var config = config("duplicate", temp, "duplicate");
        create(config.topics().all());

        var trial = run(config);
        assertTrue(Files.exists(temp.resolve("first-append")), trial::text);
        assertEquals(History.Status.COMPLETE, trial.completeness().status(), trial::text);
        assertEquals(Verdict.PASS, trial.missingExpectedDestination().verdict());
        assertEquals(TrialSummary.Status.NOT_CLEAN, trial.status());
        assertEquals(List.of(new TrialSummary.Input("duplicate", true, 2, 0, false, List.of(DUPLICATE_OUTPUT))), trial.inputs());
    }

    @Test
    void openTransactionBlocksDrainAndYieldsPartialEvidence(@TempDir Path temp) throws Exception {
        var config = config("open-transaction", temp, "ok", "open");
        create(config.topics().all());

        var trial = run(config);
        assertEquals(History.Status.PARTIAL, trial.completeness().status(), trial::text);
        assertEquals(TrialSummary.Status.NOT_CLEAN, trial.status());
        assertTrue(trial.completeness().reasons().stream().anyMatch(reason -> reason.contains("did not reach broker end")),
                trial::text);
        assertEquals(Verdict.INCONCLUSIVE, trial.missingExpectedDestination().verdict(), trial::text);
        assertEquals(List.of(
                new TrialSummary.Input("ok", true, 1, 0, false, List.of()),
                new TrialSummary.Input("open", true, 0, 0, false, List.of(MISSING_DESTINATION))), trial.inputs());
    }

    @ParameterizedTest
    @ValueSource(strings = {"missing-topic", "committed-group", "active-group"})
    void preflightRejectsMissingTopicsOrReusedGroupBeforeLaunching(String test, @TempDir Path temp)
            throws Exception {
        var topics = new ConsumerConfig.Topics(test + "-in", test + "-out", test + "-dlq");
        String group = test + "-group";
        String expected;
        if (test.equals("missing-topic")) {
            create(List.of(topics.input(), topics.output()));
            expected = "Required topic does not exist: " + topics.dlq();
        } else {
            create(topics.all());
            expected = test.equals("committed-group") ? "Consumer group has committed offsets: " + group
                    : "Consumer group has active members: " + group;
        }

        var testConfig = Files.writeString(temp.resolve("preflight.yaml"), """
                apiVersion: streamjack.dev/v1alpha1
                kind: ConsumerTest
                spec:
                  bootstrap: '%s'
                  topics: {input: %s, output: %s, dlq: %s}
                  group: {type: classic, id: %s}
                  commands: {start: ['nonexistent-preflight-test-command']}
                  records: [{key: a, value: abc}]
                """.formatted(KAFKA.getBootstrapServers(), topics.input(), topics.output(), topics.dlq(), group));
        try (var incumbent = new KafkaConsumer<String, String>(Map.of(
                "bootstrap.servers", KAFKA.getBootstrapServers(), "group.id", group, "group.protocol", "classic",
                "enable.auto.commit", false, "auto.offset.reset", "earliest",
                "key.deserializer", StringDeserializer.class.getName(),
                "value.deserializer", StringDeserializer.class.getName()))) {
            if (test.equals("committed-group")) {
                var input = new TopicPartition(topics.input(), 0);
                incumbent.assign(List.of(input));
                incumbent.commitSync(Map.of(input, new OffsetAndMetadata(0)), Duration.ofSeconds(15));
            } else if (test.equals("active-group")) {
                incumbent.subscribe(List.of(topics.input()));
                long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
                while (incumbent.assignment().isEmpty() && deadline - System.nanoTime() > 0) {
                    incumbent.poll(Duration.ofMillis(200));
                }
                assertFalse(incumbent.assignment().isEmpty());
            }
            var stderr = new ByteArrayOutputStream();
            int exit = ConsumerTestCli.execute(new String[]{testConfig.toString(), temp.toString()}, System.out,
                    new PrintStream(stderr, false, StandardCharsets.UTF_8), settings -> ConsumerDemo.run(settings).evidence());
            assertEquals(4, exit, stderr.toString(StandardCharsets.UTF_8));
            assertTrue(stderr.toString(StandardCharsets.UTF_8).contains(expected), stderr.toString(StandardCharsets.UTF_8));
            assertFalse(Files.exists(temp.resolve("history.json")));
        }
        if (test.equals("missing-topic")) {
            try (var admin = admin()) {
                assertFalse(admin.listTopics().names().get(10, TimeUnit.SECONDS).contains(topics.dlq()));
            }
        }
    }

    private static TrialSummary run(ConsumerConfig config) throws Exception {
        var result = ConsumerDemo.run(config);
        assertTrue(result.children().stream().noneMatch(ProcessHandle::isAlive));
        return TrialSummary.from(result.history(), result.timing());
    }

    private static ConsumerConfig config(String mode, Path temp, String... keys) {
        var topics = new ConsumerConfig.Topics(mode + "-in", mode + "-out", mode + "-dlq");
        String group = mode + "-group";
        String java = ProcessHandle.current().info().command().orElseThrow();
        String cp = System.getProperty("surefire.test.class.path", System.getProperty("java.class.path"));
        var argv = new ArrayList<>(List.of(java, "-Ddemo.mode=" + mode, "-Ddemo.marker=" + temp.resolve("first-append"),
                "-cp", cp, DemoConsumer.class.getName(), KAFKA.getBootstrapServers(),
                topics.input(), topics.output(), topics.dlq(), group));
        var records = List.of(keys).stream().map(key -> new ConsumerConfig.Input(key, "test " + key, Map.of())).toList();
        return new ConsumerConfig(KAFKA.getBootstrapServers(), topics, group, argv, records,
                new ConsumerConfig.Stop(List.of(), Duration.ofSeconds(10)),
                new ConsumerConfig.Schedule(Duration.ofSeconds(8), Duration.ofSeconds(5)),
                Duration.ofSeconds(60), Duration.ofSeconds(20), Duration.ofSeconds(2));
    }

    private static void create(List<String> topics) throws Exception {
        try (var admin = admin()) {
            admin.createTopics(topics.stream().map(topic -> new NewTopic(topic, 1, (short) 1)).toList())
                    .all().get(30, TimeUnit.SECONDS);
        }
    }

    private static Admin admin() {
        return Admin.create(Map.of("bootstrap.servers", KAFKA.getBootstrapServers()));
    }
}
