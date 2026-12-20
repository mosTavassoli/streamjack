package io.github.mostavassoli.streamjack.consumer;

import static org.junit.jupiter.api.Assertions.*;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.dataformat.yaml.YAMLFactory;
import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.testcontainers.kafka.KafkaContainer;

class ActionConsumerIT {
    enum Mode { HEALTHY, CRASH, PREMATURE }

    @ParameterizedTest
    @EnumSource(Mode.class)
    void countsOnlyEligibleActionsAcrossTheStop(Mode mode, @TempDir Path temp) throws Exception {
        try (var kafka = new KafkaContainer("apache/kafka:4.2.1")) {
            kafka.start();
            String bootstrap = kafka.getBootstrapServers();
            try (var admin = Admin.create(Map.of("bootstrap.servers", bootstrap))) {
                admin.createTopics(List.of("input", "output", "dlq").stream()
                        .map(topic -> new NewTopic(topic, 1, (short) 1)).toList()).all().get(30, TimeUnit.SECONDS);
            }
            String java = ProcessHandle.current().info().command().orElseThrow();
            String cp = System.getProperty("surefire.test.class.path", System.getProperty("java.class.path"));
            var marker = temp.resolve("first-action-before-commit");
            var argv = List.of(java, "-cp", cp, Fixture.class.getName(), bootstrap, mode.name(), marker.toString());
            var yaml = temp.resolve("trial.yaml");
            new ObjectMapper(new YAMLFactory()).writeValue(yaml.toFile(), Map.of(
                    "apiVersion", "streamjack.dev/v1alpha1", "kind", "ConsumerTest",
                    "spec", Map.of("bootstrap", bootstrap, "topics", Map.of("input", "input", "output", "output", "dlq", "dlq"),
                            "group", Map.of("id", "test-actions", "type", "classic"), "commands", Map.of("start", argv),
                            "schedule", Map.of("stopAfterMillis", 7000, "toleranceMillis", 5000),
                            "timeouts", Map.of("assignmentSeconds", 60, "recoverySeconds", 5, "quietSeconds", 1),
                            "action", Map.of("path", "/refund"), "correlationHeader", "ce_id",
                            "records", List.of(Map.of("key", "kafka-key", "value", "synthetic",
                                    "headers", Map.of("ce_id", "event-123"))))));
            var actual = new AtomicReference<ConsumerDemo.Run>();
            var stdout = new ByteArrayOutputStream();
            int exit = ConsumerTestCli.execute(new String[]{"run", yaml.toString(), temp.toString()},
                    new PrintStream(stdout, false, StandardCharsets.UTF_8), System.err, (config, log) -> {
                        var run = ConsumerDemo.run(config, log);
                        actual.set(run);
                        return run.evidence();
                    });
            String report = stdout.toString(StandardCharsets.UTF_8);
            assertEquals(switch (mode) {
                case HEALTHY -> 0;
                case CRASH -> 1;
                case PREMATURE -> 5;
            }, exit, report);
            assertTrue(report.contains(switch (mode) {
                case HEALTHY -> "kafka-key: OK.";
                case CRASH -> "kafka-key: DUPLICATED ACTION.";
                case PREMATURE -> "Action arrived before publication began for its matching input";
            }), report);
            if (mode == Mode.CRASH) {
                assertTrue(Files.exists(marker), "the first action finished before the forced stop");
                assertNull(actual.get().timing().snapshotCommittedNextOffset());
            } else {
                assertEquals(1L, actual.get().timing().snapshotCommittedNextOffset());
            }
            var log = ActionCounter.read(temp.resolve(ActionCounter.FILE), "/refund");
            assertEquals(mode != Mode.PREMATURE, log.complete());
            assertEquals(switch (mode) {
                case HEALTHY -> 1;
                case CRASH -> 2;
                case PREMATURE -> 0;
            }, log.calls().size());
            assertTrue(log.calls().stream().allMatch(call -> "event-123".equals(call.correlation())));
            if (mode == Mode.PREMATURE) {
                assertEquals("409", Files.readString(marker));
                var summary = new ObjectMapper().readTree(temp.resolve("summary.json").toFile());
                assertEquals("INCONCLUSIVE", summary.at("/inputs/0/action/verdict").asText());
            }
        }
    }

    public static final class Fixture {
        public static void main(String[] args) throws Exception {
            Path marker = Path.of(args[2]);
            Mode mode = Mode.valueOf(args[1]);
            boolean blockFirst = mode == Mode.CRASH && Files.notExists(marker);
            try (var client = HttpClient.newHttpClient();
                 var consumer = new KafkaConsumer<String, String>(Map.of(
                         "bootstrap.servers", args[0], "group.id", "test-actions",
                         "auto.offset.reset", "earliest", "enable.auto.commit", "false",
                         "session.timeout.ms", "6000",
                         "key.deserializer", StringDeserializer.class.getName(),
                         "value.deserializer", StringDeserializer.class.getName()))) {
                if (mode == Mode.PREMATURE && Files.notExists(marker)) {
                    // This is the only POST in this arm; it finishes before Kafka assignment or publication.
                    Files.writeString(marker, Integer.toString(post(client, "event-123")));
                }
                consumer.subscribe(List.of("input"));
                while (true) {
                    for (var record : consumer.poll(Duration.ofMillis(200))) {
                        String correlation = new String(record.headers().lastHeader("ce_id").value(), StandardCharsets.UTF_8);
                        if (mode != Mode.PREMATURE && post(client, correlation) != 204) {
                            throw new IllegalStateException("Action not accepted");
                        }
                        if (blockFirst) {
                            Files.createFile(marker);
                            new CountDownLatch(1).await();
                        }
                        consumer.commitSync();
                    }
                }
            }
        }

        private static int post(HttpClient client, String correlation) throws Exception {
            var request = HttpRequest.newBuilder(URI.create(System.getenv("STREAMJACK_ACTION_URL")))
                    .timeout(Duration.ofSeconds(5)).header("X-Streamjack-Correlation", correlation)
                    .header("Idempotency-Key", correlation).POST(HttpRequest.BodyPublishers.noBody()).build();
            return client.send(request, HttpResponse.BodyHandlers.discarding()).statusCode();
        }
    }
}
