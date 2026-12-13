package io.github.mostavassoli.streamjack.lossfuzzer;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.junit.jupiter.api.Test;
import org.testcontainers.kafka.KafkaContainer;

/**
 * Runs the loss-fuzzer app as an outside app through the black-box consumer CLI ({@code streamjack-consumer}),
 * exactly as a user would: a config file, {@code java -jar streamjack-consumer-cli.jar run}, the exit code and
 * {@code summary.json}. The CLI sees only Kafka: input, output, dead-letter topic and the main group's commits.
 * It never reads the app's handler observations or the retry topic.
 *
 * <p>Parity is checked within the same trial: per record, the CLI's output count must equal the successful effects
 * the app recorded in its own process. The CLI's schedule differs from {@link LossExperimentIT} (it produces as
 * soon as the app owns the partition), so restart duplicates may appear here and are reported, not hidden.
 * Expected: no record is missing in the sequential control; in the concurrent case {@code fail-slow} has no
 * destination although its source offset is committed. A missed window or partial evidence (exit 5) fails the test.
 */
class BlackBoxParityIT {

    private static final ObjectMapper JSON = new ObjectMapper();
    private final Path app = Path.of(System.getProperty("loss.app.jar", "target/quarkus-app/quarkus-run.jar"));
    private final Path cli = Path.of(System.getProperty("consumer.cli.jar",
            "../streamjack-consumer/target/streamjack-consumer-cli.jar"));
    private final Path work = Path.of(System.getProperty("loss.work.dir", "target/loss-fuzzer")).resolve("black-box");

    @Test
    void blackBoxVerdictsMatchTheFixture() throws Exception {
        assertThat(cli).as("packaged consumer CLI").exists();
        Files.createDirectories(work);
        try (KafkaContainer kafka = new KafkaContainer("apache/kafka:4.2.1")) {
            kafka.start();
            String bootstrap = kafka.getBootstrapServers();

            Trial control = run(bootstrap, "bb-control-sequential", "seq");
            assertParity(control);
            for (String id : LossExperimentIT.SEND_ORDER) {
                assertThat(reasons(control.input(id))).as("control %s: %s", id, control.stdout())
                        .doesNotContain("MISSING_DESTINATION");
            }

            Trial inFlight = run(bootstrap, "bb-retry-in-flight", "par");
            assertParity(inFlight);
            assertThat(inFlight.exit()).as("concurrent exit code, output:%n%s", inFlight.stdout()).isEqualTo(1);
            JsonNode failSlow = inFlight.input("fail-slow");
            assertThat(failSlow.path("settled").asBoolean()).as("fail-slow settled by a covering commit").isTrue();
            assertThat(failSlow.path("dlq").asInt()).isZero();
            assertThat(reasons(failSlow)).as(inFlight.stdout()).contains("MISSING_DESTINATION");
            for (String id : List.of("fail-fast", "fast-ok", "slow-ok")) {
                assertThat(reasons(inFlight.input(id))).as("concurrent %s: %s", id, inFlight.stdout())
                        .doesNotContain("MISSING_DESTINATION");
            }
        }
    }

    private Trial run(String bootstrap, String name, String channel) throws Exception {
        String input = name + "-in";
        String output = name + "-out";
        String dlq = name + "-dlq";
        String retry = input + "_retry_1000";
        String group = name + "-group";
        Path observations = work.resolve(name + "-app.jsonl");
        Files.deleteIfExists(observations);
        try (Admin admin = Admin.create(Map.of("bootstrap.servers", bootstrap))) {
            admin.createTopics(List.of(new NewTopic(input, 1, (short) 1), new NewTopic(output, 1, (short) 1),
                    new NewTopic(dlq, 1, (short) 1), new NewTopic(retry, 1, (short) 1)))
                    .all().get(30, TimeUnit.SECONDS);
        }
        String p = "-Dmp.messaging.incoming." + channel + ".";
        List<String> start = new ArrayList<>(List.of(
                Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "-Dkafka.bootstrap.servers=" + bootstrap, p + "enabled=true", p + "topic=" + input,
                p + "group.id=" + group, p + "failure-strategy=delayed-retry-topic",
                p + "delayed-retry-topic.topics=" + retry, p + "delayed-retry-topic.max-retries=1",
                p + "dead-letter-queue.topic=" + dlq,
                p + "session.timeout.ms=6000", p + "heartbeat.interval.ms=1000",
                "-Dloss.output.topic=" + output,
                // The CLI never reads this file; the test compares it with the CLI's Kafka-only view.
                "-Dloss.history.file=" + observations.toAbsolutePath(),
                "-Dloss.history.source=black-box",
                "-jar", app.toAbsolutePath().toString()));
        List<Map<String, String>> records = new ArrayList<>();
        for (String id : LossExperimentIT.SEND_ORDER) {
            records.add(Map.of("key", id, "value", id));
        }
        Map<String, Object> spec = new LinkedHashMap<>();
        spec.put("bootstrap", bootstrap);
        spec.put("topics", Map.of("input", input, "output", output, "dlq", dlq));
        spec.put("group", Map.of("type", "classic", "id", group));
        spec.put("commands", Map.of("start", start));
        spec.put("records", records);
        // Seven seconds gives the roughly five-second commit timer a tick after the fast acks, while
        // fail-slow's retry is still running (about one second of retry delay plus ten seconds of work).
        spec.put("schedule", Map.of("stopAfterMillis", 7000, "toleranceMillis", 3000));
        // fail-slow's retry needs the retry delay plus Workload.SLOW_MILLIS after the restart.
        spec.put("timeouts", Map.of("assignmentSeconds", 90, "recoverySeconds", 40, "quietSeconds", 5));
        Map<String, Object> config = new LinkedHashMap<>();
        config.put("apiVersion", "streamjack.dev/v1alpha1");
        config.put("kind", "ConsumerTest");
        config.put("spec", spec);
        // JSON is valid YAML, and avoids quoting Windows paths by hand.
        Path configFile = work.resolve(name + ".yaml");
        JSON.writerWithDefaultPrettyPrinter().writeValue(configFile.toFile(), config);

        Path results = work.resolve(name);
        Path stdout = work.resolve(name + "-cli.log");
        Process process = new ProcessBuilder(Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "-jar", cli.toAbsolutePath().toString(), "run", configFile.toAbsolutePath().toString(),
                results.toAbsolutePath().toString())
                .redirectErrorStream(true).redirectOutput(stdout.toFile()).start();
        if (!process.waitFor(6, TimeUnit.MINUTES)) {
            process.destroyForcibly().waitFor();
            throw new AssertionError(name + ": consumer CLI did not finish within 6 minutes");
        }
        String log = Files.readString(stdout);
        Files.writeString(work.resolve(name + "-cli-exit.txt"), Integer.toString(process.exitValue()));
        Path summary = results.resolve("summary.json");
        assertThat(summary).as("%s summary.json, CLI exit %d, output:%n%s", name, process.exitValue(), log).exists();
        return new Trial(process.exitValue(), JSON.readTree(summary.toFile()), log, observations);
    }

    /**
     * Same-trial parity: the CLI's Kafka-only output count per record must equal the successful effects the app
     * recorded in its own process for that record. The CLI never reads this file.
     */
    private static void assertParity(Trial trial) throws Exception {
        assertThat(trial.exit()).as("not a missed window or partial evidence:%n%s", trial.stdout()).isNotEqualTo(5);
        assertThat(trial.summary().path("completeness").path("status").asText()).isEqualTo("COMPLETE");
        Map<String, Integer> effects = new LinkedHashMap<>();
        for (String line : Files.readAllLines(trial.appObservations())) {
            if (line.isBlank()) {
                continue;
            }
            JsonNode event = JSON.readTree(line);
            if ("EFFECT_RECORDED".equals(event.path("type").asText())) {
                effects.merge(event.path("recordId").asText(), 1, Integer::sum);
            }
        }
        for (String id : LossExperimentIT.SEND_ORDER) {
            assertThat(trial.input(id).path("outputs").asInt())
                    .as("%s: Kafka-only outputs vs app-recorded effects%n%s", id, trial.stdout())
                    .isEqualTo(effects.getOrDefault(id, 0));
        }
    }

    private static List<String> reasons(JsonNode input) {
        List<String> reasons = new ArrayList<>();
        input.path("reasons").forEach(reason -> reasons.add(reason.asText()));
        return reasons;
    }

    private record Trial(int exit, JsonNode summary, String stdout, Path appObservations) {
        JsonNode input(String id) {
            for (JsonNode input : summary.path("inputs")) {
                if (id.equals(input.path("recordId").asText())) {
                    return input;
                }
            }
            throw new AssertionError("no summary input " + id + " in " + summary);
        }
    }
}
