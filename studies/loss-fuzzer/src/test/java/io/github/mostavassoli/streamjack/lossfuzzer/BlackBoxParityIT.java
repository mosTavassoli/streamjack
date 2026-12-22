package io.github.mostavassoli.streamjack.lossfuzzer;

import static io.github.mostavassoli.streamjack.core.history.HistoryEvent.Type.OFFSET_COMMITTED;
import static io.github.mostavassoli.streamjack.core.history.HistoryEvent.Type.PRODUCED;
import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.mostavassoli.streamjack.core.history.HistoryReader;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.TimeUnit;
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
            "../../streamjack-consumer/target/streamjack-consumer-cli.jar"));
    private final Path work = Path.of(System.getProperty("loss.work.dir", "target/loss-fuzzer")).resolve("black-box");

    @Test
    void blackBoxOutputCountsMatchTheFixture() throws Exception {
        assertThat(cli).as("packaged consumer CLI").exists();
        Files.createDirectories(work);
        Path fresh = Files.createTempDirectory(work, "run-");
        try (KafkaContainer kafka = new KafkaContainer("apache/kafka:4.2.1")) {
            kafka.start();
            String bootstrap = kafka.getBootstrapServers();

            Trial control = run(fresh, bootstrap, "bb-control-sequential", "seq");
            assertParity(control);
            for (String id : LossExperimentIT.SEND_ORDER) {
                assertSuccess(control, id);
            }

            Trial inFlight = run(fresh, bootstrap, "bb-retry-in-flight", "par");
            var events = assertParity(inFlight);
            assertThat(inFlight.exit()).as("concurrent exit code, output:%n%s", inFlight.stdout()).isEqualTo(1);
            JsonNode failSlow = inFlight.input("fail-slow");
            assertThat(failSlow.path("settled").asBoolean()).as("fail-slow settled by a covering commit").isTrue();
            assertThat(failSlow.path("outputs").intValue()).as("fail-slow outputs").isZero();
            assertThat(failSlow.path("dlq").intValue()).as("fail-slow DLQ appends").isZero();
            assertThat(reasons(failSlow)).as(inFlight.stdout()).contains("MISSING_DESTINATION");
            assertThat(events).as("app observes fail-slow starting on retry").anyMatch(event ->
                    handlerStarted(event, "fail-slow") && event.path("retryCoordinates").isObject());
            assertPreStopSourceCommit(inFlight, "fail-slow");
            for (String id : List.of("fail-fast", "fast-ok", "slow-ok")) {
                assertSuccess(inFlight, id);
            }
        }
    }

    private Trial run(Path fresh, String bootstrap, String name, String channel) throws Exception {
        String input = name + "-in";
        String output = name + "-out";
        String dlq = name + "-dlq";
        String retry = input + "_retry_1000";
        String group = name + "-group";
        Path observations = fresh.resolve(name + "-app.jsonl");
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
                // Both starts append here with fresh local sequence numbers. Only the test reads this file.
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
        Path configFile = fresh.resolve(name + ".yaml");
        JSON.writerWithDefaultPrettyPrinter().writeValue(configFile.toFile(), config);

        Path results = fresh.resolve(name);
        assertThat(results).as("fresh CLI artifact directory").doesNotExist();
        Path stdout = fresh.resolve(name + "-cli.log");
        Process process = new ProcessBuilder(Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "-jar", cli.toAbsolutePath().toString(), "run", configFile.toAbsolutePath().toString(),
                results.toAbsolutePath().toString())
                .redirectErrorStream(true).redirectOutput(stdout.toFile()).start();
        if (!process.waitFor(6, TimeUnit.MINUTES)) {
            process.destroyForcibly().waitFor();
            throw new AssertionError(name + ": consumer CLI did not finish within 6 minutes");
        }
        String log = Files.readString(stdout);
        Files.writeString(fresh.resolve(name + "-cli-exit.txt"), Integer.toString(process.exitValue()));
        assertThat(process.exitValue()).as("%s completed CLI trial, output:%n%s", name, log).isIn(0, 1);
        Path summary = results.resolve("summary.json");
        assertThat(summary).as("%s summary.json, CLI exit %d, output:%n%s", name, process.exitValue(), log).exists();
        return new Trial(process.exitValue(), JSON.readTree(summary.toFile()), log, observations,
                results.resolve("history.json"), group);
    }

    /**
     * Same-trial parity: the CLI's Kafka-only output count per record must equal the successful effects the app
     * recorded in its own process for that record. The CLI never reads this file.
     */
    private static List<JsonNode> assertParity(Trial trial) throws Exception {
        assertThat(trial.summary().path("completeness").path("status").asText()).as(trial.stdout()).isEqualTo("COMPLETE");
        var inputs = trial.summary().path("inputs");
        assertThat(inputs.isArray()).as("summary inputs are an array").isTrue();
        assertThat(inputs).extracting(input -> input.path("recordId").asText())
                .containsExactlyInAnyOrderElementsOf(LossExperimentIT.SEND_ORDER);
        var events = appProcessRuns(trial.appObservations()).stream().flatMap(List::stream).toList();
        Map<String, Integer> effects = new LinkedHashMap<>();
        for (JsonNode event : events) {
            if ("EFFECT_RECORDED".equals(event.path("type").asText())) {
                effects.merge(event.path("recordId").asText(), 1, Integer::sum);
            }
        }
        for (String id : LossExperimentIT.SEND_ORDER) {
            assertThat(events).as("app observes handler start for %s", id).anyMatch(event -> handlerStarted(event, id));
            JsonNode input = trial.input(id);
            assertThat(input.path("outputs").isIntegralNumber()).as("%s outputs is an integer", id).isTrue();
            assertThat(input.path("dlq").isIntegralNumber()).as("%s dlq is an integer", id).isTrue();
            assertThat(input.path("outputs").intValue())
                    .as("%s: Kafka-only outputs vs app-recorded effects%n%s", id, trial.stdout())
                    .isEqualTo(effects.getOrDefault(id, 0));
        }
        return events;
    }

    private static List<List<JsonNode>> appProcessRuns(Path observations) throws Exception {
        List<List<JsonNode>> runs = new ArrayList<>();
        for (String line : Files.readAllLines(observations)) {
            if (line.isBlank()) {
                continue;
            }
            JsonNode event = JSON.readTree(line);
            JsonNode sequence = event.path("sequence");
            assertThat(sequence.isIntegralNumber() && sequence.canConvertToInt()).as("sequence in %s", line).isTrue();
            int current = sequence.intValue();
            if (current == 1) {
                runs.add(new ArrayList<>());
            }
            assertThat(runs).as("app JSONL must start at sequence 1").isNotEmpty();
            var run = runs.getLast();
            assertThat(current).as("contiguous app sequence in process %d", runs.size()).isEqualTo(run.size() + 1);
            run.add(event);
        }
        assertThat(runs).as("one app JSONL run before and one after restart").hasSize(2);
        return runs;
    }

    private static boolean handlerStarted(JsonNode event, String id) {
        return "HANDLER_STARTED".equals(event.path("type").asText()) && id.equals(event.path("recordId").asText());
    }

    private static void assertSuccess(Trial trial, String id) {
        var input = trial.input(id);
        assertThat(input.path("outputs").intValue()).as("%s outputs:%n%s", id, trial.stdout()).isGreaterThanOrEqualTo(1);
        assertThat(input.path("dlq").intValue()).as("%s DLQ appends:%n%s", id, trial.stdout()).isZero();
        assertThat(reasons(input)).as("%s reasons:%n%s", id, trial.stdout()).doesNotContain("MISSING_DESTINATION");
    }

    private static void assertPreStopSourceCommit(Trial trial, String id) {
        var events = new HistoryReader().read(trial.history()).events();
        var produced = events.stream()
                .filter(event -> event.type() == PRODUCED && id.equals(event.recordId()))
                .findFirst().orElseThrow(() -> new AssertionError("no PRODUCED event for " + id));
        assertThat(produced.coordinates()).as("%s source coordinates in history", id).isNotNull();
        assertThat(events).as("pre-stop source commit covers %s:%n%s", id, trial.stdout()).anyMatch(event ->
                event.type() == OFFSET_COMMITTED && "before-stop".equals(event.phase())
                        && trial.group().equals(event.group()) && produced.topic().equals(event.topic())
                        && Objects.equals(produced.partition(), event.partition()) && event.offset() > produced.offset());
    }

    private static List<String> reasons(JsonNode input) {
        List<String> reasons = new ArrayList<>();
        input.path("reasons").forEach(reason -> reasons.add(reason.asText()));
        return reasons;
    }

    private record Trial(int exit, JsonNode summary, String stdout, Path appObservations, Path history, String group) {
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
