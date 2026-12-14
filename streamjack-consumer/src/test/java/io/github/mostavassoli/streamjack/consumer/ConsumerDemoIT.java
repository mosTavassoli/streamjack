package io.github.mostavassoli.streamjack.consumer;

import static io.github.mostavassoli.streamjack.core.history.HistoryEvent.Type.*;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.dataformat.yaml.YAMLFactory;
import io.github.mostavassoli.streamjack.core.check.delivery.DeliveryChecks;
import io.github.mostavassoli.streamjack.core.check.delivery.DeliveryChecks.Verdict;
import io.github.mostavassoli.streamjack.core.history.History;
import io.github.mostavassoli.streamjack.core.history.HistoryEvent;
import io.github.mostavassoli.streamjack.core.history.HistoryReader;
import io.github.mostavassoli.streamjack.testkit.Histories;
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
import java.util.concurrent.atomic.AtomicReference;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.testcontainers.kafka.KafkaContainer;

class ConsumerDemoIT {
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void stopsAndRestartsAnExternalConsumerAndReplaysItsEvidence(boolean userStop, @TempDir Path temp) throws Exception {
        Path artifacts = Path.of("target", "consumer-demo", userStop ? "command" : "force");
        Path saved = artifacts.resolve("history.json");
        ConsumerDemo.Run run;
        try (var kafka = new KafkaContainer("apache/kafka:4.2.1")) {
            kafka.start();
            String bootstrap = kafka.getBootstrapServers();
            String input = "demo-input";
            String output = "demo-output";
            String dlq = "demo-dlq";
            String group = "demo-group";
            try (var admin = Admin.create(Map.of("bootstrap.servers", bootstrap))) {
                admin.createTopics(List.of(input, output, dlq).stream()
                        .map(topic -> new NewTopic(topic, 1, (short) 1)).toList()).all().get(30, TimeUnit.SECONDS);
            }
            String java = ProcessHandle.current().info().command().orElseThrow();
            String classpath = System.getProperty("surefire.test.class.path", System.getProperty("java.class.path"));
            var consumerClass = userStop ? DemoConsumer.class : SampleConsumer.class;
            var argv = new ArrayList<>(List.of(java, "-cp", classpath, consumerClass.getName(),
                    bootstrap, input, output, dlq, group));
            var signal = temp.resolve("stop-request");
            var audit = temp.resolve("stop-audit");
            if (userStop) {
                argv.add(signal.toString());
            }
            var config = temp.resolve("demo.yaml");
            new ObjectMapper(new YAMLFactory()).writeValue(config.toFile(), Map.of(
                    "apiVersion", "streamjack.dev/v1alpha1", "kind", "ConsumerTest",
                    "spec", Map.of("bootstrap", bootstrap, "topics", Map.of("input", input, "output", output, "dlq", dlq),
                            "group", Map.of("id", group, "type", "classic"), "commands", Map.of("start", argv),
                            "stop", userStop ? Map.of("timeoutSeconds", 10, "command", List.of(java, "-cp", classpath,
                                    DemoStopCommand.class.getName(), signal.toString(), audit.toString())) : Map.of(),
                            "schedule", Map.of("stopAfterMillis", 6000, "toleranceMillis", 5000),
                            "timeouts", Map.of("assignmentSeconds", 60),
                            "records", List.of(Map.of("key", "ok", "value", "ok value", "headers", Map.of("demo", "yes")),
                                    Map.of("key", "fail", "value", "fail value")))));
            var actualRun = new AtomicReference<ConsumerDemo.Run>();
            var stdout = new ByteArrayOutputStream();
            int exit = ConsumerTestCli.execute(new String[]{"run", config.toString(), artifacts.toString()},
                    new PrintStream(stdout, false, StandardCharsets.UTF_8), System.err, (settings, log) -> {
                        var collected = ConsumerDemo.run(settings, log);
                        actualRun.set(collected);
                        return collected.evidence();
                    });
            assertEquals(0, exit, stdout.toString(StandardCharsets.UTF_8));
            String text = stdout.toString(StandardCharsets.UTF_8);
            assertTrue(text.contains("Result: CLEAN."), text);
            assertTrue(text.contains("ok: OK. Committed and seen once, in the output topic."), text);
            assertTrue(text.contains("fail: OK. Committed and seen once, in the DLQ."), text);
            assertTrue(text.contains("Technical: status=CLEAN, destination=PASS, timing=INCONCLUSIVE"), text);
            assertTrue(Files.exists(artifacts.resolve("app.log")), "the app's output must be kept");
            run = actualRun.get();
            assertEquals(2, run.children().size());
            assertTrue(run.children().stream().noneMatch(ProcessHandle::isAlive), "both children must be gone");
            if (userStop) {
                assertEquals(List.of("stopped", "stopped"), Files.readAllLines(audit));
            }
        }

        var history = run.history();
        assertEquals(History.Status.COMPLETE, history.completeness().status());
        assertEquals(List.of("ok"), records(history, EFFECT_RECORDED));
        assertEquals(List.of("fail"), records(history, DLQ_OBSERVED));
        assertEquals(List.of("ok", "fail"), records(history, STOPPED));
        assertEquals(List.of("ok", "fail"), records(history, RESTARTED));
        var commits = history.events().stream().filter(event -> event.type() == OFFSET_COMMITTED).toList();
        assertEquals(List.of(2L, 2L), commits.stream().map(HistoryEvent::offset).toList());
        assertEquals(List.of("before-stop", "restart"), commits.stream().map(HistoryEvent::phase).toList());
        assertNotEquals(run.timing().snapshotOwner(), run.restartedOwner());
        assertEquals(2L, run.timing().snapshotCommittedNextOffset());
        assertTrue(run.timing().snapshotAgeNanos() >= 0);
        assertEquals(Duration.ofSeconds(6).toNanos(), run.timing().plannedStopDelayNanos());
        assertTrue(run.timing().actualStopDelayNanos() >= run.timing().plannedStopDelayNanos());

        var destination = DeliveryChecks.missingExpectedDestination(history);
        assertEquals(Verdict.PASS, destination.verdict());
        assertEquals(Map.of("ok", Verdict.PASS, "fail", Verdict.PASS), verdicts(destination));
        assertTrue(destination.unsettledRecordIds().isEmpty());
        // A commit snapshot and a topic observation do not establish handler completion order.
        var timing = DeliveryChecks.acknowledgedBeforeCompletion(history);
        assertEquals(Map.of("ok", Verdict.INCONCLUSIVE, "fail", Verdict.INCONCLUSIVE), verdicts(timing));

        // The broker is already stopped. Replay consumes only the saved history.
        assertEquals(history, new HistoryReader().read(saved));
        assertEquals(destination, Histories.check(saved));
        var mapper = new ObjectMapper();
        assertEquals(mapper.readTree(mapper.writeValueAsBytes(TrialSummary.from(history, run.timing()))),
                mapper.readTree(artifacts.resolve("summary.json").toFile()));
    }

    private static List<String> records(History history, HistoryEvent.Type type) {
        return history.events().stream().filter(event -> event.type() == type).map(HistoryEvent::recordId).toList();
    }

    private static Map<String, Verdict> verdicts(DeliveryChecks.Result result) {
        var byRecord = new java.util.HashMap<String, Verdict>();
        result.records().forEach(record -> byRecord.put(record.recordId(), record.verdict()));
        return byRecord;
    }
}
