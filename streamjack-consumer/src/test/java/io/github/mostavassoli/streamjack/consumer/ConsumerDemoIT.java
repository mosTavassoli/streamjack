package io.github.mostavassoli.streamjack.consumer;

import static io.github.mostavassoli.streamjack.core.history.HistoryEvent.Type.*;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.dataformat.yaml.YAMLFactory;
import io.github.mostavassoli.streamjack.core.check.delivery.DeliveryChecks;
import io.github.mostavassoli.streamjack.core.check.delivery.DeliveryChecks.Verdict;
import io.github.mostavassoli.streamjack.core.history.History;
import io.github.mostavassoli.streamjack.core.history.HistoryEvent;
import io.github.mostavassoli.streamjack.core.history.HistoryReader;
import io.github.mostavassoli.streamjack.testkit.Histories;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.testcontainers.kafka.KafkaContainer;

class ConsumerDemoIT {
    @Test
    void stopsAndRestartsAnExternalConsumerAndReplaysItsEvidence(@TempDir Path temp) throws Exception {
        Path saved = Files.createDirectories(Path.of("target", "consumer-demo")).resolve("history.json");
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
            var argv = List.of(java, "-cp", classpath, DemoConsumer.class.getName(),
                    bootstrap, input, output, dlq, group);
            var config = temp.resolve("demo.yaml");
            new ObjectMapper(new YAMLFactory()).writeValue(config.toFile(),
                    new DemoConfig(bootstrap, input, output, dlq, group, argv));
            run = ConsumerDemo.run(config, saved);
            assertEquals(2, run.children().size());
            assertTrue(run.children().stream().noneMatch(ProcessHandle::isAlive), "both children must be gone");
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
