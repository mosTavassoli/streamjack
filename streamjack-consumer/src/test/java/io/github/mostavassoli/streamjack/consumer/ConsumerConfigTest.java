package io.github.mostavassoli.streamjack.consumer;

import static org.junit.jupiter.api.Assertions.*;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

class ConsumerConfigTest {
    private static final String CONFIG = """
            apiVersion: streamjack.dev/v1alpha1
            kind: ConsumerTest
            spec:
              bootstrap: 'localhost:9092'
              topics: {input: demo-input, output: demo-output, dlq: demo-dlq}
              group: {type: classic, id: demo-group}
              commands:
                start: ['a path with spaces/java', '-cp', 'one argument with spaces', 'DemoConsumer', '']
              stop: {command: ['java', 'Stop'], timeoutSeconds: 8}
              schedule: {stopAfterMillis: 100, toleranceMillis: 25}
              timeouts: {assignmentSeconds: 45, recoverySeconds: 20, quietSeconds: 3}
              records:
                - {key: 'order-{i}', count: 2, value: 'input {i} for ${key}', headers: {source: demo}}
                - {key: poison, value: 'fail ${key}'}
            """;

    @Test
    void parsesArgvAndExpandsOrderedRecords(@TempDir Path temp) throws Exception {
        var config = ConsumerConfig.read(Files.writeString(temp.resolve("test.yaml"), CONFIG));
        assertEquals(List.of("a path with spaces/java", "-cp", "one argument with spaces", "DemoConsumer", ""),
                config.start());
        assertEquals("demo-group", config.group());
        assertEquals(new ConsumerConfig.Stop(List.of("java", "Stop"), Duration.ofSeconds(8)), config.stop());
        assertEquals(new ConsumerConfig.Schedule(Duration.ofMillis(100), Duration.ofMillis(25)), config.schedule());
        assertEquals(Duration.ofSeconds(45), config.assignmentTimeout());
        assertEquals(Duration.ofSeconds(20), config.recoveryTimeout());
        assertEquals(Duration.ofSeconds(3), config.quiet());
        assertEquals(List.of(new ConsumerConfig.Input("order-1", "input 1 for order-1", Map.of("source", "demo")),
                new ConsumerConfig.Input("order-2", "input 2 for order-2", Map.of("source", "demo")),
                new ConsumerConfig.Input("poison", "fail poison", Map.of())), config.records());
    }

    @Test
    void takesAResultCommandInsteadOfAnOutputTopic(@TempDir Path temp) throws Exception {
        String yaml = CONFIG.replace(", output: demo-output, dlq: demo-dlq}", "}")
                .replace("  stop:", "  results: {command: [psql, -Atc, 'SELECT id FROM orders']}\n  stop:");
        var config = ConsumerConfig.read(Files.writeString(temp.resolve("test.yaml"), yaml));
        assertEquals(List.of("psql", "-Atc", "SELECT id FROM orders"), config.results().command());
        assertEquals(List.of("demo-input"), config.topics().all());
        assertEquals(List.of(), config.topics().destinations());
        var withDlq = ConsumerConfig.read(Files.writeString(temp.resolve("dlq.yaml"),
                yaml.replace("input: demo-input}", "input: demo-input, dlq: demo-dlq}")));
        assertEquals(List.of("demo-dlq"), withDlq.topics().destinations());
    }

    @Test
    void theOutageSetsTheKillTime(@TempDir Path temp) throws Exception {
        var config = ConsumerConfig.read(Files.writeString(temp.resolve("test.yaml"), withOutage("")));
        assertEquals(new ConsumerConfig.Outage(15432, 5432, "order-2", 8000), config.outage());
        assertEquals(new ConsumerConfig.Schedule(Duration.ofMillis(8000), Duration.ofMillis(25)), config.schedule());
        assertEquals(config.outage(), config.withBootstrap("127.0.0.1:1").outage());
    }

    private static String withOutage(String more) {
        return CONFIG.replace("stopAfterMillis: 100, ", more).replace("  stop:", "  outage: {listen: '127.0.0.1:15432', "
                + "target: '127.0.0.1:5432', startWhenSent: order-2, killAfterMillis: 8000}\n  stop:");
    }

    private static Arguments outage(String target, String replacement, String message) {
        return Arguments.of(withOutage("").replace(target, replacement), message);
    }

    @ParameterizedTest
    @MethodSource("invalid")
    void rejectsInvalidConfigBeforeAnySideEffects(String yaml, String message, @TempDir Path temp) throws Exception {
        var config = Files.writeString(temp.resolve("test.yaml"), yaml);
        var artifacts = temp.resolve("artifacts");
        var stderr = new ByteArrayOutputStream();
        int exit = ConsumerTestCli.execute(new String[]{"run", config.toString(), artifacts.toString()}, System.out,
                new PrintStream(stderr, false, StandardCharsets.UTF_8), (ignored, log) -> fail("Kafka/process fake called"));
        assertEquals(2, exit);
        assertTrue(stderr.toString(StandardCharsets.UTF_8).contains(message), stderr.toString(StandardCharsets.UTF_8));
        assertFalse(Files.exists(artifacts));
    }

    static Stream<Arguments> invalid() {
        return Stream.of(
                changed("v1alpha1", "v2", "apiVersion must be streamjack.dev/v1alpha1"),
                changed("kind: ConsumerTest", "kind: Scenario", "kind must be ConsumerTest"),
                changed("  stop:", "  results: {command: [psql]}\n  stop:", "spec.topics.output must be left out"),
                changed("  stop:", "  results: {command: []}\n  stop:", "spec.results.command must be a non-empty"),
                changed("  stop:", "  results: {command: [psql]}\n  action: {path: /refund}\n  stop:",
                        "cannot be used together"),
                changed(", output: demo-output", "", "spec.topics.output must be a string"),
                changed("kind: ConsumerTest", "kind: 17", "kind must be a string"),
                changed("kind: ConsumerTest\n", "", "kind must be a string"),
                changed("spec:\n", "spec:\n  extra: anything\n", "spec.extra is unknown"),
                changed("type: classic", "type: classic, extra: true", "spec.group.extra is unknown"),
                changed("value: 'fail ${key}'", "value: 'fail ${key}', extra: yes", ".extra is unknown"),
                changed("kind: ConsumerTest", "kind: ConsumerTest\nkind: ConsumerTest", "Duplicate field 'kind'"),
                changed("source: demo", "source: demo, source: another", "Duplicate field 'source'"),
                changed("output: demo-output", "output: demo-input", "spec.topics must be distinct"),
                changed("output: demo-output", "output: ' '", "spec.topics.output must not be blank"),
                changed("output: demo-output", "output: ''", "spec.topics.output must not be blank"),
                changed("dlq: demo-dlq", "dlq: false", "spec.topics.dlq must be a string"),
                changed(", dlq: demo-dlq", "", "spec.topics.dlq must be a string"),
                changed("type: classic", "type: share", "share is not supported yet"),
                changed("type: classic", "type: consumer", "spec.group.type must be classic"),
                changed("start: ['a path with spaces/java', '-cp', 'one argument with spaces', 'DemoConsumer', '']",
                        "start: 'java -jar sample.jar'", "non-empty argv array"),
                changed("'one argument with spaces'", "12", "spec.commands.start[2] must be a string"),
                changed("'a path with spaces/java'", "' '", "spec.commands.start[0] must not be blank"),
                changed("count: 2", "count: '2'", ".count must be an integer"),
                changed("count: 2", "count: 1001", ".count must be an integer"),
                changed("order-{i}", "order", ".key must include {i}"),
                changed("key: poison", "key: order-1", ".key duplicates an input key"),
                changed("source: demo", "source: 2", ".headers.source must be a string"),
                changed("value: 'fail ${key}'", "value: null", ".value must be a string"),
                changed("['java', 'Stop']", "'java Stop'", "spec.stop.command must be a non-empty argv array"),
                changed("['java', 'Stop']", "['STOP.CMD']", "must not be a Windows batch file"),
                changed("timeoutSeconds: 8", "timeoutSeconds: '8'", "spec.stop.timeoutSeconds must be an integer"),
                changed("timeoutSeconds: 8", "timeoutSeconds: 0", "spec.stop.timeoutSeconds must be an integer"),
                changed("stopAfterMillis: 100", "stopAfterMillis: -1", "spec.schedule.stopAfterMillis must be an integer"),
                changed("toleranceMillis: 25", "toleranceMillis: 1.5", "spec.schedule.toleranceMillis must be an integer"),
                changed("assignmentSeconds: 45", "assignmentSeconds: false", "spec.timeouts.assignmentSeconds must be an integer"),
                changed("assignmentSeconds: 45", "assignmentSeconds: 45, extra: 1", "spec.timeouts.extra is unknown"),
                changed("recoverySeconds: 20", "recoverySeconds: 0", "spec.timeouts.recoverySeconds must be an integer"),
                changed("quietSeconds: 3", "quietSeconds: '3'", "spec.timeouts.quietSeconds must be an integer"),
                Arguments.of(withOutage("stopAfterMillis: 100, "), "cannot be used together"),
                outage("127.0.0.1:5432", "db.example.com:5432", "spec.outage.target must be 127.0.0.1:<port>"),
                outage("127.0.0.1:15432", "0.0.0.0:15432", "spec.outage.listen must be 127.0.0.1:<port>"),
                outage("127.0.0.1:15432", "127.0.0.1:70000", "spec.outage.listen must be 127.0.0.1:<port>"),
                outage("127.0.0.1:15432", "127.0.0.1:5432", "must be different"),
                outage("startWhenSent: order-2", "startWhenSent: ' '", "spec.outage.startWhenSent must not be blank"),
                outage(", killAfterMillis: 8000", "", "spec.outage.killAfterMillis must be an integer"),
                outage("killAfterMillis: 8000", "killAfterMillis: 8000, seconds: 3", "spec.outage.seconds is unknown"),
                Arguments.of(CONFIG + "---\nkind: ConsumerTest\n", "Trailing token"),
                Arguments.of("", "config must be a mapping"));
    }

    private static Arguments changed(String target, String replacement, String message) {
        return Arguments.of(CONFIG.replace(target, replacement), message);
    }
}
