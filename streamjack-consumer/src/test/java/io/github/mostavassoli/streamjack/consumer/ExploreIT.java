package io.github.mostavassoli.streamjack.consumer;

import static org.junit.jupiter.api.Assertions.*;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.dataformat.yaml.YAMLFactory;
import java.net.ServerSocket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** The packaged CLI explores apps with known answers. It is told no time and nothing about the app. */
class ExploreIT {
    private static final String JAVA = ProcessHandle.current().info().command().orElseThrow();

    /** It commits a record before it writes the output, so a kill in between loses exactly that record. */
    @Test
    void findsTheLossOfAnAppThatCommitsTooEarly(@TempDir Path temp) throws Exception {
        var run = explore(temp, "early", 2, 3);
        assertEquals(1, run.exit(), run.text());
        for (int commit = 1; commit <= 2; commit++) {
            var before = run.trials("before commit " + commit);
            assertEquals(1, before.size(), run.text());
            assertProblem(before.getFirst(), List.of(), List.of(), run);
            var after = run.trials("after commit " + commit);
            assertEquals(4, after.size(), run.text());
            for (var trial : after) {
                assertProblem(trial, List.of("r" + commit), List.of(), run);
            }
        }
        assertTrue(run.text().contains("2 of 4 kill moments possibly lost a record."), run.text());
    }

    /** Each trial starts with an empty file only because of the reset command. Otherwise it would be rejected. */
    @Test
    void findsTheRepeatOfAnAppThatWritesToADatabaseAndCommitsLate(@TempDir Path temp) throws Exception {
        var run = explore(temp, "late", 1, 2);
        assertEquals(1, run.exit(), run.text());
        var before = run.trials("before commit 1");
        assertEquals(4, before.size(), run.text());
        for (var trial : before) {
            assertProblem(trial, List.of(), List.of("r1"), run);
        }
        var after = run.trials("after commit 1");
        assertEquals(1, after.size(), run.text());
        assertProblem(after.getFirst(), List.of(), List.of(), run);
        assertTrue(run.text().contains("and none lost one."), run.text());
    }

    /** It lets the client commit finished work about once a second, so the offsets differ between trials. */
    @Test
    void toleratesOtherOffsetsInAnAppThatCommitsOnATimer(@TempDir Path temp) throws Exception {
        var run = explore(temp, "timer", 1, 20);
        for (var trial : run.report().path("trials")) {
            assertEquals("COUNTED", trial.path("status").asText(), run.text());
            assertTrue(trial.path("lost").isEmpty(), run.text());
        }
        assertFalse(run.trials("before commit 1").getFirst().path("repeated").isEmpty(), run.text());
        assertTrue(run.text().contains("and none lost one."), run.text());
    }

    @Test
    void saysThatNothingWasTestedWhenTheAppNeverCommits(@TempDir Path temp) throws Exception {
        var run = explore(temp, "never", 2, 2);
        assertEquals(5, run.exit(), run.text());
        assertTrue(run.text().contains("NOT VERIFIED"), run.text());
        assertTrue(run.report().path("trials").size() <= 2, run.text());
    }

    private static void assertProblem(JsonNode trial, List<String> lost, List<String> repeated, Run run) {
        assertEquals("COUNTED", trial.path("status").asText(), run.text());
        assertEquals(new ObjectMapper().valueToTree(lost), trial.path("lost"), run.text());
        assertEquals(new ObjectMapper().valueToTree(repeated), trial.path("repeated"), run.text());
    }

    private record Run(int exit, String text, JsonNode report) {
        List<JsonNode> trials(String moment) {
            var found = new ArrayList<JsonNode>();
            report.path("trials").forEach(trial -> {
                if (trial.path("moment").asText().equals(moment)) {
                    found.add(trial);
                }
            });
            return found;
        }
    }

    private static List<String> app(String... arguments) {
        var command = new ArrayList<>(List.of(JAVA, "-cp", System.getProperty("java.class.path"),
                CommitModeConsumer.class.getName()));
        command.addAll(List.of(arguments));
        return command;
    }

    private static Run explore(Path temp, String mode, int commits, int records) throws Exception {
        int port;
        try (var free = new ServerSocket(0)) {
            port = free.getLocalPort();
        }
        String bootstrap = "127.0.0.1:" + port;
        var config = temp.resolve("test.yaml");
        boolean database = mode.equals("late");
        String file = temp.resolve("database.txt").toString();
        var spec = new HashMap<String, Object>(Map.of("bootstrap", bootstrap,
                "topics", database ? Map.of("input", "in") : Map.of("input", "in", "output", "out", "dlq", "dlq"),
                "group", Map.of("id", "group", "type", "classic"),
                "commands", Map.of("start", app(mode, bootstrap, "in", database ? file : "out", "group")),
                "timeouts", Map.of("recoverySeconds", 12),
                "records", List.of(Map.of("key", "r{i}", "value", "value", "count", records))));
        if (database) {
            spec.put("results", Map.of("command", app("print", file)));
            spec.put("reset", Map.of("command", app("clear", file)));
        }
        new ObjectMapper(new YAMLFactory()).writeValue(config.toFile(), Map.of("apiVersion", "streamjack.dev/v1alpha1",
                "kind", "ConsumerTest", "spec", spec));
        var log = temp.resolve("cli.log");
        var artifacts = temp.resolve("artifacts");
        var cli = new ProcessBuilder(JAVA, "-jar", System.getProperty("consumer.cli.jar"), "explore", config.toString(),
                artifacts.toString(), "--disposable-kafka", "--commits", "" + commits)
                .redirectErrorStream(true).redirectOutput(log.toFile()).start();
        if (!cli.waitFor(25, TimeUnit.MINUTES)) {
            cli.destroy();
            if (!cli.waitFor(2, TimeUnit.MINUTES)) {
                cli.destroyForcibly().waitFor();
            }
            fail("CLI timed out: " + Files.readString(log));
        }
        String text = Files.readString(log);
        assertTrue(Files.exists(artifacts.resolve(Explorer.FILE)), text);
        return new Run(cli.exitValue(), text, new ObjectMapper().readTree(artifacts.resolve(Explorer.FILE).toFile()));
    }
}
