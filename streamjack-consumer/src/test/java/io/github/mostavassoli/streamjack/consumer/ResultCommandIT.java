package io.github.mostavassoli.streamjack.consumer;

import static org.junit.jupiter.api.Assertions.*;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.dataformat.yaml.YAMLFactory;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;

/** Apps with known answers that write to a real PostgreSQL, checked with the packaged CLI and psql. */
class ResultCommandIT {
    private static final KafkaContainer KAFKA = new KafkaContainer("apache/kafka:4.2.1");
    private static final PostgreSQLContainer DATABASE = new PostgreSQLContainer("postgres:17.12-alpine");
    private static final String JAVA = ProcessHandle.current().info().command().orElseThrow();

    @BeforeAll
    static void start() throws Exception {
        KAFKA.start();
        DATABASE.start();
        try (var connection = DATABASE.createConnection(""); var statement = connection.createStatement()) {
            statement.execute("CREATE TABLE early (id text); CREATE TABLE late (id text);"
                    + " CREATE TABLE broken (id text); CREATE TABLE safe (id text UNIQUE); CREATE TABLE old (id text); INSERT INTO old VALUES ('hit')");
        }
    }

    @AfterAll
    static void stop() {
        DATABASE.stop();
        KAFKA.stop();
    }

    @Test
    void reportsALostRow(@TempDir Path temp) throws Exception {
        var trial = run(temp, "early", "SELECT id FROM early", Map.of());
        assertEquals(1, trial.exit(), trial.text());
        assertTrue(trial.text().contains("hit: POSSIBLE LOSS."), trial.text());
        assertTrue(trial.text().contains("ok: OK. Committed and seen once, in the results."), trial.text());
        assertEquals(0, trial.result("hit"));
        assertEquals(1, trial.result("ok"));
    }

    @Test
    void reportsARowThatWasStoredTwice(@TempDir Path temp) throws Exception {
        var trial = run(temp, "late", "SELECT id FROM late", Map.of());
        assertEquals(1, trial.exit(), trial.text());
        assertTrue(trial.text().contains("hit: DUPLICATED. Seen 2 times (results: 2, DLQ: 0)."), trial.text());
        assertEquals(2, trial.result("hit"));
        assertEquals(1, trial.result("ok"));
    }

    @Test
    void isCleanForAnAppThatStoresOnceAndIgnoresOtherRows(@TempDir Path temp) throws Exception {
        // With a DLQ, and with a row that is no test record.
        var trial = run(temp, "safe", "SELECT id FROM safe UNION ALL SELECT 'another-row'", Map.of("dlq", name("dlq")));
        assertEquals(0, trial.exit(), trial.text());
        assertTrue(trial.text().contains("Result: CLEAN."), trial.text());
        assertTrue(trial.text().contains("Results: 2 line(s) named a test record, 1 did not."), trial.text());
    }

    @Test
    void neverCallsAFailedQueryALoss(@TempDir Path temp) throws Exception {
        // The query works while the table is empty, and fails as soon as the app has stored a row.
        var trial = run(temp, "broken", "SELECT id FROM broken WHERE 1 / (length(id) * 0) = 1", Map.of());
        assertEquals(5, trial.exit(), trial.text());
        assertTrue(trial.text().contains("NOT VERIFIED") && trial.text().contains("exited with code"), trial.text());
        assertFalse(trial.text().contains("LOSS"), trial.text());
        var summary = new ObjectMapper().readTree(trial.artifacts().resolve("summary.json").toFile());
        assertEquals("[\"PARTIAL_EVIDENCE\"]", summary.path("reasons").toString());
        assertEquals(2, summary.path("inputs").size());
        summary.path("inputs").forEach(input -> {
            assertFalse(input.has("results"), input::toString);
            assertTrue(input.path("reasons").isEmpty(), input::toString);
        });
    }

    @Test
    void rejectsOldRowsBeforeTheAppStarts(@TempDir Path temp) throws Exception {
        var trial = run(temp, "early", "SELECT id FROM old", Map.of());
        assertEquals(4, trial.exit(), trial.text());
        assertTrue(trial.text().contains("Results already contain 1 test record(s)"), trial.text());
        assertFalse(Files.exists(temp.resolve("artifacts/app.log")));
    }

    @Test
    void rejectsABrokenQueryBeforeTheAppStarts(@TempDir Path temp) throws Exception {
        var trial = run(temp, "early", "SELECT id FROM no_such_table", Map.of());
        assertEquals(4, trial.exit(), trial.text());
        assertTrue(Files.readString(temp.resolve("artifacts/results.log")).contains("no_such_table"));
        assertFalse(Files.exists(temp.resolve("artifacts/app.log")));
    }

    private record Trial(int exit, String text, Path artifacts) {
        int result(String id) throws Exception {
            for (var input : new ObjectMapper().readTree(artifacts.resolve("summary.json").toFile()).path("inputs")) {
                if (input.path("recordId").asText().equals(id)) {
                    return input.path("results").intValue();
                }
            }
            throw new AssertionError("no " + id);
        }
    }

    private static Trial run(Path temp, String mode, String query, Map<String, String> moreTopics) throws Exception {
        var topics = new HashMap<>(moreTopics);
        topics.put("input", name("in"));
        try (var admin = Admin.create(Map.of("bootstrap.servers", KAFKA.getBootstrapServers()))) {
            admin.createTopics(topics.values().stream().map(topic -> new NewTopic(topic, 1, (short) 1)).toList())
                    .all().get(30, TimeUnit.SECONDS);
        }
        String group = name("group");
        var start = List.of(JAVA, "-cp", System.getProperty("java.class.path"), DatabaseConsumer.class.getName(), mode,
                KAFKA.getBootstrapServers(), topics.get("input"), group, DATABASE.getJdbcUrl(),
                temp.resolve("marker").toString());
        var command = List.of("docker", "exec", DATABASE.getContainerId(), "psql", "-U", "test", "-d", "test", "-Atc", query);
        var config = temp.resolve("test.yaml");
        new ObjectMapper(new YAMLFactory()).writeValue(config.toFile(), Map.of("apiVersion", "streamjack.dev/v1alpha1",
                "kind", "ConsumerTest", "spec", Map.of("bootstrap", KAFKA.getBootstrapServers(), "topics", topics,
                        "group", Map.of("id", group, "type", "classic"), "commands", Map.of("start", start),
                        "results", Map.of("command", command),
                        "schedule", Map.of("stopAfterMillis", 4000, "toleranceMillis", 5000),
                        "records", List.of(Map.of("key", "ok", "value", "1"), Map.of("key", "hit", "value", "2")))));
        var log = temp.resolve("cli.log");
        var artifacts = temp.resolve("artifacts");
        var cli = new ProcessBuilder(JAVA, "-jar", System.getProperty("consumer.cli.jar"), "run", config.toString(),
                artifacts.toString()).redirectErrorStream(true).redirectOutput(log.toFile()).start();
        if (!cli.waitFor(4, TimeUnit.MINUTES)) {
            cli.destroyForcibly().waitFor();
            fail("CLI timed out: " + Files.readString(log));
        }
        return new Trial(cli.exitValue(), Files.readString(log), artifacts);
    }

    private static String name(String role) {
        return role + "-" + UUID.randomUUID();
    }
}
