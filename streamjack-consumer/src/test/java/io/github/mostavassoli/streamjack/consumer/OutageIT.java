package io.github.mostavassoli.streamjack.consumer;

import static org.junit.jupiter.api.Assertions.*;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.dataformat.yaml.YAMLFactory;
import java.net.InetAddress;
import java.net.ServerSocket;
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

/** Apps with known answers whose PostgreSQL goes out of reach, checked with the packaged CLI. */
class OutageIT {
    private static final KafkaContainer KAFKA = new KafkaContainer("apache/kafka:4.2.1");
    private static final PostgreSQLContainer DATABASE = new PostgreSQLContainer("postgres:17.12-alpine");
    private static final String JAVA = ProcessHandle.current().info().command().orElseThrow();

    @BeforeAll
    static void start() {
        KAFKA.start();
        DATABASE.start();
    }

    @AfterAll
    static void stop() {
        DATABASE.stop();
        KAFKA.stop();
    }

    @Test
    void findsTheRecordThatWasCommittedBeforeItWasStored(@TempDir Path temp) throws Exception {
        var trial = run(temp, "early", "hit", 2000);
        assertEquals(1, trial.exit(), trial.text());
        assertTrue(trial.text().contains("hit: POSSIBLE LOSS."), trial.text());
        assertTrue(trial.text().contains("ok: OK."), trial.text());
        assertTrue(trial.text().contains("s after the outage started."), trial.text());
        assertTrue(trial.summary().path("outage").path("started").booleanValue());
        assertTrue(trial.summary().path("outage").path("droppedBytes").longValue() > 0);
        assertTrue(trial.summary().path("stopTiming").path("actualStopDelayNanos").longValue() >= 2_000_000_000L);
    }

    @Test
    void isCleanForAnAppThatCommitsAfterTheDatabaseAnswered(@TempDir Path temp) throws Exception {
        var trial = run(temp, "late", "hit", 2000);
        assertEquals(0, trial.exit(), trial.text());
        assertTrue(trial.text().contains("Result: CLEAN."), trial.text());
        assertTrue(trial.summary().path("outage").path("started").booleanValue());
    }

    @Test
    void doesNotVerifyAnythingWithoutTheOutage(@TempDir Path temp) throws Exception {
        // The app loses nothing here, but the planned test did not happen.
        var trial = run(temp, "late", "never-sent", 2000);
        assertEquals(5, trial.exit(), trial.text());
        assertTrue(trial.text().contains("Result: NOT VERIFIED."), trial.text());
        assertTrue(trial.text().contains("The outage did not start"), trial.text());
        assertFalse(trial.text().contains("LOSS"), trial.text());
        assertFalse(trial.summary().path("outage").path("started").booleanValue());
    }

    private record Trial(int exit, String text, JsonNode summary) {
    }

    private static Trial run(Path temp, String mode, String text, int killAfterMillis) throws Exception {
        try (var connection = DATABASE.createConnection(""); var statement = connection.createStatement()) {
            statement.execute("DROP TABLE IF EXISTS " + mode + "; CREATE TABLE " + mode + " (id text)");
        }
        String id = UUID.randomUUID().toString();
        String input = "in-" + id;
        try (var admin = Admin.create(Map.of("bootstrap.servers", KAFKA.getBootstrapServers()))) {
            admin.createTopics(List.of(new NewTopic(input, 1, (short) 1))).all().get(30, TimeUnit.SECONDS);
        }
        int listen;
        try (var free = new ServerSocket(0, 1, InetAddress.getLoopbackAddress())) {
            listen = free.getLocalPort();
        }
        // The marker exists already, so the app never hangs by itself.
        var marker = Files.createFile(temp.resolve("marker"));
        var start = List.of(JAVA, "-cp", System.getProperty("java.class.path"), DatabaseConsumer.class.getName(), mode,
                KAFKA.getBootstrapServers(), input, "group-" + id, "jdbc:postgresql://127.0.0.1:" + listen + "/test",
                marker.toString());
        var spec = new HashMap<String, Object>(Map.of("bootstrap", KAFKA.getBootstrapServers(),
                "topics", Map.of("input", input), "group", Map.of("id", "group-" + id, "type", "classic"),
                "commands", Map.of("start", start),
                "results", Map.of("command", List.of("docker", "exec", DATABASE.getContainerId(), "psql", "-U", "test", "-d",
                        "test", "-Atc", "SELECT id FROM " + mode)),
                "schedule", Map.of("toleranceMillis", 5000),
                "records", List.of(Map.of("key", "ok", "value", "1"), Map.of("key", "hit", "value", "2"),
                        Map.of("key", "after", "value", "3"))));
        spec.put("outage", Map.of("listen", "127.0.0.1:" + listen, "target", "127.0.0.1:" + DATABASE.getMappedPort(5432),
                "startWhenSent", text, "killAfterMillis", killAfterMillis));
        var config = temp.resolve("test.yaml");
        new ObjectMapper(new YAMLFactory()).writeValue(config.toFile(),
                Map.of("apiVersion", "streamjack.dev/v1alpha1", "kind", "ConsumerTest", "spec", spec));
        var log = temp.resolve("cli.log");
        var artifacts = temp.resolve("artifacts");
        var cli = new ProcessBuilder(JAVA, "-jar", System.getProperty("consumer.cli.jar"), "run", config.toString(),
                artifacts.toString()).redirectErrorStream(true).redirectOutput(log.toFile()).start();
        if (!cli.waitFor(4, TimeUnit.MINUTES)) {
            cli.destroyForcibly().waitFor();
            fail("CLI timed out: " + Files.readString(log));
        }
        var summary = artifacts.resolve("summary.json");
        assertTrue(Files.exists(summary), Files.readString(log));
        return new Trial(cli.exitValue(), Files.readString(log), new ObjectMapper().readTree(summary.toFile()));
    }
}
