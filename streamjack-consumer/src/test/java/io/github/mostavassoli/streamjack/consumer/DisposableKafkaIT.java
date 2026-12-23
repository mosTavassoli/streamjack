package io.github.mostavassoli.streamjack.consumer;

import static org.junit.jupiter.api.Assertions.*;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.dataformat.yaml.YAMLFactory;
import java.net.ServerSocket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.kafka.clients.admin.Admin;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class DisposableKafkaIT {
    @Test
    void repeatsTheSameConfigWithoutManualSetupAndLeavesNoContainer(@TempDir Path temp) throws Exception {
        int port = freePort();
        var config = config(temp, port);
        String java = ProcessHandle.current().info().command().orElseThrow();
        for (int trial = 1; trial <= 2; trial++) {
            var log = temp.resolve("cli-" + trial + ".log");
            var cli = new ProcessBuilder(java, "-jar", System.getProperty("consumer.cli.jar"), "run", config.toString(),
                    temp.resolve("artifacts-" + trial).toString(), "--disposable-kafka")
                    .redirectErrorStream(true).redirectOutput(log.toFile()).start();
            // Longer than the ten minutes allowed for the first image download.
            if (!cli.waitFor(13, TimeUnit.MINUTES)) {
                cli.destroyForcibly().waitFor();
                String leftover = containers(port);
                if (!leftover.isEmpty()) {
                    docker("rm", "--force", "--volumes", leftover);
                }
                fail("CLI timed out: " + Files.readString(log));
            }
            String text = Files.readString(log);
            assertEquals(0, cli.exitValue(), text);
            assertTrue(text.contains("Kafka: disposable " + DisposableKafka.IMAGE), text);
            assertTrue(text.contains("Result: CLEAN."), text);
            assertEquals("", containers(port));
        }
    }

    @Test
    void startsAgainOnTheSamePortInOneJvm(@TempDir Path temp) throws Exception {
        int port = freePort();
        var config = ConsumerConfig.read(config(temp, port));
        for (int trial = 1; trial <= 3; trial++) {
            try (var kafka = DisposableKafka.start(config, System.out, System.err)) {
                assertEquals(1, containers(port).lines().count(), kafka.name());
            }
            assertEquals("", containers(port));
        }
    }

    @Test
    void removesTheContainerWhenInterruptedDuringStartup(@TempDir Path temp) throws Exception {
        int port = freePort();
        var config = ConsumerConfig.read(config(temp, port));
        var outcome = new AtomicReference<Exception>();
        var starting = new Thread(() -> {
            try (var kafka = DisposableKafka.start(config, System.out, System.err)) {
                outcome.set(new IllegalStateException("Started before the interrupt: " + kafka.name()));
            } catch (Exception failed) {
                outcome.set(failed);
            }
        });
        starting.start();
        long deadline = System.nanoTime() + TimeUnit.MINUTES.toNanos(11);
        while (containers(port).isEmpty() && starting.isAlive() && System.nanoTime() < deadline) {
            Thread.sleep(50);
        }
        starting.interrupt();
        starting.join(TimeUnit.MINUTES.toMillis(3));
        assertFalse(starting.isAlive());
        assertInstanceOf(InterruptedException.class, outcome.get());
        assertEquals("", containers(port));
    }

    @Test
    void createsTopicsOnlyOnItsOwnClusterAndRemovesTheContainerOnClose(@TempDir Path temp) throws Exception {
        var config = ConsumerConfig.read(config(temp, freePort()));
        String name;
        try (var kafka = DisposableKafka.start(config, System.out, System.err)) {
            name = kafka.name();
            var rejected = assertThrows(TrialPreflight.Rejected.class, () -> DisposableKafka.provision(
                    config.bootstrap(), "another-cluster", List.of("must-not-exist"), config.group(),
                    Duration.ofSeconds(30)));
            assertTrue(rejected.getMessage().contains("Another Kafka cluster answered"), rejected.getMessage());
            try (var admin = Admin.create(Map.of("bootstrap.servers", config.bootstrap()))) {
                assertEquals(Set.copyOf(config.topics().all()), admin.listTopics().names().get(30, TimeUnit.SECONDS));
            }
            assertFalse(docker("ps", "--quiet", "--filter", "name=" + name).isEmpty());
        }
        assertEquals("", docker("ps", "--all", "--quiet", "--filter", "name=" + name));
    }

    private static Path config(Path temp, int port) throws Exception {
        String bootstrap = "127.0.0.1:" + port;
        String java = ProcessHandle.current().info().command().orElseThrow();
        var file = temp.resolve("config.yaml");
        new ObjectMapper(new YAMLFactory()).writeValue(file.toFile(), Map.of(
                "apiVersion", "streamjack.dev/v1alpha1", "kind", "ConsumerTest",
                "spec", Map.of("bootstrap", bootstrap,
                        "topics", Map.of("input", "in", "output", "out", "dlq", "dlq"),
                        "group", Map.of("type", "classic", "id", "group"),
                        "commands", Map.of("start", List.of(java, "-cp", System.getProperty("consumer.cli.jar"),
                                SampleConsumer.class.getName(), bootstrap, "in", "out", "dlq", "group")),
                        "schedule", Map.of("stopAfterMillis", 6000, "toleranceMillis", 5000),
                        "timeouts", Map.of("assignmentSeconds", 60, "recoverySeconds", 5),
                        "records", List.of(Map.of("key", "ok", "value", "ok value"),
                                Map.of("key", "fail", "value", "fail value")))));
        return file;
    }

    /** Includes created and stopped containers. The port is part of the name. */
    private static String containers(int port) throws Exception {
        return docker("ps", "--all", "--quiet", "--filter", "name=" + DisposableKafka.NAME_PREFIX + port + "-");
    }

    private static int freePort() throws Exception {
        try (var socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        }
    }

    private static String docker(String... arguments) throws Exception {
        var argv = new ArrayList<>(List.of("docker"));
        argv.addAll(List.of(arguments));
        var process = new ProcessBuilder(argv).redirectErrorStream(true).start();
        String output = new String(process.getInputStream().readAllBytes(), StandardCharsets.UTF_8).strip();
        assertEquals(0, process.waitFor(), output);
        return output;
    }
}
