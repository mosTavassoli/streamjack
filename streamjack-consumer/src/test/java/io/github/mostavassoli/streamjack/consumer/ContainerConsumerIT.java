package io.github.mostavassoli.streamjack.consumer;

import static org.junit.jupiter.api.Assertions.*;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import io.github.mostavassoli.streamjack.core.history.HistoryEvent;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.slf4j.LoggerFactory;
import org.testcontainers.containers.Network;
import org.testcontainers.kafka.KafkaContainer;

class ContainerConsumerIT {
    private static final String JRE = "eclipse-temurin:21-jre@sha256:d77e090ae1f6970c047b443c6f0a6c1358b0426d44432bb5a7753408cd43de0d";

    @Test
    void runsAndStopsTheBundledConsumerInAContainerViaUserArgv(@TempDir Path temp) throws Exception {
        assumeTrue(dockerAvailable(), "docker CLI is not on PATH");
        docker(Duration.ofMinutes(3), "pull", JRE);
        Path mount = Files.createDirectory(temp.resolve("app"));
        Files.copy(Path.of(System.getProperty("demo.test.jar")), mount.resolve("demo.jar"));
        copyDependency(mount, KafkaConsumer.class);
        copyDependency(mount, LoggerFactory.class);

        String app = "streamjack-consumer-it-" + UUID.randomUUID();
        String listener = "broker:19092";
        var topics = new ConsumerConfig.Topics("input", "output", "dlq");
        try (var network = Network.newNetwork();
             var kafka = new KafkaContainer("apache/kafka:4.2.1").withNetwork(network).withListener(listener)) {
            kafka.start();
            try (var admin = Admin.create(Map.of("bootstrap.servers", kafka.getBootstrapServers()))) {
                admin.createTopics(topics.all().stream().map(topic -> new NewTopic(topic, 1, (short) 1)).toList())
                        .all().get(30, TimeUnit.SECONDS);
            }
            var start = List.of("docker", "run", "--rm", "--name", app, "--network", network.getId(),
                    "--mount", "type=bind,source=" + mount.toAbsolutePath() + ",target=/app,readonly",
                    JRE, "java", "-cp", "/app/*", DemoConsumer.class.getName(), listener,
                    topics.input(), topics.output(), topics.dlq(), "container-group");
            var stop = new ConsumerConfig.Stop(List.of("docker", "stop", "--time", "2", app), Duration.ofSeconds(20));
            var config = new ConsumerConfig(kafka.getBootstrapServers(), topics, "container-group", start,
                    List.of(new ConsumerConfig.Input("ok", "ok value", Map.of()),
                            new ConsumerConfig.Input("fail", "fail value", Map.of())),
                    stop, new ConsumerConfig.Schedule(Duration.ofSeconds(6), Duration.ofSeconds(5)),
                    Duration.ofSeconds(75), Duration.ofSeconds(20), Duration.ofSeconds(2));
            try {
                var run = ConsumerDemo.run(config);
                var summary = TrialSummary.from(run.history(), run.timing());
                assertEquals(TrialSummary.Status.CLEAN, summary.status(), summary::text);
                assertEquals(List.of(
                        new TrialSummary.Input("ok", true, 1, 0, false, List.of()),
                        new TrialSummary.Input("fail", true, 0, 1, false, List.of())), summary.inputs());
                assertEquals(2, run.history().events().stream()
                        .filter(event -> event.type() == HistoryEvent.Type.STOPPED).count());
                assertNotEquals(run.timing().snapshotOwner(), run.restartedOwner());
                assertEquals(2, run.children().size());
                assertTrue(run.children().stream().noneMatch(ProcessHandle::isAlive));
                assertTrue(docker(Duration.ofSeconds(20), "ps", "-q", "--filter", "name=^/" + app + "$").isBlank());
            } finally {
                // This random name belongs only to the fixture. Remove it if an assertion or launch failed.
                var removal = launchDocker("rm", "-f", app);
                if (!removal.waitFor(20, TimeUnit.SECONDS)) {
                    removal.destroyForcibly();
                    assertTrue(removal.waitFor(10, TimeUnit.SECONDS), "Docker cleanup command did not exit");
                }
            }
        }
    }

    private static void copyDependency(Path mount, Class<?> type) throws Exception {
        var source = Path.of(type.getProtectionDomain().getCodeSource().getLocation().toURI());
        Files.copy(source, mount.resolve(source.getFileName()));
    }

    private static boolean dockerAvailable() throws InterruptedException {
        final Process process;
        try {
            process = launchDocker("--version");
        } catch (IOException notFound) {
            return false;
        }
        if (!process.waitFor(10, TimeUnit.SECONDS)) {
            process.destroyForcibly();
            throw new IllegalStateException("docker --version did not finish");
        }
        return process.exitValue() == 0;
    }

    private static String docker(Duration timeout, String... args) throws Exception {
        var process = launchDocker(args);
        if (!process.waitFor(timeout.toMillis(), TimeUnit.MILLISECONDS)) {
            process.destroyForcibly();
            assertTrue(process.waitFor(10, TimeUnit.SECONDS), "Docker command did not exit");
            fail("Docker command timed out: " + args[0]);
        }
        String output = new String(process.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        assertEquals(0, process.exitValue(), output);
        return output;
    }

    private static Process launchDocker(String... args) throws IOException {
        var argv = new ArrayList<>(List.of("docker"));
        argv.addAll(List.of(args));
        return new ProcessBuilder(argv).redirectErrorStream(true).start();
    }
}
