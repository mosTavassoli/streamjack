package io.github.mostavassoli.streamjack.consumer;

import static org.junit.jupiter.api.Assertions.*;

import com.github.dockerjava.api.model.ExposedPort;
import com.github.dockerjava.api.model.PortBinding;
import com.github.dockerjava.api.model.Ports;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.testcontainers.postgresql.PostgreSQLContainer;

class OrdersExampleIT {
    @Test
    void shippedQuickstartFindsLossAndOneEditFixesIt(@TempDir Path temp) throws Exception {
        var yaml = temp.resolve("orders-postgres.yaml");
        Files.copy(Path.of("examples/orders-postgres.yaml"), yaml);
        Files.copy(Path.of(System.getProperty("consumer.cli.jar")), temp.resolve("streamjack-consumer-cli.jar"));
        // Use the example's host, port, user and container name so no substitutions are needed in the first run.
        try (var db = new PostgreSQLContainer("postgres:17.12-alpine")
                .withDatabaseName("postgres").withUsername("postgres").withPassword("streamjack-demo")
                .withCreateContainerCmdModifier(command -> {
                    command.withName("streamjack-orders-demo-db");
                    command.getHostConfig().withPortBindings(
                            new PortBinding(Ports.Binding.bindIpAndPort("127.0.0.1", 5433), new ExposedPort(5432)));
                })) {
            db.start();
            var broken = run(temp, "orders-1");
            assertEquals(1, broken.exit(), broken.text());
            assertTrue(broken.text().contains("POSSIBLE LOSS"), broken.text());
            var source = Files.readString(yaml);
            assertTrue(source.contains("\"commit-first\""));
            Files.writeString(yaml, source.replace("\"commit-first\"", "\"store-first\""));
            var fixed = run(temp, "orders-2");
            assertEquals(0, fixed.exit(), fixed.text());
            assertTrue(fixed.text().contains("Result: CLEAN."), fixed.text());
        }
    }

    private static Trial run(Path directory, String output) throws Exception {
        String java = ProcessHandle.current().info().command().orElseThrow();
        var log = directory.resolve(output + ".log");
        var cli = new ProcessBuilder(java, "-jar", "streamjack-consumer-cli.jar",
                "run", "orders-postgres.yaml", output, "--disposable-kafka")
                .directory(directory.toFile()).redirectErrorStream(true).redirectOutput(log.toFile()).start();
        if (!cli.waitFor(13, TimeUnit.MINUTES)) {
            cli.destroyForcibly().waitFor();
            fail("CLI timed out: " + Files.readString(log));
        }
        return new Trial(cli.exitValue(), Files.readString(log));
    }

    private record Trial(int exit, String text) {
    }
}
