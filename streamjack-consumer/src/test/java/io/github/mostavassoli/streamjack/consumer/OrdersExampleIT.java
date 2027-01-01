package io.github.mostavassoli.streamjack.consumer;

import static org.junit.jupiter.api.Assertions.*;

import com.github.dockerjava.api.model.ExposedPort;
import com.github.dockerjava.api.model.PortBinding;
import com.github.dockerjava.api.model.Ports;
import java.io.File;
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
                .withDatabaseName("streamjack_orders_demo").withUsername("postgres").withPassword("streamjack-demo")
                .withCreateContainerCmdModifier(command -> {
                    command.withName("streamjack-orders-demo-db");
                    command.getHostConfig().withPortBindings(
                            new PortBinding(Ports.Binding.bindIpAndPort("127.0.0.1", 5433), new ExposedPort(5432)));
                })) {
            db.start();
            var seed = db.execInContainer("psql", "-X", "-U", "postgres", "-d", "postgres", "-v", "ON_ERROR_STOP=1",
                    "-c", "CREATE TABLE orders (id text); INSERT INTO orders VALUES ('leave-me-alone')");
            assertEquals(0, seed.getExitCode(), seed.getStderr());
            var broken = run(temp, "orders-1");
            assertEquals(1, broken.exit(), broken.text());
            assertTrue(broken.text().contains("POSSIBLE LOSS"), broken.text());
            var source = Files.readString(yaml);
            assertTrue(source.contains("\"commit-first\""));
            Files.writeString(yaml, source.replace("\"commit-first\"", "\"store-first\""));
            var fixed = run(temp, "orders-2");
            assertEquals(0, fixed.exit(), fixed.text());
            assertTrue(fixed.text().contains("Result: CLEAN."), fixed.text());
            var untouched = db.execInContainer("psql", "-X", "-U", "postgres", "-d", "postgres",
                    "-Atc", "SELECT id FROM orders");
            assertEquals(0, untouched.getExitCode(), untouched.getStderr());
            assertEquals("leave-me-alone", untouched.getStdout().strip());
        }
    }

    private static Trial run(Path directory, String output) throws Exception {
        String java = ProcessHandle.current().info().command().orElseThrow();
        var log = directory.resolve(output + ".log");
        var launcher = new ProcessBuilder(java, "-jar", "streamjack-consumer-cli.jar",
                "run", "orders-postgres.yaml", output, "--disposable-kafka")
                .directory(directory.toFile()).redirectErrorStream(true).redirectOutput(log.toFile());
        // The YAML calls java by name. Let it find Maven's JVM, even when JAVA_HOME and PATH disagree.
        var env = launcher.environment();
        var path = env.containsKey("PATH") || File.separatorChar != '\\' ? "PATH"
                : env.keySet().stream().filter(key -> key.equalsIgnoreCase("PATH")).findFirst().orElse("PATH");
        var javaBin = Path.of(java).getParent();
        env.compute(path, (key, previous) -> javaBin
                + (previous == null || previous.isEmpty() ? "" : File.pathSeparator + previous));
        var cli = launcher.start();
        if (!cli.waitFor(13, TimeUnit.MINUTES)) {
            cli.destroyForcibly().waitFor();
            fail("CLI timed out: " + Files.readString(log));
        }
        return new Trial(cli.exitValue(), Files.readString(log));
    }

    private record Trial(int exit, String text) {
    }
}
