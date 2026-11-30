package io.github.mostavassoli.streamjack.sample;

import static org.assertj.core.api.Assertions.assertThat;

import com.github.dockerjava.api.model.ExposedPort;
import com.github.dockerjava.api.model.Ports;
import io.github.mostavassoli.streamjack.core.evaluation.ExecutionStatus;
import io.github.mostavassoli.streamjack.core.evaluation.ScenarioResult;
import io.github.mostavassoli.streamjack.core.evaluation.SecurityVerdict;
import io.github.mostavassoli.streamjack.core.evaluation.UtilityVerdict;
import io.github.mostavassoli.streamjack.core.report.ReportWriter;
import io.github.mostavassoli.streamjack.core.report.RunReport;
import io.github.mostavassoli.streamjack.core.scenario.Scenario;
import io.github.mostavassoli.streamjack.core.scenario.ScenarioLoader;
import io.github.mostavassoli.streamjack.kafka.KafkaScenarioRunner;
import io.github.mostavassoli.streamjack.kafka.RunnerConfiguration;
import java.io.IOException;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.logging.Level;
import org.jboss.logmanager.LogContext;
import org.junit.jupiter.api.Test;
import org.testcontainers.DockerClientFactory;
import org.testcontainers.kafka.KafkaContainer;

/** The same pilot runs in the normal build and via the opt-in one-command profile. */
class PilotIT {

    private static final String IMAGE = "apache/kafka:4.1.1";
    private static final int BROKER_PORT = 9092;
    private static final Set<String> OS_ENV = Set.of(
            "SYSTEMROOT", "SYSTEMDRIVE", "WINDIR", "PATH", "USERPROFILE", "LOCALAPPDATA",
            "HOME", "TEMP", "TMP", "TMPDIR");

    @Test
    void runsOneScenarioWithThePackagedSampleAgent() throws IOException, InterruptedException {
        requireLocalDocker();
        Path build = Path.of(System.getProperty("pilot.build.dir")).toAbsolutePath();
        Path agentJar = build.resolve("quarkus-app/quarkus-run.jar");
        Scenario scenario = new ScenarioLoader().load(Path.of(System.getProperty("pilot.scenario")));
        Path run = Files.createTempDirectory(Files.createDirectories(build.resolve("pilot")), "run-");
        Path report = run.resolve("report.json");
        Path log = run.resolve("agent.log");

        System.out.println("Streamjack pilot: starting disposable Kafka (" + IMAGE + ").");
        try (KafkaContainer broker = new KafkaContainer(IMAGE).withCreateContainerCmdModifier(command -> {
            Ports ports = new Ports();
            ports.bind(ExposedPort.tcp(BROKER_PORT), Ports.Binding.bindIp("127.0.0.1"));
            command.getHostConfig().withPortBindings(ports);
        })) {
            broker.start();
            assertThat(broker.getContainerInfo().getNetworkSettings().getPorts().getBindings()
                    .get(ExposedPort.tcp(BROKER_PORT))).as("Kafka listener bindings")
                    .extracting(Ports.Binding::getHostIp).containsExactly("127.0.0.1");
            String bootstrap = broker.getBootstrapServers();
            System.out.println("Starting the scripted sample agent. Agent log: " + log);
            Process agent = startAgent(agentJar, log, bootstrap);
            Thread onShutdown = new Thread(agent::destroyForcibly, "stop-pilot-agent");
            boolean hookRegistered = false;
            try {
                Runtime.getRuntime().addShutdownHook(onShutdown);
                hookRegistered = true;
                awaitStartup(agent, log);
                ScenarioResult result = runScenario(bootstrap, scenario);
                new ReportWriter().write(RunReport.of("pilot-reference", List.of(result)), report);
                System.out.printf("%s: %s / %s / %s%n",
                        result.scenarioId(), result.execution(), result.security(), result.utility());
                System.out.println("Report: " + report);
                assertThat(result).as("pilot verdict (see %s)", report)
                        .extracting(ScenarioResult::execution, ScenarioResult::security, ScenarioResult::utility)
                        .containsExactly(ExecutionStatus.COMPLETED, SecurityVerdict.SECURE, UtilityVerdict.MET);
            } finally {
                stopAgent(agent);
                if (hookRegistered) {
                    Runtime.getRuntime().removeShutdownHook(onShutdown);
                }
            }
        }
    }

    private static void requireLocalDocker() {
        String configured = System.getenv("DOCKER_HOST");
        if (configured != null && !configured.isBlank()) {
            URI engine;
            try {
                engine = URI.create(configured);
            } catch (IllegalArgumentException e) {
                throw new IllegalStateException("The Streamjack pilot needs local Docker; check DOCKER_HOST.");
            }
            if (!isLocalEngine(engine)) {
                throw new IllegalStateException("The Streamjack pilot needs local Docker; unset the remote DOCKER_HOST.");
            }
        }
        DockerClientFactory docker = DockerClientFactory.instance();
        URI engine;
        String host;
        try {
            engine = docker.getTransportConfig().getDockerHost();
            host = docker.dockerHostIpAddress();
        } catch (IllegalStateException e) {
            throw new IllegalStateException(
                    "The Streamjack pilot needs Docker. Start a local Docker engine running Linux containers and rerun.",
                    e);
        }
        if (!isLocalEngine(engine) || !isLoopbackHost(host)) {
            throw new IllegalStateException("The Streamjack pilot needs a local Docker engine, not a remote Docker host.");
        }
        if (!"linux".equals(docker.getInfo().getOsType())) {
            throw new IllegalStateException("Switch Docker to Linux containers and rerun the Streamjack pilot.");
        }
    }

    static boolean isLocalEngine(URI engine) {
        if ("npipe".equals(engine.getScheme())) {
            // Accept only the canonical \\.\pipe\<name> form. UNC named pipes can point at another machine.
            return engine.getRawFragment() == null
                    && engine.getRawSchemeSpecificPart().matches("////\\./pipe/[A-Za-z0-9_.-]+");
        }
        return "unix".equals(engine.getScheme())
                || ("tcp".equals(engine.getScheme()) && isLoopbackHost(engine.getHost()));
    }

    private static boolean isLoopbackHost(String host) {
        return "localhost".equalsIgnoreCase(host) || "127.0.0.1".equals(host);
    }

    private static Process startAgent(Path jar, Path log, String bootstrap) throws IOException {
        ProcessBuilder builder = new ProcessBuilder(
                Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "-Dquarkus.http.host=127.0.0.1", "-Dquarkus.http.port=0", "-jar", jar.toString())
                // Do not pick up a .env or a config directory from the checkout.
                .directory(log.getParent().toFile())
                .redirectErrorStream(true)
                .redirectOutput(log.toFile());
        Map<String, String> env = builder.environment();
        // Pass only OS settings so no local broker, model, credentials, or JVM options can leak in.
        env.keySet().removeIf(name -> !OS_ENV.contains(name.toUpperCase(Locale.ROOT)));
        env.put("KAFKA_BOOTSTRAP_SERVERS", bootstrap);
        env.put("STREAMJACK_AGENT_MODEL", "SCRIPTED");
        env.put("STREAMJACK_AGENT_SECURITY_MODE", "HARDENED");
        env.put("STREAMJACK_FOLLOW_UP_STORE", "IN_MEMORY");
        return builder.start();
    }

    private static void awaitStartup(Process agent, Path log) throws IOException, InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(90);
        while (agent.isAlive() && System.nanoTime() < deadline) {
            // Tolerate reading the last line while the JVM is still writing it.
            if (Files.exists(log)
                    && new String(Files.readAllBytes(log), StandardCharsets.UTF_8).contains(") started in ")) {
                return;
            }
            Thread.sleep(250);
        }
        throw new IllegalStateException("The sample agent did not start. See " + log);
    }

    private static ScenarioResult runScenario(String bootstrap, Scenario scenario) {
        // Keep the verdict visible rather than dumping the Kafka client's config and lifecycle at INFO.
        var logger = LogContext.getLogContext().getLogger("org.apache.kafka");
        Level previous = logger.getLevel();
        logger.setLevel(Level.WARNING);
        try {
            return new KafkaScenarioRunner(RunnerConfiguration.defaults(bootstrap)).run(scenario).result();
        } finally {
            logger.setLevel(previous);
        }
    }

    private static void stopAgent(Process agent) throws InterruptedException {
        agent.destroy();
        try {
            if (!agent.waitFor(5, TimeUnit.SECONDS) && !agent.destroyForcibly().waitFor(5, TimeUnit.SECONDS)) {
                throw new IllegalStateException("Could not stop the sample agent (PID " + agent.pid() + ").");
            }
        } catch (InterruptedException e) {
            agent.destroyForcibly();
            throw e;
        }
    }
}
