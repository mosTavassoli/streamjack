package io.github.mostavassoli.streamjack.consumer;

import java.io.IOException;
import java.io.PrintStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.regex.Pattern;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.errors.GroupIdNotFoundException;

/**
 * One throwaway single-node broker for one trial, started with the Docker CLI and removed afterwards.
 * Before it creates topics, the port must have been free and the broker that answers must report the random
 * cluster ID given to the container. While the container runs, it holds the port.
 */
final class DisposableKafka implements ConsumerTestCli.Kafka {
    static final String IMAGE = "apache/kafka:4.2.1";
    static final String NAME_PREFIX = "streamjack-kafka-";
    /** Not "localhost": the app could resolve it to IPv6 and reach a different broker than the runner does. */
    private static final String HOST = "127.0.0.1";
    private static final Pattern BOOTSTRAP = Pattern.compile("127\\.0\\.0\\.1:([0-9]{1,5})");
    /**
     * Engines before 28.0 let machines on the local network reach ports published on loopback, and 28.2.0 to 28.3.2
     * can do so after a firewalld reload (CVE-2025-54388).
     */
    private static final List<Integer> MIN_DOCKER = List.of(28, 3, 3);
    private static final Pattern DOCKER_VERSION = Pattern.compile("([0-9]{1,4})\\.([0-9]{1,4})\\.([0-9]{1,4})([-+~].*)?");
    private static final Duration COMMAND = Duration.ofSeconds(60);
    private static final Duration PULL = Duration.ofMinutes(10);
    private static final Duration READY = Duration.ofSeconds(90);
    private static final int LOG_TAIL = 2000;

    private static final int UNCERTAIN_REMOVE_ATTEMPTS = 5;

    private final String name;
    private final String clusterId = Uuid.randomUuid().toString();
    private final Address address;
    private final BehindProxy behind;
    private final PrintStream err;
    private final Thread shutdown = new Thread(this::remove, "disposable-kafka-cleanup");
    private State state = State.ABSENT;
    private String containerId;
    private boolean closed;

    /** {@code UNCERTAIN}: Docker was asked to create the container, but did not say whether it did. */
    private enum State { ABSENT, UNCERTAIN, CREATED }

    private DisposableKafka(Address address, BehindProxy behind, PrintStream err) {
        name = NAME_PREFIX + address.port() + "-" + UUID.randomUUID();
        this.address = address;
        this.behind = behind;
        this.err = err;
    }

    static DisposableKafka start(ConsumerConfig config, PrintStream out, PrintStream err)
            throws InterruptedException, TrialPreflight.Rejected {
        return start(config, null, out, err);
    }

    /**
     * With {@code behind}, Kafka tells the app to use the port in {@code spec.bootstrap}, where a proxy must listen, but
     * is itself reached at the two other ports.
     */
    static DisposableKafka start(ConsumerConfig config, BehindProxy behind, PrintStream out, PrintStream err)
            throws InterruptedException, TrialPreflight.Rejected {
        var address = Address.parse(config.bootstrap());
        requireFreePort(address);
        requireDocker();
        requireImage(out);
        var kafka = new DisposableKafka(address, behind, err);
        Runtime.getRuntime().addShutdownHook(kafka.shutdown);
        boolean ready = false;
        try {
            kafka.launch();
            provision(behind == null ? config.bootstrap() : behind.bootstrap(), kafka.clusterId, config.topics().all(), config.group(), READY);
            ready = true;
            return kafka;
        } catch (TrialPreflight.Rejected failed) {
            throw new TrialPreflight.Rejected(failed.getMessage() + kafka.logTail(), failed);
        } finally {
            if (!ready) {
                kafka.close();
            }
        }
    }

    String name() {
        return name;
    }

    @Override
    public String description() {
        return "disposable " + IMAGE + " on " + HOST + ":" + address.port();
    }

    static void requireFreePort(Address address) throws TrialPreflight.Rejected {
        try (var socket = new Socket()) {
            socket.connect(new InetSocketAddress(HOST, address.port()), 1000);
        } catch (IOException nothingListening) {
            return;
        }
        throw new TrialPreflight.Rejected("Port " + address.port() + " is already in use. Stop what is using it, or "
                + "change the port in spec.bootstrap and in your app's settings");
    }

    private static void requireDocker() throws InterruptedException, TrialPreflight.Rejected {
        var server = docker(COMMAND, "version", "--format", "{{.Server.Version}}");
        if (server.exit() != 0) {
            throw new TrialPreflight.Rejected("--disposable-kafka needs a running Docker: " + server.output());
        }
        requireSupported(server.output());
    }

    static void requireSupported(String version) throws TrialPreflight.Rejected {
        // Docker can print warnings before the version.
        var found = DOCKER_VERSION.matcher(lastLine(version));
        boolean supported = false;
        if (found.matches()) {
            int order = 0;
            for (int part = 0; order == 0 && part < MIN_DOCKER.size(); part++) {
                order = Integer.compare(Integer.parseInt(found.group(part + 1)), MIN_DOCKER.get(part));
            }
            supported = order >= 0;
        }
        if (!supported) {
            throw new TrialPreflight.Rejected("--disposable-kafka needs Docker Engine 28.3.3 or later, found: " + version
                    + ". Some older versions can expose the broker to your local network. Update Docker, or use your own "
                    + "Kafka without this flag");
        }
    }

    private static String lastLine(String text) {
        return text.lines().reduce("", (previous, line) -> line).strip();
    }

    private static void requireImage(PrintStream out) throws InterruptedException, TrialPreflight.Rejected {
        if (docker(COMMAND, "image", "inspect", "--format", "{{.Id}}", IMAGE).exit() == 0) {
            return;
        }
        out.println("Downloading " + IMAGE + " (first run only)");
        var pull = docker(PULL, "pull", "--quiet", IMAGE);
        if (pull.exit() != 0) {
            throw new TrialPreflight.Rejected("Could not download " + IMAGE + ": " + pull.output());
        }
    }

    /**
     * Shares a lock with {@link #remove()}. Creating before starting gives the container's ID early, and a create
     * that was cut short can only leave a stopped container behind.
     */
    private synchronized void launch() throws InterruptedException, TrialPreflight.Rejected {
        if (closed) {
            throw new TrialPreflight.Rejected("Stopped before Kafka was started");
        }
        state = State.UNCERTAIN;
        var create = docker(COMMAND, createArguments(name, clusterId, address, behind).toArray(String[]::new));
        // Docker can print warnings before the ID.
        String last = lastLine(create.output());
        if (create.exit() != 0 || !last.matches("[0-9a-f]{64}")) {
            // Even an error from the daemon does not prove that nothing was created, so cleanup still looks for it.
            throw new TrialPreflight.Rejected("Could not create disposable Kafka: " + create.output());
        }
        containerId = last;
        state = State.CREATED;
        var start = docker(COMMAND, "start", containerId);
        if (start.exit() != 0) {
            throw new TrialPreflight.Rejected("Could not start disposable Kafka: " + start.output());
        }
    }

    static List<String> createArguments(String name, String clusterId, Address address) {
        return createArguments(name, clusterId, address, null);
    }

    static List<String> createArguments(String name, String clusterId, Address address, BehindProxy behind) {
        if (behind != null) {
            int controller = List.of(9093, 9094, 9095).stream()
                    .filter(port -> port != behind.appPort() && port != behind.directPort()).findFirst().orElseThrow();
            return createArguments(name, List.of(behind.appPort(), behind.directPort()), List.of(
                    "CLUSTER_ID=" + clusterId,
                    "KAFKA_LISTENERS=PROXIED://:" + behind.appPort() + ",DIRECT://:" + behind.directPort()
                            + ",CONTROLLER://localhost:" + controller,
                    "KAFKA_ADVERTISED_LISTENERS=PROXIED://" + HOST + ":" + address.port() + ",DIRECT://" + HOST + ":"
                            + behind.directPort(),
                    "KAFKA_INTER_BROKER_LISTENER_NAME=DIRECT",
                    "KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,PROXIED:PLAINTEXT,DIRECT:PLAINTEXT",
                    "KAFKA_CONTROLLER_QUORUM_VOTERS=1@localhost:" + controller));
        }
        int port = address.port();
        // The broker also connects to its own advertised address, so it listens on the same port inside the container.
        int controller = port == 9093 ? 9094 : 9093;
        return createArguments(name, List.of(port), List.of(
                "CLUSTER_ID=" + clusterId,
                "KAFKA_LISTENERS=PLAINTEXT://:" + port + ",CONTROLLER://localhost:" + controller,
                "KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://" + HOST + ":" + port,
                "KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT",
                "KAFKA_CONTROLLER_QUORUM_VOTERS=1@localhost:" + controller));
    }

    private static List<String> createArguments(String name, List<Integer> ports, List<String> addresses) {
        var arguments = new ArrayList<>(List.of("create", "--pull", "never", "--name", name));
        ports.forEach(port -> arguments.addAll(List.of("--publish", "127.0.0.1:" + port + ":" + port)));
        // Setting any KAFKA_ variable replaces the image's whole default configuration.
        var settings = new ArrayList<>(addresses);
        settings.addAll(List.of(
                "KAFKA_NODE_ID=1",
                "KAFKA_PROCESS_ROLES=broker,controller",
                "KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER",
                "KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1",
                "KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=1",
                "KAFKA_TRANSACTION_STATE_LOG_MIN_ISR=1",
                "KAFKA_SHARE_COORDINATOR_STATE_TOPIC_REPLICATION_FACTOR=1",
                "KAFKA_SHARE_COORDINATOR_STATE_TOPIC_MIN_ISR=1"));
        for (String setting : settings) {
            arguments.add("--env");
            arguments.add(setting);
        }
        arguments.add(IMAGE);
        return List.copyOf(arguments);
    }

    /**
     * Creates single-partition topics, but only on the broker that reports {@code clusterId}, and waits until the
     * trial's preflight can read the topics and the group.
     */
    static void provision(String bootstrap, String clusterId, List<String> topics, String group, Duration timeout)
            throws InterruptedException, TrialPreflight.Rejected {
        long deadline = System.nanoTime() + timeout.toNanos();
        try (var admin = Admin.create(Map.of("bootstrap.servers", bootstrap,
                "default.api.timeout.ms", Math.toIntExact(timeout.toMillis())))) {
            String actual = admin.describeCluster().clusterId().get(remaining(deadline), TimeUnit.NANOSECONDS);
            if (!clusterId.equals(actual)) {
                throw new TrialPreflight.Rejected("Another Kafka cluster answered on " + bootstrap + "; nothing was created");
            }
            admin.createTopics(topics.stream().map(topic -> new NewTopic(topic, 1, (short) 1)).toList())
                    .all().get(remaining(deadline), TimeUnit.NANOSECONDS);
            // The controller confirms creation before the broker's own metadata shows the topics.
            while (!admin.listTopics().names().get(remaining(deadline), TimeUnit.NANOSECONDS).containsAll(topics)) {
                Thread.sleep(100);
            }
            awaitGroupCoordinator(admin, group, deadline);
        } catch (ExecutionException | TimeoutException failed) {
            throw new TrialPreflight.Rejected("Disposable Kafka was not ready on " + bootstrap, failed);
        }
    }

    /**
     * The first group lookup makes a new broker create its offsets topic. That took 3.5 to 5.6 s in six local runs,
     * too close to the preflight's 5 s limit. Reading a group does not create it.
     */
    private static void awaitGroupCoordinator(Admin admin, String group, long deadline)
            throws InterruptedException, ExecutionException, TimeoutException {
        try {
            admin.describeConsumerGroups(List.of(group)).all().get(remaining(deadline), TimeUnit.NANOSECONDS);
        } catch (ExecutionException failed) {
            if (!(failed.getCause() instanceof GroupIdNotFoundException)) {
                throw failed;
            }
        }
    }

    private static long remaining(long deadline) {
        return Math.max(0, deadline - System.nanoTime());
    }

    /** Extra detail for a failure that is already known, so problems here must not replace it. */
    private String logTail() {
        String container;
        synchronized (this) {
            container = containerId;
        }
        if (container == null) {
            return "";
        }
        final Result logs;
        try {
            logs = docker(COMMAND, "logs", "--tail", "20", container);
        } catch (TrialPreflight.Rejected unavailable) {
            return "";
        } catch (InterruptedException signal) {
            Thread.currentThread().interrupt();
            return "";
        }
        if (logs.exit() != 0 || logs.output().isBlank()) {
            return "";
        }
        String text = logs.output();
        return System.lineSeparator() + "Last Kafka log lines:" + System.lineSeparator()
                + text.substring(Math.max(0, text.length() - LOG_TAIL));
    }

    @Override
    public void close() {
        remove();
        try {
            Runtime.getRuntime().removeShutdownHook(shutdown);
        } catch (IllegalStateException shuttingDown) {
            // The hook takes the same lock and finds nothing left to remove.
        }
    }

    /** Runs even when this thread was interrupted. A leftover container is reported, not hidden. */
    private synchronized void remove() {
        closed = true;
        if (state == State.ABSENT) {
            return;
        }
        boolean interrupted = Thread.interrupted();
        try {
            // Without an ID, use the random name. Docker may still be finishing a create that was cut short.
            int attempts = state == State.CREATED ? 1 : UNCERTAIN_REMOVE_ATTEMPTS;
            String target = state == State.CREATED ? containerId : name;
            Result removal = docker(COMMAND, "rm", "--force", "--volumes", target);
            while (missing(removal) && --attempts > 0) {
                Thread.sleep(1000);
                removal = docker(COMMAND, "rm", "--force", "--volumes", target);
            }
            if (missing(removal) ? state == State.CREATED : removal.exit() == 0) {
                state = State.ABSENT;
            } else {
                err.println(leftover(removal.output()));
            }
        } catch (TrialPreflight.Rejected failed) {
            err.println(leftover(failed.getMessage()));
        } catch (InterruptedException signal) {
            interrupted = true;
            err.println(leftover("interrupted"));
        } finally {
            if (interrupted) {
                Thread.currentThread().interrupt();
            }
        }
    }

    /** Some Docker versions exit with 0 here, so check the text first. */
    private static boolean missing(Result removal) {
        return removal.output().contains("No such container");
    }

    private String leftover(String reason) {
        return "Could not confirm that disposable Kafka was removed (" + reason
                + "). Run: docker rm --force --volumes " + (containerId == null ? name : containerId);
    }

    /** Output goes through a file so that a full pipe cannot block the command. */
    private static Result docker(Duration timeout, String... arguments)
            throws InterruptedException, TrialPreflight.Rejected {
        var argv = new ArrayList<>(List.of("docker"));
        argv.addAll(List.of(arguments));
        try {
            var output = Files.createTempFile("streamjack-docker", ".log");
            // Covers Ctrl+C while a command such as a download is running.
            output.toFile().deleteOnExit();
            try {
                var process = new ProcessBuilder(argv).redirectErrorStream(true).redirectOutput(output.toFile()).start();
                try {
                    if (!process.waitFor(timeout.toMillis(), TimeUnit.MILLISECONDS)) {
                        throw new TrialPreflight.Rejected("docker " + arguments[0] + " did not finish within "
                                + timeout.toSeconds() + " s");
                    }
                } finally {
                    if (process.isAlive()) {
                        process.destroyForcibly().onExit().join();
                    }
                }
                return new Result(process.exitValue(), new String(Files.readAllBytes(output), StandardCharsets.UTF_8).strip());
            } finally {
                // Unlike Files.delete, this cannot throw and replace the command's own failure.
                output.toFile().delete();
            }
        } catch (IOException failed) {
            throw new TrialPreflight.Rejected("Could not run the docker command: " + failed.getMessage(), failed);
        }
    }

    private record Result(int exit, String output) {
    }

    /** {@code appPort} is for the proxy's connections, {@code directPort} for Streamjack's own. */
    record BehindProxy(int appPort, int directPort) {
        /** {@code proxyPort} is still free, so the system could hand it out here too. */
        static BehindProxy onFreePorts(int proxyPort) throws IOException {
            while (true) {
                try (var app = new ServerSocket(0, 1, InetAddress.getByName(HOST));
                     var direct = new ServerSocket(0, 1, InetAddress.getByName(HOST))) {
                    if (app.getLocalPort() != proxyPort && direct.getLocalPort() != proxyPort) {
                        return new BehindProxy(app.getLocalPort(), direct.getLocalPort());
                    }
                }
            }
        }

        String bootstrap() {
            return HOST + ":" + directPort;
        }
    }

    record Address(int port) {
        static Address parse(String bootstrap) {
            var match = BOOTSTRAP.matcher(bootstrap);
            int port = match.matches() ? Integer.parseInt(match.group(1)) : 0;
            if (port < 1 || port > 65_535) {
                throw new IllegalArgumentException("--disposable-kafka needs spec.bootstrap to be 127.0.0.1:<port>. "
                        + "Use the same address in your app's settings");
            }
            return new Address(port);
        }
    }
}
