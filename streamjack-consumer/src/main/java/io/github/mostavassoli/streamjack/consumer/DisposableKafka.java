package io.github.mostavassoli.streamjack.consumer;

import java.io.IOException;
import java.io.PrintStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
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
 * It never creates topics on a broker it did not start: the port must be free, and the broker that answers
 * must report the random cluster ID given to the container.
 */
final class DisposableKafka implements ConsumerTestCli.Kafka {
    static final String IMAGE = "apache/kafka:4.2.1";
    private static final Pattern LOOPBACK = Pattern.compile("(localhost|127\\.0\\.0\\.1):([0-9]{1,5})");
    private static final Duration COMMAND = Duration.ofSeconds(60);
    private static final Duration PULL = Duration.ofMinutes(10);
    private static final Duration READY = Duration.ofSeconds(90);
    private static final int LOG_TAIL = 2000;

    private final String name = "streamjack-kafka-" + UUID.randomUUID();
    private final String clusterId = Uuid.randomUuid().toString();
    private final Address address;
    private final PrintStream err;
    private final Thread shutdown = new Thread(this::remove, "disposable-kafka-cleanup");
    private boolean launched;
    private boolean closed;

    private DisposableKafka(Address address, PrintStream err) {
        this.address = address;
        this.err = err;
    }

    static DisposableKafka start(ConsumerConfig config, PrintStream out, PrintStream err)
            throws InterruptedException, TrialPreflight.Rejected {
        var address = Address.parse(config.bootstrap());
        requireFreePort(address);
        requireImage(out);
        var kafka = new DisposableKafka(address, err);
        Runtime.getRuntime().addShutdownHook(kafka.shutdown);
        boolean ready = false;
        try {
            kafka.launch();
            provision(config.bootstrap(), kafka.clusterId, config.topics().all(), config.group(), READY);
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
        return "disposable " + IMAGE + " on " + address.host() + ":" + address.port();
    }

    /** A listener on any address behind the name may be the broker the app would reach, so all must be free. */
    static void requireFreePort(Address address) throws TrialPreflight.Rejected {
        final InetAddress[] candidates;
        try {
            candidates = InetAddress.getAllByName(address.host());
        } catch (IOException unresolved) {
            throw new TrialPreflight.Rejected("Could not resolve " + address.host(), unresolved);
        }
        for (var candidate : candidates) {
            try (var socket = new Socket()) {
                socket.connect(new InetSocketAddress(candidate, address.port()), 1000);
            } catch (IOException nothingListening) {
                continue;
            }
            throw new TrialPreflight.Rejected("Port " + address.port() + " is already in use. Stop what is using it, or "
                    + "change the port in spec.bootstrap and in your app's settings");
        }
    }

    private static void requireImage(PrintStream out) throws InterruptedException, TrialPreflight.Rejected {
        if (docker(COMMAND, "image", "inspect", "--format", "{{.Id}}", IMAGE).exit() == 0) {
            return;
        }
        var server = docker(COMMAND, "version", "--format", "{{.Server.Version}}");
        if (server.exit() != 0) {
            throw new TrialPreflight.Rejected("--disposable-kafka needs a running Docker: " + server.output());
        }
        out.println("Downloading " + IMAGE + " (first run only)");
        var pull = docker(PULL, "pull", "--quiet", IMAGE);
        if (pull.exit() != 0) {
            throw new TrialPreflight.Rejected("Could not download " + IMAGE + ": " + pull.output());
        }
    }

    /** Shares a lock with {@link #remove()} so that Ctrl+C cannot miss a container that is still being created. */
    private synchronized void launch() throws InterruptedException, TrialPreflight.Rejected {
        if (closed) {
            throw new TrialPreflight.Rejected("Stopped before Kafka was started");
        }
        launched = true;
        var run = docker(COMMAND, runArguments(name, clusterId, address).toArray(String[]::new));
        if (run.exit() != 0) {
            throw new TrialPreflight.Rejected("Could not start disposable Kafka: " + run.output());
        }
    }

    static List<String> runArguments(String name, String clusterId, Address address) {
        int port = address.port();
        // The broker also connects to its own advertised address, so it listens on the same port inside the container.
        int controller = port == 9093 ? 9094 : 9093;
        var arguments = new ArrayList<>(List.of("run", "--detach", "--pull", "never", "--name", name,
                "--publish", "127.0.0.1:" + port + ":" + port));
        // Setting any KAFKA_ variable replaces the image's whole default configuration.
        for (String setting : List.of(
                "CLUSTER_ID=" + clusterId,
                "KAFKA_NODE_ID=1",
                "KAFKA_PROCESS_ROLES=broker,controller",
                "KAFKA_LISTENERS=PLAINTEXT://:" + port + ",CONTROLLER://:" + controller,
                "KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://" + address.host() + ":" + port,
                "KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER",
                "KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT",
                "KAFKA_CONTROLLER_QUORUM_VOTERS=1@localhost:" + controller,
                "KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1",
                "KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=1",
                "KAFKA_TRANSACTION_STATE_LOG_MIN_ISR=1",
                "KAFKA_SHARE_COORDINATOR_STATE_TOPIC_REPLICATION_FACTOR=1",
                "KAFKA_SHARE_COORDINATOR_STATE_TOPIC_MIN_ISR=1")) {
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

    private String logTail() throws InterruptedException {
        final Result logs;
        try {
            logs = docker(COMMAND, "logs", "--tail", "20", name);
        } catch (TrialPreflight.Rejected unavailable) {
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
        if (!launched) {
            return;
        }
        boolean interrupted = Thread.interrupted();
        try {
            var removal = docker(COMMAND, "rm", "--force", "--volumes", name);
            if (removal.exit() == 0 || removal.output().contains("No such container")) {
                launched = false;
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

    private String leftover(String reason) {
        return "Could not remove disposable Kafka (" + reason + "). Run: docker rm --force --volumes " + name;
    }

    /** Output goes through a file so that a full pipe cannot block the command. */
    private static Result docker(Duration timeout, String... arguments)
            throws InterruptedException, TrialPreflight.Rejected {
        var argv = new ArrayList<>(List.of("docker"));
        argv.addAll(List.of(arguments));
        try {
            var output = Files.createTempFile("streamjack-docker", ".log");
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
                Files.deleteIfExists(output);
            }
        } catch (IOException failed) {
            throw new TrialPreflight.Rejected("Could not run the docker command: " + failed.getMessage(), failed);
        }
    }

    private record Result(int exit, String output) {
    }

    record Address(String host, int port) {
        static Address parse(String bootstrap) {
            var match = LOOPBACK.matcher(bootstrap);
            int port = match.matches() ? Integer.parseInt(match.group(2)) : 0;
            if (port < 1 || port > 65_535) {
                throw new IllegalArgumentException(
                        "--disposable-kafka needs spec.bootstrap to be localhost:<port> or 127.0.0.1:<port>");
            }
            return new Address(match.group(1), port);
        }
    }
}
