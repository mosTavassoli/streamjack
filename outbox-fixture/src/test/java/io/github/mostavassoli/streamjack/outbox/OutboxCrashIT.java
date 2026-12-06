package io.github.mostavassoli.streamjack.outbox;

import static io.github.mostavassoli.streamjack.outbox.OutboxChild.WAIT_SECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.DataInputStream;
import java.io.IOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.UUID;
import java.util.concurrent.TimeoutException;
import java.util.stream.Collectors;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.github.dockerjava.api.model.ExposedPort;
import com.github.dockerjava.api.model.Ports;
import io.github.mostavassoli.streamjack.outbox.OutboxChild.Mode;
import io.github.mostavassoli.streamjack.outbox.OutboxChild.Point;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.CloseOptions;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.utils.AppInfoParser;
import org.junit.jupiter.api.Test;
import org.postgresql.util.DriverInfo;
import org.testcontainers.DockerClientFactory;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;

class OutboxCrashIT {

    private static final String KAFKA_IMAGE = "apache/kafka:4.2.1";
    private static final String POSTGRES_IMAGE = "postgres:17.11-alpine";
    private static final Duration WAIT = Duration.ofSeconds(WAIT_SECONDS);
    private static final int KILL_SECONDS = 30;
    private static final int TRIALS_PER_CASE = 10;

    enum Verdict { PASS, FAIL, INCONCLUSIVE }

    enum StudyCase {
        A(Mode.DB_FIRST, Point.AFTER_COMMIT, tuple(true, "absent", 0), null, false),
        B(Mode.KAFKA_FIRST, Point.AFTER_ACK, tuple(false, "absent", 1), null, true),
        C(Mode.OUTBOX, Point.AFTER_COMMIT, tuple(true, "unsent", 0), tuple(true, "sent", 1), false),
        D(Mode.RELAY, Point.AFTER_ACK, tuple(true, "unsent", 1), tuple(true, "sent", 2), true),
        E(Mode.OUTBOX, Point.AFTER_INSERTS, tuple(false, "absent", 0), tuple(false, "absent", 0), false);

        final Mode mode;
        final Point point;
        final Tuple beforeRecovery;
        final Tuple afterRecovery;
        final boolean acknowledged;

        StudyCase(Mode mode, Point point, Tuple beforeRecovery, Tuple afterRecovery, boolean acknowledged) {
            this.mode = mode;
            this.point = point;
            this.beforeRecovery = beforeRecovery;
            this.afterRecovery = afterRecovery;
            this.acknowledged = acknowledged;
        }

        Map<String, Tuple> expected(List<String> ids, boolean recovered) {
            Map<String, Tuple> result = new LinkedHashMap<>();
            result.put(ids.getFirst(), recovered ? afterRecovery : beforeRecovery);
            if (this == D) {
                result.put(ids.getLast(), recovered ? tuple(true, "sent", 1) : tuple(true, "unsent", 0));
            }
            return result;
        }
    }

    record Tuple(boolean rowPresent, String outboxState, int kafkaCount) {
        @Override
        public String toString() {
            return "(%s, %s, %d)".formatted(rowPresent ? "yes" : "no", outboxState, kafkaCount);
        }
    }

    record Ack(String id, String topic, int partition, long offset) {
    }

    record Checkpoint(Point point, String id, long pid, Ack ack) {
    }

    record KafkaRecord(long offset, String key, String payloadId) {
    }

    record Snapshot(Map<String, Tuple> events, Set<String> businessIds, Map<String, String> outboxStates,
            long earliestOffset, long endOffset, List<KafkaRecord> records) {
    }

    record Image(String tag, String imageId, List<String> repositoryDigests) {
    }

    private final Path output = Path.of(System.getProperty("outbox.report.dir", "target/outbox-fixture"));

    @Test
    void dualWritesAndOutboxAcrossForcedCrashes() throws Exception {
        Files.createDirectories(output.resolve("logs"));
        List<Map<String, Object>> results = new ArrayList<>();
        Map<String, Object> settings = new LinkedHashMap<>();
        settings.put("startedUtc", Instant.now().toString());
        settings.put("testRevision", revision());
        settings.put("host", System.getProperty("os.name") + " " + System.getProperty("os.version")
                + " " + System.getProperty("os.arch"));
        settings.put("java", System.getProperty("java.runtime.version") + " (" + System.getProperty("java.vendor") + ")");
        settings.put("maven", System.getProperty("outbox.maven.version", "unknown"));
        settings.put("kafkaClient", AppInfoParser.getVersion());
        settings.put("postgresqlJdbc", DriverInfo.DRIVER_VERSION);
        settings.put("testcontainers", DockerClientFactory.TESTCONTAINERS_VERSION);
        settings.put("acks", OutboxChild.ACKS);
        settings.put("enable.idempotence", OutboxChild.IDEMPOTENCE);
        settings.put("partitions", 1);
        settings.put("replicationFactor", 1);
        settings.put("cleanup.policy", "delete");
        settings.put("retention.ms", -1);
        settings.put("checkpointEvidenceRecoveryTimeoutSeconds", WAIT_SECONDS);
        settings.put("killTimeoutSeconds", KILL_SECONDS);
        settings.put("trialsPerCase", TRIALS_PER_CASE);

        try (var kafka = new KafkaContainer(KAFKA_IMAGE)
                .withCreateContainerCmdModifier(command -> command.getHostConfig().withPortBindings(loopback(9092)));
                var postgres = new PostgreSQLContainer(POSTGRES_IMAGE)
                        .withCreateContainerCmdModifier(command ->
                                command.getHostConfig().withPortBindings(loopback(5432)))) {
            kafka.start();
            postgres.start();
            var docker = DockerClientFactory.instance().client();
            var dockerVersion = docker.versionCmd().exec();
            settings.put("dockerServer", dockerVersion.getVersion());
            settings.put("dockerServerOs", dockerVersion.getOperatingSystem());
            settings.put("kafkaImage", image(KAFKA_IMAGE, kafka.getContainerId()));
            settings.put("postgresImage", image(POSTGRES_IMAGE, postgres.getContainerId()));
            try (var admin = Admin.create(Map.of("bootstrap.servers", kafka.getBootstrapServers()))) {
                String prefix = "outbox_" + UUID.randomUUID().toString().replace("-", "");
                for (StudyCase studyCase : StudyCase.values()) {
                    for (int repetition = 1; repetition <= TRIALS_PER_CASE; repetition++) {
                        results.add(trial(postgres, kafka, admin, prefix, studyCase, repetition));
                    }
                    System.out.printf("Outbox case %s: %s%n", studyCase, summary(results, studyCase));
                }
            }
        } finally {
            writeReport(settings, results);
        }
        assertTrue(results.size() == StudyCase.values().length * TRIALS_PER_CASE
                        && results.stream().allMatch(row -> row.get("verdict") == Verdict.PASS),
                () -> "Study did not match all registered expectations; see " + output.resolve("report.md"));
    }

    private Map<String, Object> trial(PostgreSQLContainer postgres, KafkaContainer kafka, Admin admin, String prefix,
            StudyCase studyCase, int repetition) {
        String trial = String.format(Locale.ROOT, "%s-%02d", studyCase, repetition);
        String namespace = prefix + "_" + trial.toLowerCase(Locale.ROOT).replace('-', '_');
        List<String> ids = studyCase == StudyCase.D ? List.of(trial + "-01", trial + "-02") : List.of(trial + "-01");
        String target = ids.getFirst();
        Map<String, Tuple> expected = studyCase.expected(ids, false);
        Map<String, Object> result = new LinkedHashMap<>();
        List<String> mismatches = new ArrayList<>();
        result.put("case", studyCase);
        result.put("repetition", repetition);
        result.put("schema", namespace);
        result.put("topic", namespace);
        result.put("partition", 0);
        result.put("expectedAtPauseAndAfterKill", expected);
        result.put("mismatches", mismatches);
        if (studyCase.afterRecovery != null) {
            result.put("expectedAfterRecovery", studyCase.expected(ids, true));
        }
        Map<String, String> env = Map.of("OUTBOX_KAFKA", kafka.getBootstrapServers(), "OUTBOX_TOPIC", namespace,
                "OUTBOX_DB", postgres.getJdbcUrl(), "OUTBOX_USER", postgres.getUsername(),
                "OUTBOX_PASSWORD", postgres.getPassword(), "OUTBOX_SCHEMA", namespace);
        String step = "provision isolated topic and schema";
        try {
            admin.createTopics(List.of(new NewTopic(namespace, 1, (short) 1)
                    .configs(Map.of("cleanup.policy", "delete", "retention.ms", "-1")))).all().get(WAIT_SECONDS, SECONDS);
            provision(postgres, namespace);
            if (studyCase == StudyCase.D) {
                step = "commit both requests before starting the relay";
                List<Map<String, Object>> setup = new ArrayList<>();
                result.put("setupWorkers", setup);
                for (String id : ids) {
                    try (var worker = launch(id + "-setup", env, Mode.OUTBOX, id, null, null)) {
                        setup.add(worker.awaitExit(WAIT_SECONDS));
                        worker.requireSuccess();
                    }
                }
            }
            step = "witness intended checkpoint";
            try (var barrier = new Barrier();
                    var child = launch(trial + "-crash", env, studyCase.mode, target, studyCase.point, barrier)) {
                result.put("crashPid", child.process.pid());
                var checkpoint = barrier.await();
                result.put("checkpoint", checkpoint);
                if (checkpoint.point() != studyCase.point || !checkpoint.id().equals(target)
                        || checkpoint.pid() != child.process.pid() || !child.process.isAlive()) {
                    throw new IllegalStateException("Did not witness the intended child blocked at its checkpoint");
                }
                step = "read at-pause evidence";
                var paused = snapshot(postgres, kafka, namespace, ids);
                result.put("atPause", paused);
                compare("atPause", paused, expected, mismatches);
                checkCheckpointAck(studyCase, checkpoint, namespace, paused, mismatches);
                step = "kill child and confirm its exit";
                result.put("killed", child.kill());
                step = "read post-kill evidence";
                var killed = snapshot(postgres, kafka, namespace, ids);
                result.put("afterKill", killed);
                compare("afterKill", killed, expected, mismatches);
                checkCheckpointAck(studyCase, checkpoint, namespace, killed, mismatches);
                if (studyCase.afterRecovery != null) {
                    step = "complete relay recovery";
                    try (var relay = launch(trial + "-recovery", env, Mode.RELAY, target, null, null)) {
                        result.put("recoveryPid", relay.process.pid());
                        result.put("recoveryExit", relay.awaitExit(WAIT_SECONDS));
                        relay.requireSuccess();
                        var acks = relay.readDrainReport();
                        result.put("recoveryAcks", acks);
                        step = "read post-recovery evidence";
                        var recovered = snapshot(postgres, kafka, namespace, ids);
                        result.put("afterRecovery", recovered);
                        compare("afterRecovery", recovered, studyCase.expected(ids, true), mismatches);
                        var earlier = recovered.records().stream().filter(r -> r.offset() < killed.endOffset()).toList();
                        if (!earlier.equals(killed.records())) {
                            mismatches.add("Kafka records observed before recovery changed");
                        }
                        var published = recovered.records().stream().filter(r -> r.offset() >= killed.endOffset())
                                .map(r -> new Ack(r.key(), namespace, 0, r.offset())).toList();
                        if (!acks.equals(published)) {
                            mismatches.add("Recovery acknowledgements do not match new Kafka records");
                        }
                    }
                }
            }
            result.put("verdict", mismatches.isEmpty() ? Verdict.PASS : Verdict.FAIL);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            result.put("verdict", Verdict.INCONCLUSIVE);
            result.put("inconclusiveReason", step + ": interrupted");
        } catch (Exception failure) {
            result.put("verdict", Verdict.INCONCLUSIVE);
            result.put("inconclusiveReason", step + ": " + failure);
        }
        return result;
    }

    private static void provision(PostgreSQLContainer postgres, String namespace) throws Exception {
        try (var connection = OutboxChild.connect(postgres.getJdbcUrl(), postgres.getUsername(),
                postgres.getPassword(), namespace); var sql = connection.createStatement()) {
            // Namespace is generated locally from a UUID and the case/repetition, never external input.
            sql.execute("CREATE SCHEMA " + namespace);
            sql.execute("CREATE TABLE business (event_id text PRIMARY KEY)");
            sql.execute("CREATE TABLE outbox (event_id text PRIMARY KEY, sent boolean NOT NULL DEFAULT false)");
        }
    }

    private static Snapshot snapshot(PostgreSQLContainer postgres, KafkaContainer kafka, String namespace,
            List<String> ids) throws Exception {
        long deadline = System.nanoTime() + WAIT.toNanos();
        Set<String> business = new TreeSet<>();
        Map<String, String> outbox = new TreeMap<>();
        try (var connection = OutboxChild.connect(postgres.getJdbcUrl(), postgres.getUsername(),
                postgres.getPassword(), namespace); var sql = connection.createStatement()) {
            try (var rows = sql.executeQuery("SELECT event_id FROM business")) {
                while (rows.next()) {
                    business.add(rows.getString(1));
                }
            }
            try (var rows = sql.executeQuery("SELECT event_id, sent FROM outbox")) {
                while (rows.next()) {
                    outbox.put(rows.getString(1), rows.getBoolean(2) ? "sent" : "unsent");
                }
            }
        }
        var partition = new TopicPartition(namespace, 0);
        var partitions = List.of(partition);
        List<KafkaRecord> records = new ArrayList<>();
        long start;
        long end;
        var consumer = new KafkaConsumer<>(Map.of("bootstrap.servers", kafka.getBootstrapServers(),
                "enable.auto.commit", false, "auto.offset.reset", "earliest",
                "allow.auto.create.topics", false), new StringDeserializer(), new StringDeserializer());
        try {
            consumer.assign(partitions);
            consumer.seekToBeginning(partitions);
            start = consumer.position(partition, remaining(deadline));
            end = consumer.endOffsets(partitions, remaining(deadline)).get(partition);
            while (consumer.position(partition, remaining(deadline)) < end) {
                for (var record : consumer.poll(remaining(deadline))) {
                    if (record.offset() < end) {
                        records.add(new KafkaRecord(record.offset(), record.key(), record.value()));
                    }
                }
            }
        } finally {
            consumer.close(CloseOptions.timeout(Duration.ZERO));
        }
        Map<String, Tuple> events = new LinkedHashMap<>();
        for (String id : ids) {
            int count = Math.toIntExact(records.stream()
                    .filter(r -> id.equals(r.key()) && id.equals(r.payloadId()))
                    .map(KafkaRecord::offset).distinct().count());
            events.put(id, tuple(business.contains(id), outbox.getOrDefault(id, "absent"), count));
        }
        return new Snapshot(events, business, outbox, start, end, records);
    }

    private static Duration remaining(long deadline) throws TimeoutException {
        long nanos = deadline - System.nanoTime();
        if (nanos <= 0) {
            throw new TimeoutException("Evidence read exceeded " + WAIT_SECONDS + " seconds");
        }
        return Duration.ofNanos(nanos);
    }

    private static void compare(String phase, Snapshot snapshot, Map<String, Tuple> expected, List<String> mismatches) {
        if (!snapshot.events().equals(expected)) {
            mismatches.add(phase + ": expected " + expected + ", observed " + snapshot.events());
        }
        if (!expected.keySet().containsAll(snapshot.businessIds())
                || !expected.keySet().containsAll(snapshot.outboxStates().keySet())) {
            mismatches.add(phase + ": unexpected PostgreSQL ids");
        }
        if (snapshot.records().stream().anyMatch(r -> !expected.containsKey(r.key())
                || !r.key().equals(r.payloadId()))) {
            mismatches.add(phase + ": unexpected Kafka id or key/payload mismatch");
        }
    }

    private static void checkCheckpointAck(StudyCase studyCase, Checkpoint checkpoint, String topic, Snapshot snapshot,
            List<String> mismatches) {
        Ack ack = checkpoint.ack();
        if (!studyCase.acknowledged ? ack != null : ack == null || !topic.equals(ack.topic()) || ack.partition() != 0
                || !snapshot.records().contains(new KafkaRecord(ack.offset(), ack.id(), ack.id()))) {
            mismatches.add("Checkpoint acknowledgement does not match Kafka evidence at end " + snapshot.endOffset());
        }
    }

    private Child launch(String name, Map<String, String> env, Mode mode, String id, Point point, Barrier barrier)
            throws IOException {
        Path stdout = output.resolve("logs").resolve(name + ".out");
        Path stderr = output.resolve("logs").resolve(name + ".err");
        String java = ProcessHandle.current().info().command().orElseThrow();
        String classpath = System.getProperty("surefire.test.class.path", System.getProperty("java.class.path"));
        var builder = new ProcessBuilder(java, "-cp", classpath, OutboxChild.class.getName(), mode.name(), id)
                .redirectOutput(stdout.toFile()).redirectError(stderr.toFile());
        builder.environment().putAll(env);
        builder.environment().remove("OUTBOX_POINT");
        builder.environment().remove("OUTBOX_BARRIER");
        if (point != null) {
            builder.environment().put("OUTBOX_POINT", point.name());
            builder.environment().put("OUTBOX_BARRIER", Integer.toString(barrier.listener.getLocalPort()));
        }
        return new Child(builder.start(), stdout, stderr);
    }

    private static final class Barrier implements AutoCloseable {
        private final ServerSocket listener;
        private Socket connection;

        Barrier() throws IOException {
            listener = new ServerSocket(0, 1, InetAddress.getByName("127.0.0.1"));
            listener.setSoTimeout(WAIT_SECONDS * 1000);
        }

        Checkpoint await() throws IOException, TimeoutException {
            long deadline = System.nanoTime() + WAIT.toNanos();
            connection = listener.accept();
            connection.setSoTimeout((int) Math.max(1, remaining(deadline).toMillis()));
            var data = new DataInputStream(connection.getInputStream());
            Point point = Point.valueOf(data.readUTF());
            String id = data.readUTF();
            long pid = data.readLong();
            Ack ack = data.readBoolean() ? new Ack(id, data.readUTF(), data.readInt(), data.readLong()) : null;
            return new Checkpoint(point, id, pid, ack);
        }

        @Override
        public void close() throws IOException {
            try (listener) {
                if (connection != null) {
                    connection.close();
                }
            }
        }
    }

    private record Child(Process process, Path stdout, Path stderr) implements AutoCloseable {
        Map<String, Object> awaitExit(int seconds) throws InterruptedException, TimeoutException {
            if (!process.waitFor(seconds, SECONDS)) {
                throw new TimeoutException("Process " + process.pid() + " did not exit; see " + stderr.getFileName());
            }
            return Map.of("pid", process.pid(), "exitCode", process.exitValue(), "alive", process.isAlive());
        }

        Map<String, Object> kill() throws InterruptedException, TimeoutException {
            if (!process.isAlive()) {
                throw new IllegalStateException("Child exited before the forced kill");
            }
            process.destroyForcibly();
            return awaitExit(KILL_SECONDS);
        }

        void requireSuccess() {
            if (process.exitValue() != 0) {
                throw new IllegalStateException("Child exited " + process.exitValue() + "; see " + stderr.getFileName());
            }
        }

        List<Ack> readDrainReport() throws IOException {
            List<String> lines = Files.readAllLines(stdout);
            if (lines.isEmpty() || !lines.getLast().equals("DRAINED")) {
                throw new IllegalStateException("No relay drain report; see " + stdout.getFileName());
            }
            List<Ack> result = new ArrayList<>();
            for (String line : lines.subList(0, lines.size() - 1)) {
                String[] parts = line.split(" ");
                if (parts.length != 5 || !parts[0].equals("ACK")) {
                    throw new IllegalStateException("Invalid relay acknowledgement in " + stdout.getFileName());
                }
                result.add(new Ack(parts[1], parts[2], Integer.parseInt(parts[3]), Long.parseLong(parts[4])));
            }
            return result;
        }

        @Override
        public void close() throws IOException {
            if (process.isAlive()) {
                process.destroyForcibly();
                try {
                    awaitExit(KILL_SECONDS);
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    throw new IOException("Interrupted cleaning up child " + process.pid(), interrupted);
                } catch (TimeoutException timeout) {
                    throw new IOException("Could not clean up child " + process.pid(), timeout);
                }
            }
        }
    }

    private static Ports loopback(int port) {
        var bindings = new Ports();
        bindings.bind(ExposedPort.tcp(port), Ports.Binding.bindIp("127.0.0.1"));
        return bindings;
    }

    private static Image image(String tag, String containerId) {
        var docker = DockerClientFactory.instance().client();
        String id = docker.inspectContainerCmd(containerId).exec().getImageId();
        return new Image(tag, id, docker.inspectImageCmd(id).exec().getRepoDigests());
    }

    private static String revision() throws InterruptedException {
        try {
            var git = new ProcessBuilder("git", "rev-parse", "HEAD").redirectErrorStream(true).start();
            if (git.waitFor(10, SECONDS) && git.exitValue() == 0) {
                return new String(git.getInputStream().readAllBytes(), java.nio.charset.StandardCharsets.UTF_8).strip();
            }
            git.destroyForcibly();
        } catch (IOException ignored) {
            // Source archives need not contain Git metadata.
        }
        return "unknown";
    }

    private static Tuple tuple(boolean row, String outbox, int count) {
        return new Tuple(row, outbox, count);
    }

    private static String summary(List<Map<String, Object>> results, StudyCase studyCase) {
        return Arrays.stream(Verdict.values()).map(verdict -> verdict + " " + results.stream()
                .filter(row -> row.get("case") == studyCase && row.get("verdict") == verdict).count())
                .collect(Collectors.joining(", "));
    }

    private void writeReport(Map<String, Object> settings, List<Map<String, Object>> results) throws IOException {
        new ObjectMapper().enable(SerializationFeature.INDENT_OUTPUT).writeValue(output.resolve("report.json").toFile(),
                Map.of("settings", settings, "trials", results));
        List<String> report = new ArrayList<>(List.of("# Outbox crash trials", "", "## Settings", ""));
        settings.forEach((key, value) -> report.add("- " + key + ": `" + value + "`"));
        report.addAll(List.of("", "## Verdicts", ""));
        for (StudyCase studyCase : StudyCase.values()) {
            report.add("- " + studyCase + ": " + summary(results, studyCase));
        }
        report.addAll(List.of("", "Tuples: (business row, outbox state, number of Kafka records).",
                "Offsets, acknowledgements and process evidence: [report.json](report.json).", "",
                "| Case | Trial | At pause | After kill | After relay | Verdict |",
                "|---|---|---|---|---|---|"));
        for (var trial : results) {
            report.add("| %s | %s | %s | %s | %s | %s |".formatted(trial.get("case"), trial.get("repetition"),
                    events(trial.get("atPause")), events(trial.get("afterKill")), events(trial.get("afterRecovery")),
                    trial.get("verdict")));
        }
        var issues = results.stream().filter(trial -> trial.get("verdict") != Verdict.PASS).toList();
        if (!issues.isEmpty()) {
            report.addAll(List.of("", "## Non-passing trials", ""));
            for (var trial : issues) {
                report.add("- %s #%s: %s %s".formatted(trial.get("case"), trial.get("repetition"),
                        trial.getOrDefault("inconclusiveReason", ""), trial.get("mismatches")));
            }
        }
        Files.write(output.resolve("report.md"), report);
    }

    private static Object events(Object snapshot) {
        return snapshot instanceof Snapshot s ? s.events() : "—";
    }
}
