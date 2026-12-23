package io.github.mostavassoli.streamjack.commitpoint;

import io.github.mostavassoli.streamjack.commitpoint.CommitProxy.Commit;
import io.github.mostavassoli.streamjack.commitpoint.CommitProxy.When;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicCollection;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.errors.GroupIdNotFoundException;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.testcontainers.kafka.KafkaContainer;

/**
 * One disposable broker and the proxy in front of it. Each run uses new topics and a new group. The app reaches Kafka
 * only through the proxy; the harness itself uses the broker's direct address.
 */
final class Harness implements AutoCloseable {
    static final String IMAGE = "apache/kafka:4.2.1";
    private static final int APP_PORT = 19092;
    private static final long IO_SECONDS = 30;

    private final CommitProxy proxy;
    private final KafkaContainer kafka;
    private final Admin admin;
    private final Path logs;

    Harness(Path logs) throws IOException {
        this.logs = Files.createDirectories(logs);
        proxy = new CommitProxy(this::topicName);
        kafka = new KafkaContainer(IMAGE).withListener("0.0.0.0:" + APP_PORT, proxy::address);
        kafka.addExposedPort(APP_PORT);
        kafka.start();
        proxy.target(kafka.getHost(), kafka.getMappedPort(APP_PORT));
        admin = Admin.create(Map.of("bootstrap.servers", kafka.getBootstrapServers()));
    }

    /** Names of one run. {@code id} is removed from commits, so that kill points compare across runs. */
    record Names(String id, String bootstrap, String input, String output, String dlq, String retry, String group) {
    }

    /** {@code quiet} must be longer than the app's slowest record, or a late duplicate could be missed. */
    record App(String name, Function<Names, List<String>> command, List<String> records, Duration quiet,
               Duration deadline) {
    }

    record Point(Commit commit, When when) {
    }

    enum Status { COUNTED, NOT_REACHED, WRONG_MOMENT, INCOMPLETE }

    record Seen(int outputs, int dlq, boolean committed) {
        boolean lost() {
            return committed && outputs + dlq == 0;
        }

        boolean duplicated() {
            return outputs + dlq > 1;
        }
    }

    record Run(String app, Point point, Status status, String detail, Long storedAfterKill, Map<String, Seen> records,
               List<Commit> commits, long millis) {
        List<String> lost() {
            return records.entrySet().stream().filter(entry -> entry.getValue().lost()).map(Map.Entry::getKey).toList();
        }

        List<String> duplicated() {
            return records.entrySet().stream().filter(entry -> entry.getValue().duplicated()).map(Map.Entry::getKey).toList();
        }
    }

    Run observe(App app) throws Exception {
        return run(app, null, proxy.address());
    }

    /** Without the proxy, to show that the proxy does not change the outcome. It cannot list commits. */
    Run observeDirectly(App app) throws Exception {
        return run(app, null, kafka.getBootstrapServers());
    }

    Run run(App app, Point point) throws Exception {
        return run(app, point, proxy.address());
    }

    private Run run(App app, Point point, String bootstrap) throws Exception {
        long started = System.nanoTime();
        String id = UUID.randomUUID().toString().substring(0, 8);
        var names = new Names(id, bootstrap, "in-" + id, "out-" + id, "dlq-" + id, "in-" + id + "_retry_1000",
                "app-" + id);
        admin.createTopics(List.of(names.input(), names.output(), names.dlq(), names.retry()).stream()
                .map(topic -> new NewTopic(topic, 1, (short) 1)).toList()).all().get(IO_SECONDS, TimeUnit.SECONDS);
        var log = logs.resolve(app.name() + "-" + id + ".log");
        var child = new Child(app.command().apply(names), log);
        try {
            var target = point == null ? null : new Commit(point.commit().group().replace("#", id),
                    point.commit().topic().replace("#", id), point.commit().partition(), point.commit().offset());
            proxy.arm(target, point == null ? null : point.when(), child::kill);
            child.start();
            String owner = awaitOwner(names, null);
            var offsets = publish(names, app.records());

            if (target == null) {
                boolean complete = settle(names, app, offsets);
                return finish(app, null, complete && child.alive() ? Status.COUNTED : Status.INCOMPLETE,
                        child.alive() ? "" : "app exited", null, names, offsets, started);
            }
            long deadline = System.nanoTime() + app.deadline().toNanos();
            while (!proxy.fired() && child.alive() && System.nanoTime() < deadline) {
                Thread.sleep(50);
            }
            if (!proxy.fired()) {
                return finish(app, point, Status.NOT_REACHED, child.alive() ? "commit not seen" : "app exited", null, names,
                        offsets, started);
            }
            child.kill();
            Long stored = committed(target.group(), target.topic(), target.partition());
            boolean moved = stored != null && stored >= target.offset();
            if (moved != (point.when() == When.AFTER) || (moved && stored != target.offset())) {
                return finish(app, point, Status.WRONG_MOMENT, "stored offset " + stored, stored, names, offsets, started);
            }
            child.start();
            awaitOwner(names, owner);
            boolean complete = settle(names, app, offsets);
            return finish(app, point, complete && child.alive() ? Status.COUNTED : Status.INCOMPLETE,
                    child.alive() ? "" : "app exited", stored, names, offsets, started);
        } finally {
            child.kill();
        }
    }

    private Run finish(App app, Point point, Status status, String detail, Long stored, Names names,
                       Map<String, Long> offsets, long started) throws Exception {
        var problems = proxy.problems();
        if (!problems.isEmpty()) {
            status = Status.INCOMPLETE;
            detail = "proxy: " + problems;
        }
        Long committed = committed(names.group(), names.input(), 0);
        var outputs = count(names.output());
        var dlq = count(names.dlq());
        var records = new LinkedHashMap<String, Seen>();
        offsets.forEach((key, offset) -> records.put(key, new Seen(outputs.getOrDefault(key, 0),
                dlq.getOrDefault(key, 0), committed != null && committed > offset)));
        var commits = proxy.advancing().stream().map(commit -> new Commit(commit.group().replace(names.id(), "#"),
                commit.topic().replace(names.id(), "#"), commit.partition(), commit.offset())).toList();
        return new Run(app.name(), point, status, detail, stored, records, commits,
                TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started));
    }

    /**
     * Watches until every input is covered by a commit and nothing changed for the quiet period. An input without a
     * destination keeps this waiting until the deadline, so that a late write is not reported as a loss.
     */
    private boolean settle(Names names, App app, Map<String, Long> offsets) throws Exception {
        long deadline = System.nanoTime() + app.deadline().toNanos();
        String last = "";
        long changed = System.nanoTime();
        boolean covered = false;
        while (System.nanoTime() < deadline) {
            var ends = ends(names);
            Long committed = committed(names.group(), names.input(), 0);
            covered = committed != null && committed >= offsets.size();
            String state = ends + "/" + committed + "/" + proxy.advancing().size();
            if (!state.equals(last)) {
                last = state;
                changed = System.nanoTime();
            }
            if (covered && System.nanoTime() - changed >= app.quiet().toNanos()) {
                var outputs = count(names.output());
                var dlq = count(names.dlq());
                if (offsets.keySet().stream().allMatch(key -> outputs.containsKey(key) || dlq.containsKey(key))) {
                    return true;
                }
            }
            Thread.sleep(250);
        }
        return covered;
    }

    private Map<String, Long> publish(Names names, List<String> records) throws Exception {
        var offsets = new LinkedHashMap<String, Long>();
        try (var producer = new KafkaProducer<String, String>(Map.of("bootstrap.servers", kafka.getBootstrapServers(),
                "acks", "all", "key.serializer", StringSerializer.class.getName(),
                "value.serializer", StringSerializer.class.getName()))) {
            for (String record : records) {
                offsets.put(record, producer.send(new ProducerRecord<>(names.input(), record, record))
                        .get(IO_SECONDS, TimeUnit.SECONDS).offset());
            }
        }
        return offsets;
    }

    private String awaitOwner(Names names, String previous) throws Exception {
        var input = new TopicPartition(names.input(), 0);
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(90);
        while (System.nanoTime() < deadline) {
            try {
                var owner = admin.describeConsumerGroups(List.of(names.group())).all().get(IO_SECONDS, TimeUnit.SECONDS)
                        .get(names.group()).members().stream()
                        .filter(member -> member.assignment().topicPartitions().contains(input))
                        .map(member -> member.consumerId()).findFirst();
                if (owner.isPresent() && !owner.get().equals(previous)) {
                    return owner.get();
                }
            } catch (ExecutionException failed) {
                if (!(failed.getCause() instanceof GroupIdNotFoundException)) {
                    throw failed;
                }
            }
            Thread.sleep(200);
        }
        throw new IllegalStateException("No new owner of " + input);
    }

    private Long committed(String group, String topic, int partition) throws Exception {
        try {
            var offset = admin.listConsumerGroupOffsets(group).partitionsToOffsetAndMetadata()
                    .get(IO_SECONDS, TimeUnit.SECONDS).get(new TopicPartition(topic, partition));
            return offset == null ? null : offset.offset();
        } catch (ExecutionException failed) {
            if (failed.getCause() instanceof GroupIdNotFoundException) {
                return null;
            }
            throw failed;
        }
    }

    private String ends(Names names) throws Exception {
        var output = new TopicPartition(names.output(), 0);
        var dlq = new TopicPartition(names.dlq(), 0);
        var ends = admin.listOffsets(Map.of(output, OffsetSpec.latest(), dlq, OffsetSpec.latest())).all()
                .get(IO_SECONDS, TimeUnit.SECONDS);
        return ends.get(output).offset() + "," + ends.get(dlq).offset();
    }

    private Map<String, Integer> count(String topic) {
        var counts = new LinkedHashMap<String, Integer>();
        var partition = new TopicPartition(topic, 0);
        try (var consumer = new KafkaConsumer<String, String>(Map.of("bootstrap.servers", kafka.getBootstrapServers(),
                "enable.auto.commit", false, "key.deserializer", StringDeserializer.class.getName(),
                "value.deserializer", StringDeserializer.class.getName()))) {
            consumer.assign(List.of(partition));
            consumer.seekToBeginning(List.of(partition));
            long end = consumer.endOffsets(List.of(partition)).get(partition);
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(IO_SECONDS);
            while (consumer.position(partition) < end) {
                if (System.nanoTime() > deadline) {
                    throw new IllegalStateException("Could not read " + topic);
                }
                consumer.poll(Duration.ofMillis(200)).forEach(record -> counts.merge(record.key(), 1, Integer::sum));
            }
        }
        return counts;
    }

    private String topicName(Uuid id) {
        try {
            return admin.describeTopics(TopicCollection.ofTopicIds(List.of(id))).allTopicIds()
                    .get(IO_SECONDS, TimeUnit.SECONDS).get(id).name();
        } catch (Exception failed) {
            throw new IllegalStateException("Unknown topic " + id, failed);
        }
    }

    @Override
    public void close() throws IOException {
        admin.close();
        proxy.close();
        kafka.close();
    }

    /** The app's process. Both launches append to the same log. */
    private static final class Child {
        private final List<String> command;
        private final Path log;
        private volatile Process process;

        Child(List<String> command, Path log) {
            this.command = command;
            this.log = log;
        }

        void start() throws IOException {
            process = new ProcessBuilder(command).redirectErrorStream(true)
                    .redirectOutput(ProcessBuilder.Redirect.appendTo(log.toFile())).start();
        }

        boolean alive() {
            return process.isAlive();
        }

        void kill() {
            if (process != null) {
                process.destroyForcibly().onExit().join();
            }
        }
    }
}
