package io.github.mostavassoli.streamjack.outside;

import com.github.dockerjava.api.DockerClient;
import io.github.mostavassoli.streamjack.outside.App.Names;
import io.github.mostavassoli.streamjack.outside.ProxyContainer.Commit;
import io.github.mostavassoli.streamjack.outside.ProxyContainer.Entry;
import io.github.mostavassoli.streamjack.outside.ProxyContainer.Hit;
import java.io.IOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Predicate;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.MemberDescription;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.GroupIdNotFoundException;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.testcontainers.DockerClientFactory;

/**
 * One disposable Kafka and two Docker networks. The app sees only the inner network, which has no way out. Kafka is also
 * on the outer one, so that this driver can reach it. Every run gets new topics, a new group and new containers.
 */
final class Harness implements AutoCloseable {
    private static final String KAFKA = "apache/kafka:4.2.1";
    private static final long IO_SECONDS = 30;
    private static final Duration PROBE = Duration.ofMillis(500);
    private static final int MAX_RECOVERY_STARTS = 4;

    /** One side of the first commit of {@code group} at or past {@code offset}. {@code #} stands for the run id. */
    record Point(boolean before, String group, String topic, int partition, long offset) {
        @Override
        public String toString() {
            return (before ? "BEFORE " : "AFTER ") + group + " " + topic + "/" + partition + " -> " + offset;
        }
    }

    enum Status { COUNTED, NOT_REACHED, WRONG_MOMENT, INCOMPLETE }

    record Seen(int partition, long offset, boolean covered, int results) {
    }

    /** {@code killMillis}: from the moment the driver heard of the commit until the app was dead. */
    record Kill(long actualOffset, int inFlight, long killMillis, Long storedOffset) {
    }

    record Run(String app, String id, boolean viaProxy, Point point, Status status, String detail, Kill kill,
               Map<String, Seen> records, List<Commit> commits, long millis) {
        /** Kafka was told that the record is done, but its result does not exist. */
        List<String> lost() {
            return keys(seen -> seen.covered() && seen.results() == 0);
        }

        List<String> repeated() {
            return keys(seen -> seen.results() > 1);
        }

        private List<String> keys(Predicate<Seen> wanted) {
            return records.entrySet().stream().filter(entry -> wanted.test(entry.getValue())).map(Map.Entry::getKey)
                    .toList();
        }
    }

    private final Path logs;
    private final String inner = "sj-outside-inner-" + UUID.randomUUID().toString().substring(0, 8);
    private final String outer = inner.replace("inner", "outer");
    private final String kafka;
    private final String bootstrap;
    private final Admin admin;
    private final Map<String, String> services = new LinkedHashMap<>();
    private final DockerClient docker;

    Harness(Path target, String study) throws Exception {
        logs = Files.createDirectories(target.resolve("outside").resolve(study));
        Docker.removeLeftovers();
        Docker.buildTools(target);
        Docker.run("network", "create", "--internal", "--label", Docker.LABEL, inner);
        Docker.run("network", "create", "--label", Docker.LABEL, outer);
        int port;
        try (var free = new ServerSocket(0, 1, InetAddress.getLoopbackAddress())) {
            port = free.getLocalPort();
        }
        bootstrap = "127.0.0.1:" + port;
        var settings = new LinkedHashMap<String, String>();
        settings.put("NODE_ID", "1");
        settings.put("PROCESS_ROLES", "broker,controller");
        settings.put("LISTENERS", "PROXIED://:9092,DIRECT://:9093,DRIVER://:9094,CONTROLLER://:9095");
        // Clients of the first listener are told to use the proxy, whichever broker address they started with.
        settings.put("ADVERTISED_LISTENERS", "PROXIED://" + ProxyContainer.ADDRESS + ",DIRECT://kafka:9093,DRIVER://"
                + bootstrap);
        settings.put("LISTENER_SECURITY_PROTOCOL_MAP",
                "PROXIED:PLAINTEXT,DIRECT:PLAINTEXT,DRIVER:PLAINTEXT,CONTROLLER:PLAINTEXT");
        settings.put("CONTROLLER_LISTENER_NAMES", "CONTROLLER");
        settings.put("INTER_BROKER_LISTENER_NAME", "DIRECT");
        settings.put("CONTROLLER_QUORUM_VOTERS", "1@localhost:9095");
        settings.put("OFFSETS_TOPIC_REPLICATION_FACTOR", "1");
        settings.put("TRANSACTION_STATE_LOG_REPLICATION_FACTOR", "1");
        settings.put("TRANSACTION_STATE_LOG_MIN_ISR", "1");
        settings.put("GROUP_INITIAL_REBALANCE_DELAY_MS", "0");
        settings.put("AUTO_CREATE_TOPICS_ENABLE", "false");
        var create = new ArrayList<>(List.of("create", "--label", Docker.LABEL, "--network", outer, "--publish",
                bootstrap + ":9094", "--memory", "1g"));
        settings.forEach((name, value) -> create.addAll(List.of("--env", "KAFKA_" + name + "=" + value)));
        create.add(KAFKA);
        kafka = lastLine(Docker.run(create.toArray(String[]::new)));
        Docker.run("network", "connect", "--alias", "kafka", inner, kafka);
        Docker.run("start", kafka);
        admin = Admin.create(Map.of("bootstrap.servers", bootstrap));
        admin.describeCluster().nodes().get(90, TimeUnit.SECONDS);
        docker = DockerClientFactory.lazyClient();
        docker.pingCmd().exec();
    }

    /** Without the proxy, to see whether the proxy changes the result. */
    Run observeDirectly(App app) throws Exception {
        return run(app, null, false);
    }

    Run observe(App app) throws Exception {
        return run(app, null, true);
    }

    Run kill(App app, Point point) throws Exception {
        return run(app, point, true);
    }

    /**
     * Both sides of the first {@code limit} commit requests that moved an offset forward. A request that covers several
     * partitions counts once, and is named after the first partition it moved.
     */
    static List<Point> points(Run observed, int limit) {
        var highest = new HashMap<String, Long>();
        var points = new ArrayList<Point>();
        for (var commit : observed.commits()) {
            var moved = commit.entries().stream().filter(entry -> entry.error() == 0 && entry.offset()
                            > highest.getOrDefault(commit.group() + " " + entry.topic() + " " + entry.partition(), 0L))
                    .sorted(Comparator.comparing(Entry::topic).thenComparing(Entry::partition)).toList();
            moved.forEach(entry -> highest.put(commit.group() + " " + entry.topic() + " " + entry.partition(),
                    entry.offset()));
            if (!moved.isEmpty() && points.size() < 2 * limit) {
                var first = moved.getFirst();
                for (boolean before : new boolean[] {true, false}) {
                    points.add(new Point(before, commit.group(), first.topic(), first.partition(), first.offset()));
                }
            }
        }
        return points;
    }

    private Run run(App app, Point point, boolean viaProxy) throws Exception {
        long started = System.nanoTime();
        String id = UUID.randomUUID().toString().substring(0, 8);
        var names = new Names(id, viaProxy ? ProxyContainer.ADDRESS : "kafka:9093");
        var target = point == null ? null : new Point(point.before(), point.group().replace("#", id),
                point.topic().replace("#", id), point.partition(), point.offset());
        var topicIds = createTopics(app, names);
        app.startServices(names, this);

        String container = lastLine(Docker.run(Docker.lockedDown("create", concat(List.of("--network", inner,
                "--memory", "4g"), app.options(names)), app.imageAndCommand(names))));
        var killed = new CompletableFuture<Kill>();
        var file = app.name() + "-" + id;
        try (var proxy = viaProxy ? new ProxyContainer(inner, topicIds, arguments(target),
                logs.resolve(file + "-proxy.log"), hit -> kill(container, target, hit, killed)) : null) {
            if (proxy != null) {
                proxy.awaitReady();
            }
            app.prepare(container, names);
            boolean bounded = app.bounded();
            var preloaded = bounded ? publish(app, names) : null;
            Docker.run("start", container);
            var published = bounded ? CompletableFuture.completedFuture(preloaded)
                    : CompletableFuture.supplyAsync(() -> publish(app, names));
            Kill kill = null;
            Status status = null;
            String detail = "";
            long deadline = System.nanoTime() + messageTime(app).plus(app.patience()).toNanos();
            if (target != null) {
                while (!killed.isDone() && System.nanoTime() < deadline && Docker.running(container)) {
                    Thread.sleep(PROBE);
                }
                awaitOwnKill(killed);
                if (killed.isDone()) {
                    var oldMembers = bounded ? Set.<String>of()
                            : members(names.group()).stream().map(MemberDescription::consumerId)
                            .collect(Collectors.toSet());
                    kill = checkMoment(killed.get(), target);
                    if (!rightMoment(kill, target)) {
                        status = Status.WRONG_MOMENT;
                        detail = "stored offset " + kill.storedOffset();
                    }
                    Docker.run("start", container);
                    if (bounded) {
                        deadline = System.nanoTime() + app.patience().toNanos();
                    } else if (!awaitNewOwner(names, app.inputPartitions(), oldMembers)) {
                        status = Status.INCOMPLETE;
                        detail = "app did not take over the input again";
                    }
                } else {
                    status = Status.NOT_REACHED;
                    detail = Docker.running(container) ? "commit not seen" : "app exited";
                }
            }
            var sent = published.get(messageTime(app).toSeconds() + 120, TimeUnit.SECONDS);
            Map<String, Integer> results;
            if (bounded) {
                var end = finishBatch(app, names, sent, container, deadline, kill == null ? 1 : MAX_RECOVERY_STARTS);
                results = end.results();
                if (status == null) {
                    status = end.failure().isEmpty() ? Status.COUNTED : Status.INCOMPLETE;
                }
                if (!end.failure().isEmpty()) {
                    detail = detail.isEmpty() ? end.failure() : detail + "; " + end.failure();
                }
            } else {
                boolean settled = settle(app, names, sent);
                if (status == null) {
                    status = settled && Docker.running(container) ? Status.COUNTED : Status.INCOMPLETE;
                    detail = !Docker.running(container) ? "app exited" : settled ? "" : "work still pending";
                }
                results = app.results(names, this);
            }
            if (proxy != null && !proxy.problems().isEmpty()) {
                status = Status.INCOMPLETE;
                detail = "proxy: " + proxy.problems();
            }
            var records = records(names, sent, results);
            var commits = proxy == null ? List.<Commit>of() : proxy.commits().stream().map(commit -> new Commit(
                    commit.group().replace(id, "#"), commit.entries().stream().map(entry -> new Entry(
                            entry.topic().replace(id, "#"), entry.partition(), entry.offset(), entry.error())).toList()))
                    .toList();
            return new Run(app.name(), id, viaProxy, point, status, detail, kill, records, commits,
                    TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started));
        } finally {
            Docker.saveLogs(container, logs.resolve(file + ".log"));
            Docker.run("rm", "--force", "--volumes", container);
            for (var service : services.entrySet()) {
                Docker.saveLogs(service.getValue(), logs.resolve(file + "-" + service.getKey() + ".log"));
                Docker.run("rm", "--force", "--volumes", service.getValue());
            }
            services.clear();
        }
    }

    /** Starts a container for this run that the app reaches at {@code name}, and waits for a matching log line. */
    void startService(String name, List<String> options, List<String> imageAndCommand, String readyLine)
            throws Exception {
        services.put(name, lastLine(Docker.run(Docker.lockedDown("run", concat(List.of("--detach", "--network",
                inner, "--network-alias", name, "--memory", "512m"), options), imageAndCommand))));
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(180);
        while (serviceLog(name).lines().noneMatch(line -> line.matches(readyLine))) {
            if (System.nanoTime() > deadline) {
                throw new IllegalStateException(name + " did not start: " + serviceLog(name));
            }
            Thread.sleep(PROBE);
        }
    }

    String execute(String service, List<String> options, List<String> command) throws Exception {
        return Docker.run(concat(concat(concat(List.of("exec"), options), List.of(services.get(service))), command)
                .toArray(String[]::new));
    }

    String runHelper(List<String> options, List<String> imageAndCommand) throws IOException {
        return Docker.run(Docker.lockedDown("run", concat(List.of("--rm", "--network", inner, "--memory", "512m"),
                options), imageAndCommand));
    }

    String serviceLog(String name) throws Exception {
        return Docker.run("logs", services.get(name));
    }

    private static boolean rightMoment(Kill kill, Point target) {
        Long stored = kill.storedOffset();
        return target.before() ? stored == null || stored < target.offset()
                : stored != null && stored == kill.actualOffset();
    }

    /** The container can look stopped a moment before our own kill is recorded. That is not an exit of the app. */
    private static void awaitOwnKill(CompletableFuture<Kill> killed) throws Exception {
        try {
            killed.get(10, TimeUnit.SECONDS);
        } catch (TimeoutException exitedByItself) {
            // The caller sees that there was no kill.
        }
    }

    /** Runs while the proxy holds all of the app's Kafka traffic. */
    private void kill(String container, Point target, Hit hit, CompletableFuture<Kill> killed) {
        try {
            long heard = System.nanoTime();
            docker.killContainerCmd(container).withSignal("KILL").exec();
            while (Boolean.TRUE.equals(docker.inspectContainerCmd(container).exec().getState().getRunning())) {
                Thread.sleep(5);
            }
            long millis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - heard);
            long offset = hit.commit().entries().stream().filter(entry -> entry.topic().equals(target.topic())
                    && entry.partition() == target.partition()).findFirst().orElseThrow().offset();
            killed.complete(new Kill(offset, hit.inFlight(), millis, null));
        } catch (Exception failed) {
            killed.completeExceptionally(failed);
        }
    }

    /** Reads the stored offset until it stays the same for two seconds, to notice a commit that was still on its way. */
    private Kill checkMoment(Kill kill, Point target) throws Exception {
        var partition = new TopicPartition(target.topic(), target.partition());
        Long stored = committed(target.group()).get(partition);
        for (int same = 0; same < 4; ) {
            Thread.sleep(PROBE);
            Long now = committed(target.group()).get(partition);
            same = Objects.equals(now, stored) ? same + 1 : 0;
            stored = now;
        }
        return new Kill(kill.actualOffset(), kill.inFlight(), kill.killMillis(), stored);
    }

    private record BatchEnd(Map<String, Integer> results, String failure) {
    }

    /** A successful restart may only restore offsets. Never require this short-lived job to remain a group member. */
    private BatchEnd finishBatch(App app, Names names, Map<String, Sent> sent, String container, long deadline,
                                 int starts) throws Exception {
        for (int attempt = 1; ; attempt++) {
            while (Docker.running(container)) {
                if (System.nanoTime() >= deadline) {
                    return new BatchEnd(Map.of(), "sync timed out; results not read");
                }
                Thread.sleep(PROBE);
            }
            if (System.nanoTime() >= deadline) {
                return new BatchEnd(Map.of(), "sync exit not observed in time; results not read");
            }
            int exit = Docker.exitCode(container);
            if (exit != 0) {
                return readBatch(app, names, "sync exited " + exit);
            }
            var offsets = committed(names.group());
            if (sent.values().stream().allMatch(one -> offsets.getOrDefault(one.partition(), 0L) > one.offset())) {
                Thread.sleep(app.quiet());
                return readBatch(app, names, "");
            }
            if (attempt >= starts || System.nanoTime() >= deadline) {
                return readBatch(app, names, "offsets still pending after " + attempt + " sync start(s)");
            }
            Docker.run("start", container);
        }
    }

    private BatchEnd readBatch(App app, Names names, String failure) throws InterruptedException {
        try {
            return new BatchEnd(app.results(names, this), failure);
        } catch (InterruptedException stopped) {
            throw stopped;
        } catch (Exception failed) {
            String message = "result check failed: " + failed.getMessage();
            return new BatchEnd(Map.of(), failure.isEmpty() ? message : failure + "; " + message);
        }
    }

    /**
     * Waits until every record is committed and has a result, and nothing changed for the quiet period. If a result is
     * missing, waits as long as the app may need. Returns whether the app had finished its work, so that a run with
     * pending work is never called a loss.
     */
    private boolean settle(App app, Names names, Map<String, TopicPartition> partitions, Map<String, Long> offsets)
            throws Exception {
        long deadline = System.nanoTime() + app.patience().toNanos();
        long changed = System.nanoTime();
        String last = "";
        while (true) {
            var results = app.results(names, this);
            var committed = committed(names.group());
            boolean covered = offsets.entrySet().stream().allMatch(entry ->
                    committed.getOrDefault(partitions.get(entry.getKey()), 0L) > entry.getValue());
            String state = new TreeMap<>(results) + " " + committed;
            long now = System.nanoTime();
            if (!state.equals(last)) {
                last = state;
                changed = now;
            }
            boolean quiet = now - changed >= app.quiet().toNanos();
            if (covered && quiet && results.keySet().containsAll(offsets.keySet())) {
                return true;
            }
            if (now > deadline) {
                return covered && quiet;
            }
            Thread.sleep(PROBE);
        }
    }

    private boolean settle(App app, Names names, Map<String, Sent> sent) throws Exception {
        var partitions = new HashMap<String, TopicPartition>();
        var offsets = new HashMap<String, Long>();
        sent.forEach((key, one) -> {
            partitions.put(key, one.partition());
            offsets.put(key, one.offset());
        });
        return settle(app, names, partitions, offsets);
    }

    private Map<String, Seen> records(Names names, Map<String, Sent> sent, Map<String, Integer> results)
            throws Exception {
        var committed = committed(names.group());
        var records = new LinkedHashMap<String, Seen>();
        sent.forEach((key, one) -> records.put(key, new Seen(one.partition().partition(), one.offset(),
                committed.getOrDefault(one.partition(), 0L) > one.offset(), results.getOrDefault(key, 0))));
        return records;
    }

    private record Sent(TopicPartition partition, long offset) {
    }

    private Map<String, Sent> publish(App app, Names names) {
        var sent = new LinkedHashMap<String, Sent>();
        try (var producer = new KafkaProducer<String, String>(Map.of("bootstrap.servers", bootstrap, "acks", "all",
                "key.serializer", StringSerializer.class.getName(),
                "value.serializer", StringSerializer.class.getName()))) {
            int next = 0;
            for (var message : app.messages()) {
                int partition = next++ % app.inputPartitions();
                long offset = producer.send(new ProducerRecord<>(names.input(), partition, message.key(),
                        message.value())).get(IO_SECONDS, TimeUnit.SECONDS).offset();
                sent.put(message.key(), new Sent(new TopicPartition(names.input(), partition), offset));
                Thread.sleep(app.pace());
            }
            return sent;
        } catch (Exception failed) {
            throw new IllegalStateException("Could not send the messages", failed);
        }
    }

    private Map<String, String> createTopics(App app, Names names) throws Exception {
        var topics = new ArrayList<NewTopic>();
        topics.add(new NewTopic(names.input(), app.inputPartitions(), (short) 1));
        app.otherTopics().forEach(role -> topics.add(new NewTopic(names.topic(role), 1, (short) 1)));
        var created = admin.createTopics(topics);
        var ids = new HashMap<String, String>();
        for (var topic : topics) {
            ids.put(created.topicId(topic.name()).get(IO_SECONDS, TimeUnit.SECONDS).toString(), topic.name());
        }
        return ids;
    }

    /** Waits until members that are not in {@code old} own the whole input. A killed member stays until its timeout. */
    private boolean awaitNewOwner(Names names, int partitions, Set<String> old) throws Exception {
        var input = IntStream.range(0, partitions).mapToObj(one -> new TopicPartition(names.input(), one))
                .collect(Collectors.toSet());
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(120);
        while (System.nanoTime() < deadline) {
            var owned = new HashSet<TopicPartition>();
            members(names.group()).stream().filter(member -> !old.contains(member.consumerId()))
                    .forEach(member -> owned.addAll(member.assignment().topicPartitions()));
            if (owned.containsAll(input)) {
                return true;
            }
            Thread.sleep(PROBE);
        }
        return false;
    }

    private Collection<MemberDescription> members(String group) throws Exception {
        try {
            return admin.describeConsumerGroups(List.of(group)).all().get(IO_SECONDS, TimeUnit.SECONDS).get(group)
                    .members();
        } catch (ExecutionException failed) {
            if (failed.getCause() instanceof GroupIdNotFoundException) {
                return List.of();
            }
            throw failed;
        }
    }

    private Map<TopicPartition, Long> committed(String group) throws Exception {
        try {
            var offsets = new TreeMap<TopicPartition, Long>(Comparator.comparing(TopicPartition::toString));
            admin.listConsumerGroupOffsets(group).partitionsToOffsetAndMetadata().get(IO_SECONDS, TimeUnit.SECONDS)
                    .forEach((partition, offset) -> {
                        if (offset != null) {
                            offsets.put(partition, offset.offset());
                        }
                    });
            return offsets;
        } catch (ExecutionException failed) {
            if (failed.getCause() instanceof GroupIdNotFoundException) {
                return Map.of();
            }
            throw failed;
        }
    }

    /** Everything in the only partition of a topic. */
    List<App.Message> read(String topic) {
        var messages = new ArrayList<App.Message>();
        var partition = new TopicPartition(topic, 0);
        try (var consumer = new KafkaConsumer<String, String>(Map.of("bootstrap.servers", bootstrap,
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
                consumer.poll(Duration.ofMillis(200)).forEach(record ->
                        messages.add(new App.Message(record.key(), record.value())));
            }
        }
        return messages;
    }
    /** What a container on the inner or outer network can connect to. */
    Map<String, Boolean> reachable(boolean fromInner, List<String> addresses) throws Exception {
        var open = new LinkedHashMap<String, Boolean>();
        Docker.run(Docker.lockedDown("run", List.of("--rm", "--network", fromInner ? inner : outer),
                Docker.tool(NetworkProbe.class, addresses))).lines().forEach(line -> {
                    var words = line.split(" ");
                    open.put(words[0], words[1].equals("open"));
                });
        return open;
    }

    /** The computer's own address as seen from the inner network, if Docker reports one. */
    String innerGateway() throws Exception {
        return Docker.run("network", "inspect", "--format", "{{range .IPAM.Config}}{{.Gateway}}{{end}}", inner);
    }

    int kafkaPort() {
        return Integer.parseInt(bootstrap.substring(bootstrap.indexOf(':') + 1));
    }

    private static List<String> arguments(Point target) {
        return target == null ? List.of() : List.of(target.before() ? "BEFORE" : "AFTER", target.group(),
                target.topic(), "" + target.partition(), "" + target.offset());
    }

    private static Duration messageTime(App app) {
        return app.pace().multipliedBy(app.messages().size());
    }

    private static List<String> concat(List<String> first, List<String> second) {
        var all = new ArrayList<>(first);
        all.addAll(second);
        return all;
    }

    /** {@code docker create} may print the progress of a download before the container id. */
    private static String lastLine(String output) {
        return output.lines().reduce((first, second) -> second).orElseThrow();
    }

    @Override
    public void close() throws IOException {
        admin.close();
        Docker.removeLeftovers();
    }
}
