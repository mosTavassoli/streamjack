package io.github.mostavassoli.streamjack.consumer;

import static io.github.mostavassoli.streamjack.core.history.HistoryEvent.Type.*;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.mostavassoli.streamjack.core.check.delivery.DeliveryChecks;
import io.github.mostavassoli.streamjack.core.history.History;
import io.github.mostavassoli.streamjack.core.history.HistoryEvent;
import io.github.mostavassoli.streamjack.core.history.HistoryEvent.Coordinates;
import io.github.mostavassoli.streamjack.testkit.Histories;
import io.github.mostavassoli.streamjack.testkit.KafkaObservations;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.MemberDescription;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.GroupIdNotFoundException;
import org.apache.kafka.common.serialization.StringSerializer;

/** Walking skeleton for a disposable Kafka cluster with fresh demo topics and one classic group. */
public final class ConsumerDemo {
    private static final Duration IO_WAIT = Duration.ofSeconds(5);
    private static final Duration ASSIGNMENT_WAIT = Duration.ofSeconds(45);
    private static final String ADMIN = "kafka-admin";
    private static final String LIFECYCLE = "process-control";

    private ConsumerDemo() {
    }

    public static void main(String[] args) throws Exception {
        if (args.length != 2) {
            throw new IllegalArgumentException("Usage: ConsumerDemo <trusted-demo.yaml> <history.json>");
        }
        var run = run(Path.of(args[0]), Path.of(args[1]));
        var destination = DeliveryChecks.missingExpectedDestination(run.history());
        var timing = DeliveryChecks.acknowledgedBeforeCompletion(run.history());
        System.out.printf("Destination: %s (%d pass, %d fail, %d inconclusive, %d unsettled); timing: %s%n",
                destination.verdict(), destination.passed(), destination.failed(), destination.inconclusive(),
                destination.unsettledCount(), timing.verdict());
    }

    static Run run(Path configFile, Path historyFile) throws Exception {
        var config = DemoConfig.read(configFile);
        var input = new TopicPartition(config.input(), 0);
        var events = new ArrayList<HistoryEvent>();
        var reasons = new ArrayList<String>();
        var originals = new LinkedHashMap<String, Coordinates>();
        var children = new ArrayList<ProcessHandle>();
        try (var admin = Admin.create(Map.of("bootstrap.servers", config.bootstrap()));
             var observer = new TopicObserver(config.bootstrap())) {
            for (String topic : config.topics()) {
                observer.requireFresh(topic);
            }
            String previousOwner;
            try (var initial = new ForegroundProcess(config.start())) {
                children.add(initial.handle());
                previousOwner = awaitOwner(admin, config.group(), input, null, initial);
                publish(config, originals);
                originals.forEach((key, coordinates) ->
                        add(events, PRODUCED, key, "producer", coordinates, config.group(), "initial"));

                // Demo milestone, not a timed fault: both confirmed destinations precede the sample's commits.
                long committed = awaitCommit(admin, config.group(), input, originals.size(), initial);
                addCommit(events, input, config.group(), committed, "before-stop");
                initial.requireAlive();
            }
            originals.forEach((key, coordinates) ->
                    add(events, STOPPED, key, LIFECYCLE, coordinates, config.group(), "stop"));

            try (var replacement = new ForegroundProcess(config.start())) {
                children.add(replacement.handle());
                awaitOwner(admin, config.group(), input, previousOwner, replacement);
                originals.forEach((key, coordinates) ->
                        add(events, RESTARTED, key, LIFECYCLE, coordinates, config.group(), "restart"));
                Long committed = KafkaObservations.committedOffset(admin, config.group(), input, IO_WAIT);
                if (committed == null) {
                    reasons.add("Commit snapshot after restart was absent");
                } else {
                    addCommit(events, input, config.group(), committed, "restart");
                }
                scan(observer, config.output(), EFFECT_RECORDED, config.group(), originals, events, reasons);
                scan(observer, config.dlq(), DLQ_OBSERVED, config.group(), originals, events, reasons);
                replacement.requireAlive();
            }
        }
        var history = Histories.finish(UUID.randomUUID().toString(), events, reasons);
        new ObjectMapper().writerWithDefaultPrettyPrinter().writeValue(historyFile.toFile(), history);
        return new Run(history, List.copyOf(children));
    }

    private static void publish(DemoConfig config, Map<String, Coordinates> originals) throws Exception {
        try (var producer = new KafkaProducer<String, String>(Map.of(
                "bootstrap.servers", config.bootstrap(), "acks", "all", "max.block.ms", IO_WAIT.toMillis(),
                "key.serializer", StringSerializer.class.getName(),
                "value.serializer", StringSerializer.class.getName()))) {
            for (String record : List.of("ok", "fail")) {
                var sent = producer.send(new ProducerRecord<>(config.input(), 0, record, record))
                        .get(IO_WAIT.toMillis(), TimeUnit.MILLISECONDS);
                originals.put(record, new Coordinates(sent.topic(), sent.partition(), sent.offset()));
            }
        }
    }

    private static String awaitOwner(Admin admin, String group, TopicPartition input, String previousOwner,
                                     ForegroundProcess child) throws Exception {
        long deadline = System.nanoTime() + ASSIGNMENT_WAIT.toNanos();
        while (System.nanoTime() < deadline) {
            child.requireAlive();
            try {
                var description = admin.describeConsumerGroups(List.of(group)).all()
                        .get(IO_WAIT.toMillis(), TimeUnit.MILLISECONDS).get(group);
                var owners = description.members().stream()
                        .filter(member -> member.assignment().topicPartitions().contains(input))
                        .map(MemberDescription::consumerId).distinct().toList();
                if (owners.size() == 1 && !owners.getFirst().equals(previousOwner)) {
                    return owners.getFirst();
                }
            } catch (ExecutionException failed) {
                if (!(failed.getCause() instanceof GroupIdNotFoundException)) {
                    throw failed;
                }
            }
            Thread.sleep(100);
        }
        throw new IllegalStateException("Timed out waiting for a new owner of " + input);
    }

    private static long awaitCommit(Admin admin, String group, TopicPartition input, int end,
                                    ForegroundProcess child) throws Exception {
        long deadline = System.nanoTime() + ASSIGNMENT_WAIT.toNanos();
        while (System.nanoTime() < deadline) {
            child.requireAlive();
            Long committed = KafkaObservations.committedOffset(admin, group, input, IO_WAIT);
            if (committed != null && committed >= end) {
                return committed;
            }
            Thread.sleep(100);
        }
        throw new IllegalStateException("Timed out waiting for demo commits");
    }

    private static void scan(TopicObserver observer, String topic, HistoryEvent.Type type, String group,
                             Map<String, Coordinates> originals, List<HistoryEvent> events, List<String> reasons) {
        boolean atEnd = observer.scan(new TopicPartition(topic, 0), observed -> {
            var input = originals.entrySet().stream()
                    .filter(entry -> Arrays.equals(entry.getKey().getBytes(StandardCharsets.UTF_8), observed.key()))
                    .findFirst();
            if (input.isEmpty()) {
                String reason = "Unexpected key on " + topic;
                if (!reasons.contains(reason)) {
                    reasons.add(reason);
                }
                return;
            }
            var entry = input.get();
            add(events, type, entry.getKey(), "topic-observer", entry.getValue(), group, "restart");
        });
        if (!atEnd) {
            reasons.add("Did not reach observed end of " + topic);
        }
    }

    private static void addCommit(List<HistoryEvent> events, TopicPartition input, String group, long offset,
                                  String phase) {
        add(events, OFFSET_COMMITTED, null, ADMIN, new Coordinates(input.topic(), input.partition(), offset),
                group, phase);
    }

    private static void add(List<HistoryEvent> events, HistoryEvent.Type type, String key, String source,
                            Coordinates coordinates, String group, String phase) {
        events.add(new HistoryEvent(events.size() + 1, type, key, source, coordinates.topic(),
                coordinates.partition(), coordinates.offset(), null, group, null, null, phase, null, null));
    }

    record Run(History history, List<ProcessHandle> children) {
    }
}
