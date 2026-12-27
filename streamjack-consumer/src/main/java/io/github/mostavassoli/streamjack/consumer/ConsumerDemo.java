package io.github.mostavassoli.streamjack.consumer;

import static io.github.mostavassoli.streamjack.core.history.HistoryEvent.Type.*;

import io.github.mostavassoli.streamjack.core.history.History;
import io.github.mostavassoli.streamjack.core.history.HistoryEvent;
import io.github.mostavassoli.streamjack.core.history.HistoryEvent.Coordinates;
import io.github.mostavassoli.streamjack.testkit.Histories;
import io.github.mostavassoli.streamjack.testkit.KafkaObservations;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.MemberDescription;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.GroupIdNotFoundException;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.apache.kafka.common.serialization.StringSerializer;

/** Runs a timed stop/restart on fresh, disposable Kafka topics with one classic group. */
final class ConsumerDemo {
    private static final Duration IO_WAIT = Duration.ofSeconds(5);
    static final String TAIL_OPEN = "Recovery deadline expired without a commit covering all published inputs";
    private static final Duration OUTAGE_WAIT = Duration.ofSeconds(60);
    private static final String ADMIN = "kafka-admin";
    private static final String LIFECYCLE = "process-control";

    private ConsumerDemo() {
    }

    static Run run(ConsumerConfig config) throws Exception {
        return run(config, null);
    }

    /** Like {@link #run(ConsumerConfig)}, appending the app's output (both launches) to {@code appLog} if set. */
    static Run run(ConsumerConfig config, Path appLog) throws Exception {
        if (config.action() != null && appLog == null) {
            throw new IllegalArgumentException("Action trials require an artifact folder");
        }
        Path actionLog = config.action() == null ? null : appLog.resolveSibling(ActionCounter.FILE);
        Map<String, String> correlationToId = new LinkedHashMap<>();
        config.records().forEach(record -> correlationToId.put(record.correlation(config.correlationHeader()), record.key()));
        var input = new TopicPartition(config.topics().input(), 0);
        var events = new ArrayList<HistoryEvent>();
        var reasons = new ArrayList<String>();
        var originals = new LinkedHashMap<String, Coordinates>();
        var clock = MonotonicClock.SYSTEM;
        var timing = TimedStop.notStarted(config.schedule());
        String restartedOwner = null;
        List<ProcessHandle> children;
        TrialSummary.Outage outageSeen = null;
        ActionCounter counter;
        var results = config.results() == null ? null : new ResultCommand(config.results().command(),
                correlationToId.keySet(), appLog == null ? null : appLog.resolveSibling(ResultCommand.FILE),
                ResultCommand.TIMEOUT, clock);
        var reading = new AtomicReference<ResultCommand.Reading>();
        try (var admin = Admin.create(Map.of("bootstrap.servers", config.bootstrap()));
             var outage = OutageRelay.open(config.outage(), clock)) {
            var baseline = TrialPreflight.capture(admin, config);
            // Only now, because it can delete data, and a trial that cannot run should not.
            if (config.reset() != null) {
                ResetCommand.run(config.reset().command(), appLog == null ? null : appLog.resolveSibling(ResetCommand.FILE));
            }
            if (results != null) {
                requireNoOldResults(results);
            }
            counter = actionLog == null ? null : new ActionCounter(actionLog, config.action(), correlationToId.keySet());
            try (counter;
                 var observer = new TopicObserver(config.bootstrap(), baseline.destinationEnds());
                 var processes = new ProcessController(config.stop(), argv -> ProcessController.launch(argv, appLog,
                         counter == null ? Map.of() : Map.of(ActionCounter.ENV, counter.url())),
                         ProcessController::launch, clock)) {
                var snapshots = new TimedStop.Snapshots(clock);
                AssignmentObserver.Owners initialOwners = wait -> {
                    var group = groupView(admin, config.group(), input, wait);
                    snapshots.observeMembers(group.memberIds());
                    return group.owners();
                };
                try {
                    if (appLog != null) {
                        Files.writeString(appLog, "");
                    }
                    var initial = processes.start(config.start());
                    var first = AssignmentObserver.await(initialOwners, Set.of(), initial::alive,
                            config.assignmentTimeout(), clock);
                    if (first.owner() == null) {
                        reasons.add(TimedStop.MISSED_PREFIX + (first.appExited()
                                ? "App exited before initial assignment" : "Timed out waiting for initial assignment"));
                    } else {
                        var stopped = publishAndStop(config, input, admin, processes, initial, first.owner(),
                                originals, events, clock, snapshots, counter, outage);
                        if (outage != null && stopped.targetShutdownConfirmed()) {
                            outage.end();
                        }
                        timing = stopped.timing();
                        reasons.addAll(stopped.reasons());
                        if (timing.snapshotCommittedNextOffset() != null) {
                            addCommit(events, input, config.group(), timing.snapshotCommittedNextOffset(), "before-stop");
                        }
                        if (stopped.appStopped()) {
                            transition(events, STOPPED, originals, config.group(), "stop");
                        }
                        restartedOwner = RestartObservation.run(stopped, processes, config.start(),
                                wait -> groupView(admin, config.group(), input, wait).owners(), config.assignmentTimeout(),
                                clock, reasons, owner -> {
                                    transition(events, RESTARTED, originals, config.group(), "restart");
                                    observe(config, input, admin, baseline, observer, originals, events, reasons,
                                            clock, correlationToId, results, reading);
                                });
                    }
                } finally {
                    reasons.addAll(processes.stop().issues());
                }
                children = processes.apps();
            }
            if (outage != null) {
                reasons.addAll(outage.problems());
                outageSeen = new TrialSummary.Outage(outage.started(), outage.droppedBytes());
            }
        }
        if (counter != null) {
            if (counter.hadPrematureCall()) {
                reasons.add("Action arrived before publication began for its matching input");
            }
            collectActions(actionLog, config, correlationToId, originals, events, reasons);
        }
        var history = Histories.finish(UUID.randomUUID().toString(), events, reasons);
        return new Run(history, children, timing, restartedOwner, reading.get(), outageSeen);
    }

    static void requireNoOldResults(ResultCommand results) throws InterruptedException, TrialPreflight.Rejected {
        try {
            var old = results.read().counts().keySet();
            if (!old.isEmpty()) {
                throw new TrialPreflight.Rejected("Results already contain " + old.size()
                        + " test record(s) before the trial, for example " + old.iterator().next());
            }
        } catch (ResultCommand.Failed failed) {
            throw new TrialPreflight.Rejected(failed.getMessage() + ". It must work before the app starts. If your"
                    + " app creates its own table, create it before the trial");
        }
    }

    /** Records what the command printed. A failed reading makes the evidence partial and records nothing. */
    private static void collectResults(ResultCommand results, ConsumerConfig config, Map<String, String> correlationToId,
                                       Map<String, Coordinates> originals, List<HistoryEvent> events,
                                       List<String> reasons, AtomicReference<ResultCommand.Reading> reading)
            throws InterruptedException {
        try {
            var stable = results.readStable(config.quiet());
            reading.set(stable);
            correlationToId.forEach((correlation, id) -> {
                int count = stable.counts().getOrDefault(correlation, 0);
                if (count > 0 && !originals.containsKey(id)) {
                    reasons.add("Results contain a test record that was not sent: " + id);
                } else {
                    for (int one = 0; one < count; one++) {
                        add(events, EFFECT_RECORDED, id, ResultCommand.SOURCE, originals.get(id), config.group(), "restart");
                    }
                }
            });
        } catch (ResultCommand.Failed failed) {
            reasons.add(failed.getMessage());
        }
    }

    static void collectActions(Path log, ConsumerConfig config, Map<String, String> correlationToId,
                               Map<String, Coordinates> originals, List<HistoryEvent> events, List<String> reasons) {
        var actions = ActionCounter.read(log, config.action().path());
        if (!actions.complete()) {
            reasons.add("Action log is missing, invalid or incomplete");
        }
        for (var call : actions.calls()) {
            String id = correlationToId.get(call.correlation());
            if (id == null || !originals.containsKey(id)) {
                if (!reasons.contains("Action did not match a published input")) {
                    reasons.add("Action did not match a published input");
                }
            } else {
                add(events, EFFECT_RECORDED, id, ActionCounter.SOURCE, originals.get(id), config.group(), "action-window");
            }
        }
    }

    /** Waits for the app to finish its work, then collects where each record ended. */
    static void observe(ConsumerConfig config, TopicPartition input, Admin admin,
                                       TrialPreflight.Baseline baseline, TopicObserver observer,
                                       Map<String, Coordinates> originals, List<HistoryEvent> events, List<String> reasons,
                                       MonotonicClock clock, Map<String, String> correlationToId,
                                       ResultCommand results, AtomicReference<ResultCommand.Reading> reading)
            throws InterruptedException {
        long end = originals.values().stream().mapToLong(Coordinates::offset).max().orElse(-1) + 1;
        boolean covered = EvidenceBarrier.observeRecovery(end, config.recoveryTimeout(), clock,
                wait -> KafkaObservations.committedOffset(admin, config.group(), input, wait),
                committed -> addCommit(events, input, config.group(), committed, "restart"));
        if (end > 0 && !covered) {
            reasons.add(TAIL_OPEN);
        }
        if (results != null) {
            collectResults(results, config, correlationToId, originals, events, reasons, reading);
        }
        var published = new LinkedHashMap<>(correlationToId);
        published.entrySet().removeIf(entry -> !originals.containsKey(entry.getValue()));
        var evidence = new DestinationEvidence(config.correlationHeader(), published);
        String incomplete = EvidenceBarrier.quietAndDrain(config.quiet(), clock, baseline.destinationEnds(),
                wait -> TrialPreflight.currentEnds(admin, baseline, wait),
                (ends, deadline) -> observer.drain(ends, deadline, record -> {
                    String key = evidence.correlate(record);
                    if (key != null) {
                        var type = record.topic().equals(config.topics().output()) ? EFFECT_RECORDED : DLQ_OBSERVED;
                        add(events, type, key, "topic-observer", originals.get(key), config.group(), "restart");
                    }
                }));
        if (incomplete != null) {
            reasons.add(incomplete);
        }
        reasons.addAll(evidence.reasons());
    }

    /** Sends every record, whether or not the app is still alive. */
    static void publish(ConsumerConfig config, Map<String, Coordinates> originals, List<HistoryEvent> events)
            throws InterruptedException, ExecutionException, TimeoutException {
        try (var producer = producer(config)) {
            for (var record : config.records()) {
                published(producer.send(message(config, record)).get(IO_WAIT.toMillis(), TimeUnit.MILLISECONDS), record,
                        config, originals, events);
            }
        }
    }

    private static KafkaProducer<String, String> producer(ConsumerConfig config) {
        return new KafkaProducer<>(Map.of(
                "bootstrap.servers", config.bootstrap(), "acks", "all", "max.block.ms", IO_WAIT.toMillis(),
                "key.serializer", StringSerializer.class.getName(),
                "value.serializer", StringSerializer.class.getName()));
    }

    private static ProducerRecord<String, String> message(ConsumerConfig config, ConsumerConfig.Input record) {
        var message = new ProducerRecord<>(config.topics().input(), 0, record.key(), record.value());
        record.headers().forEach((name, value) ->
                message.headers().add(new RecordHeader(name, value.getBytes(StandardCharsets.UTF_8))));
        return message;
    }

    private static void published(RecordMetadata sent, ConsumerConfig.Input record, ConsumerConfig config,
                                  Map<String, Coordinates> originals, List<HistoryEvent> events) {
        var position = new Coordinates(sent.topic(), sent.partition(), sent.offset());
        originals.put(record.key(), position);
        add(events, PRODUCED, record.key(), "producer", position, config.group(), "initial");
    }

    private static TimedStop.Result publishAndStop(ConsumerConfig config, TopicPartition input, Admin admin,
                                                   ProcessController processes,
                                                   ProcessController.Child initial, String owner,
                                                   Map<String, Coordinates> originals, List<HistoryEvent> events,
                                                   MonotonicClock clock, TimedStop.Snapshots snapshots,
                                                   ActionCounter counter, OutageRelay outage) throws Exception {
        try (var producer = producer(config)) {
            long publishedAt = clock.now();
            for (var record : config.records()) {
                if (!initial.alive()) {
                    break;
                }
                final RecordMetadata sent;
                try {
                    if (counter != null) {
                        counter.beginPublish(record.correlation(config.correlationHeader()));
                    }
                    sent = producer.send(message(config, record)).get(IO_WAIT.toMillis(), TimeUnit.MILLISECONDS);
                } catch (ExecutionException | TimeoutException failed) {
                    if (!initial.alive()) {
                        break;
                    }
                    throw failed;
                }
                publishedAt = clock.now();
                published(sent, record, config, originals, events);
            }
            var sampler = snapshots.sampleInBackground(() -> {
                var group = groupView(admin, config.group(), input, IO_WAIT);
                snapshots.observeMembers(group.memberIds());
                var found = group.owners();
                Long committed = KafkaObservations.committedOffset(admin, config.group(), input, IO_WAIT);
                return new TimedStop.AdminState(found.size() == 1 ? found.getFirst() : null, committed);
            });
            try {
                if (outage == null) {
                    return TimedStop.at(publishedAt, config.schedule(), owner, clock, snapshots,
                            initial::alive, processes::stop);
                }
                var startedAt = outage.awaitStart(publishedAt + OUTAGE_WAIT.toNanos(), initial::alive);
                if (startedAt != null) {
                    return TimedStop.at(startedAt, config.schedule(), owner, clock, snapshots,
                            initial::alive, processes::stop);
                }
                return TimedStop.withoutOutage(owner, clock, snapshots, initial::alive, processes::stop);
            } finally {
                sampler.interrupt();
            }
        }
    }

    static GroupView groupView(Admin admin, String group, TopicPartition input, Duration wait)
            throws InterruptedException, ExecutionException, TimeoutException {
        try {
            var description = admin.describeConsumerGroups(List.of(group)).all()
                    .get(wait.toNanos(), TimeUnit.NANOSECONDS).get(group);
            var owners = description.members().stream()
                    .filter(member -> member.assignment().topicPartitions().contains(input))
                    .map(MemberDescription::consumerId).distinct().toList();
            var members = description.members().stream().map(MemberDescription::consumerId)
                    .collect(Collectors.toUnmodifiableSet());
            return new GroupView(owners, members);
        } catch (ExecutionException failed) {
            if (failed.getCause() instanceof GroupIdNotFoundException) {
                return new GroupView(List.of(), Set.of());
            }
            throw failed;
        }
    }

    record GroupView(List<String> owners, Set<String> memberIds) {
    }

    static void transition(List<HistoryEvent> events, HistoryEvent.Type type,
                                   Map<String, Coordinates> originals, String group, String phase) {
        originals.forEach((key, coordinates) -> add(events, type, key, LIFECYCLE, coordinates, group, phase));
    }

    static void addCommit(List<HistoryEvent> events, TopicPartition input, String group, long offset,
                                  String phase) {
        add(events, OFFSET_COMMITTED, null, ADMIN, new Coordinates(input.topic(), input.partition(), offset),
                group, phase);
    }

    private static void add(List<HistoryEvent> events, HistoryEvent.Type type, String key, String source,
                            Coordinates coordinates, String group, String phase) {
        events.add(new HistoryEvent(events.size() + 1, type, key, source, coordinates.topic(),
                coordinates.partition(), coordinates.offset(), null, group, null, null, phase, null, null));
    }

    record Run(History history, List<ProcessHandle> children, TimedStop.Timing timing, String restartedOwner,
               ResultCommand.Reading results, TrialSummary.Outage outage) {
        ConsumerTestCli.Evidence evidence() {
            return new ConsumerTestCli.Evidence(history, timing, results, outage);
        }
    }
}
