package io.github.mostavassoli.streamjack.consumer;

import static io.github.mostavassoli.streamjack.core.history.HistoryEvent.Type.*;

import io.github.mostavassoli.streamjack.core.history.History;
import io.github.mostavassoli.streamjack.core.history.HistoryEvent;
import io.github.mostavassoli.streamjack.core.history.HistoryEvent.Coordinates;
import io.github.mostavassoli.streamjack.testkit.Histories;
import io.github.mostavassoli.streamjack.testkit.KafkaObservations;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.common.TopicPartition;

/**
 * One trial of {@code explore}: without a kill, or with a kill at one commit. Kafka, topics and group are fresh, and
 * {@code config} has the address that goes around the proxy.
 */
final class CommitTrial {
    private static final Duration IO = Duration.ofSeconds(5);
    /** On top of the recovery time, which says how long the app may need for its work. */
    private static final Duration COMMIT_ALLOWANCE = Duration.ofSeconds(60);
    private static final Duration SETTLE = Duration.ofMillis(500);

    /** Only {@code COUNTED} trials say something about the app. */
    enum Status { COUNTED, NOT_REACHED, WRONG_MOMENT, INCOMPLETE }

    /** {@code storedOffset} was read from Kafka after the kill and before the restart. */
    record Kill(long commitOffset, long millis, Long storedOffset) {
    }

    record Outcome(Status status, List<String> reasons, Kill kill, List<Long> commits, TrialSummary summary,
                   History history) {
    }

    /** Where the app connects. Null ports mean directly to Kafka, without a proxy. */
    record Route(Integer appPort, Integer brokerPort) {
        static final Route DIRECT = new Route(null, null);
    }

    private final ConsumerConfig config;
    private final Path folder;
    private final Path appLog;
    private final MonotonicClock clock = MonotonicClock.SYSTEM;
    private final TopicPartition input;
    private final Map<String, String> correlationToId = new LinkedHashMap<>();
    private final Map<String, Coordinates> originals = new LinkedHashMap<>();
    private final List<HistoryEvent> events = new ArrayList<>();
    private final List<String> reasons = new ArrayList<>();
    private final AtomicReference<ResultCommand.Reading> reading = new AtomicReference<>();
    private Status status = Status.COUNTED;
    private Kill kill;

    private CommitTrial(ConsumerConfig config, Path folder) {
        this.config = config;
        this.folder = folder;
        appLog = folder.resolve("app.log");
        input = new TopicPartition(config.topics().input(), 0);
        config.records().forEach(record -> correlationToId.put(record.correlation(config.correlationHeader()), record.key()));
    }

    static Outcome run(ConsumerConfig config, Path folder, Route route, CommitProxy.Target target) throws Exception {
        return new CommitTrial(config, folder).run(route, target);
    }

    private Outcome run(Route route, CommitProxy.Target target) throws Exception {
        List<Long> commits;
        var results = config.results() == null ? null : new ResultCommand(config.results().command(),
                correlationToId.keySet(), folder.resolve(ResultCommand.FILE), ResultCommand.TIMEOUT, clock);
        try (var admin = Admin.create(Map.of("bootstrap.servers", config.bootstrap()))) {
            var baseline = TrialPreflight.capture(admin, config);
            Files.writeString(appLog, "");
            var hit = new CompletableFuture<Hit>();
            try (var observer = new TopicObserver(config.bootstrap(), baseline.destinationEnds());
                 var processes = new ProcessController(config.stop(), argv -> ProcessController.launch(argv, appLog), clock);
                 var proxy = route.appPort() == null ? null : proxy(route, baseline, target,
                         offset -> kill(processes, offset, hit))) {
                // Last, because it can delete data: Kafka is ready and the proxy has its port.
                if (config.reset() != null) {
                    ResetCommand.run(config.reset().command(), folder.resolve(ResetCommand.FILE));
                }
                if (results != null) {
                    ConsumerDemo.requireNoOldResults(results);
                }
                var trial = new Running(admin, baseline, observer, processes, results);
                var app = processes.start(config.start());
                var first = AssignmentObserver.await(wait -> ConsumerDemo.groupView(admin, config.group(), input, wait)
                        .owners(), Set.of(), app::alive, config.assignmentTimeout(), clock);
                if (first.owner() == null) {
                    fail(Status.INCOMPLETE, first.appExited() ? "App exited before it got the input topic"
                            : "Timed out waiting until the app got the input topic");
                } else if (target == null) {
                    ConsumerDemo.publish(config, originals, events);
                    observe(trial);
                    if (!app.alive()) {
                        fail(Status.INCOMPLETE, "App exited without a kill");
                    }
                } else {
                    ConsumerDemo.publish(config, originals, events);
                    killAndRestart(trial, target, app, first.owner(), hit);
                }
                if (proxy != null && !proxy.problems().isEmpty()) {
                    proxy.problems().forEach(problem -> fail(Status.INCOMPLETE, problem));
                }
                commits = proxy == null ? List.of() : proxy.commits();
            }
        }
        var history = Histories.finish(UUID.randomUUID().toString(), events, reasons.stream().distinct().toList());
        if (status == Status.COUNTED && history.completeness().status() == History.Status.PARTIAL) {
            status = Status.INCOMPLETE;
        }
        var summary = TrialSummary.from(history, null, false, results != null, reading.get());
        return new Outcome(status, history.completeness().reasons(), kill, commits, summary, history);
    }

    private CommitProxy proxy(Route route, TrialPreflight.Baseline baseline, CommitProxy.Target target,
                              CommitProxy.OnHit onHit) throws TrialPreflight.Rejected {
        try {
            return new CommitProxy(route.appPort(), route.brokerPort(), config.group(), input.topic(),
                    baseline.topicIds().get(input.topic()).toString(), target, onHit);
        } catch (IOException taken) {
            throw new TrialPreflight.Rejected("Could not listen on port " + route.appPort() + ": " + taken.getMessage(), taken);
        }
    }

    private record Running(Admin admin, TrialPreflight.Baseline baseline, TopicObserver observer,
                           ProcessController processes, ResultCommand results) {
    }

    private record Hit(long offset, long millis, ProcessController.StopResult stopped) {
    }

    /** Runs in a thread of the proxy, which lets nothing pass meanwhile. */
    private void kill(ProcessController processes, long offset, CompletableFuture<Hit> hit) {
        try {
            long start = clock.now();
            var stopped = processes.stop();
            hit.complete(new Hit(offset, Duration.ofNanos(clock.now() - start).toMillis(), stopped));
        } catch (RuntimeException failed) {
            hit.completeExceptionally(failed);
        }
    }

    private void killAndRestart(Running trial, CommitProxy.Target target, ProcessController.Child app, String owner,
                                CompletableFuture<Hit> pending) throws Exception {
        Hit hit = await(pending, app);
        if (hit == null) {
            fail(Status.NOT_REACHED, app.alive() ? "The app did not make this commit again" : "App exited before this commit");
            return;
        }
        if (!hit.stopped().wasAlive() || !hit.stopped().targetShutdownConfirmed()) {
            fail(Status.INCOMPLETE, "The app could not be killed at the commit");
            return;
        }
        ConsumerDemo.transition(events, STOPPED, originals, config.group(), "stop");
        var oldMembers = new HashSet<>(ConsumerDemo.groupView(trial.admin(), config.group(), input, IO).memberIds());
        oldMembers.add(owner);
        Long stored = storedOffset(trial.admin());
        kill = new Kill(hit.offset(), hit.millis(), stored);
        if (stored != null) {
            ConsumerDemo.addCommit(events, input, config.group(), stored, "before-restart");
        }
        boolean right = target.before() ? stored == null || stored < hit.offset()
                : stored != null && stored == hit.offset();
        if (!right) {
            fail(Status.WRONG_MOMENT, "Kafka had offset " + stored + " after the kill at the commit of " + hit.offset());
            return;
        }
        var stopped = new TimedStop.Result(null, true, true, Set.copyOf(oldMembers), List.of());
        RestartObservation.run(stopped, trial.processes(), config.start(),
                wait -> ConsumerDemo.groupView(trial.admin(), config.group(), input, wait).owners(),
                config.assignmentTimeout(), clock, reasons, ignored -> {
                    ConsumerDemo.transition(events, RESTARTED, originals, config.group(), "restart");
                    observe(trial);
                });
    }

    /** Null if the commit was not reached. The app can look dead a moment before our own kill is reported. */
    private Hit await(CompletableFuture<Hit> pending, ProcessController.Child app) throws Exception {
        long deadline = clock.now() + config.recoveryTimeout().plus(COMMIT_ALLOWANCE).toNanos();
        while (!pending.isDone() && app.alive() && clock.now() < deadline) {
            clock.sleep(Duration.ofMillis(50).toNanos());
        }
        try {
            return pending.get(pending.isDone() || app.alive() ? 0 : 10, TimeUnit.SECONDS);
        } catch (TimeoutException notReached) {
            return null;
        }
    }

    /** Reads until it stays the same for two seconds, to notice a commit that was still on its way. */
    private Long storedOffset(Admin admin) throws Exception {
        Long stored = KafkaObservations.committedOffset(admin, config.group(), input, IO);
        for (int same = 0; same < 4;) {
            clock.sleep(SETTLE.toNanos());
            Long now = KafkaObservations.committedOffset(admin, config.group(), input, IO);
            same = Objects.equals(now, stored) ? same + 1 : 0;
            stored = now;
        }
        return stored;
    }

    private void observe(Running trial) throws InterruptedException {
        ConsumerDemo.observe(config, input, trial.admin(), trial.baseline(), trial.observer(), originals, events, reasons,
                clock, correlationToId, trial.results(), reading);
    }

    private void fail(Status status, String reason) {
        this.status = status;
        reasons.add(reason);
    }

    static void write(Outcome outcome, Path folder) throws IOException {
        var json = new com.fasterxml.jackson.databind.ObjectMapper().writerWithDefaultPrettyPrinter();
        json.writeValue(folder.resolve("history.json").toFile(), outcome.history());
        json.writeValue(folder.resolve("summary.json").toFile(), outcome.summary());
    }
}
