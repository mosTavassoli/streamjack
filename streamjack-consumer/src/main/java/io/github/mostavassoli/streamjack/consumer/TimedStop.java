package io.github.mostavassoli.streamjack.consumer;

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeoutException;
import java.util.function.BooleanSupplier;
import java.util.function.Supplier;

/** The stop path never calls Admin. A snapshot only becomes visible once published to the slot. */
final class TimedStop {
    static final String MISSED_PREFIX = "MISSED_WINDOW: ";
    private static final long CHECK_INTERVAL = Duration.ofMillis(25).toNanos();

    private TimedStop() {
    }

    static Result at(long publishedAt, ConsumerConfig.Schedule schedule, String expectedOwner,
                     MonotonicClock clock, Snapshots snapshots,
                     BooleanSupplier appAlive, Supplier<ProcessController.StopResult> stop)
            throws InterruptedException {
        long planned = schedule.delay().toNanos();
        long remaining;
        while (appAlive.getAsBoolean() && (remaining = planned - (clock.now() - publishedAt)) > 0) {
            clock.sleep(Math.min(remaining, CHECK_INTERVAL));
        }
        var cut = snapshots.freeze();
        var stopped = stop.get();
        boolean alive = stopped.wasAlive();

        Long actual = alive ? cut.stopStartedAt() - publishedAt : null;
        var latest = cut.snapshot();
        var timing = new Timing(planned, actual, latest == null ? null : cut.stopStartedAt() - latest.completedAt(),
                latest == null ? null : latest.owner(), latest == null ? null : latest.committedOffset());
        var reasons = new ArrayList<String>();
        if (!alive) {
            reasons.add(MISSED_PREFIX + "App exited before the scheduled stop");
        }
        if (actual != null && actual - planned > schedule.tolerance().toNanos()) {
            reasons.add(MISSED_PREFIX + "Stop started after the configured tolerance");
        }
        if (latest == null) {
            reasons.add(MISSED_PREFIX + "No Admin snapshot completed before stop");
        } else if (!expectedOwner.equals(latest.owner())) {
            reasons.add(MISSED_PREFIX + "The pre-stop owner did not match the initial owner");
        }
        stopped.issues().forEach(issue -> reasons.add(MISSED_PREFIX + issue));
        return new Result(timing, alive && stopped.targetShutdownConfirmed(), stopped.targetShutdownConfirmed(),
                cut.memberIds(), List.copyOf(reasons));
    }

    /** Counts from the start of the outage, which can be before the last record was sent. */
    static Result inOutage(OutageStart outage, long deadline, ConsumerConfig.Schedule schedule, String expectedOwner,
                           MonotonicClock clock, Snapshots snapshots, BooleanSupplier appAlive,
                           Supplier<ProcessController.StopResult> stop) throws InterruptedException {
        var startedAt = outage.await(deadline, appAlive);
        return startedAt == null ? withoutOutage(expectedOwner, clock, snapshots, appAlive, stop)
                : at(startedAt, schedule, expectedOwner, clock, snapshots, appAlive, stop);
    }

    @FunctionalInterface
    interface OutageStart {
        /** Returns null if the outage did not start in time. */
        Long await(long deadline, BooleanSupplier appAlive) throws InterruptedException;
    }

    /** The app did not send the text that starts the outage, so it is stopped now and the trial verifies nothing. */
    private static Result withoutOutage(String expectedOwner, MonotonicClock clock, Snapshots snapshots,
                                BooleanSupplier appAlive, Supplier<ProcessController.StopResult> stop)
            throws InterruptedException {
        var now = new ConsumerConfig.Schedule(Duration.ZERO, Duration.ofDays(1));
        var stopped = at(clock.now(), now, expectedOwner, clock, snapshots, appAlive, stop);
        var reasons = new ArrayList<>(stopped.reasons());
        reasons.add(MISSED_PREFIX + "The outage did not start, because the app did not send the text in time. See"
                + " spec.outage.startWhenSent and spec.outage.listen");
        return new Result(new Timing(0, null, null, null, stopped.timing().snapshotCommittedNextOffset()),
                stopped.appStopped(), stopped.targetShutdownConfirmed(), stopped.preStopMemberIds(), List.copyOf(reasons));
    }

    static Timing notStarted(ConsumerConfig.Schedule schedule) {
        return new Timing(schedule.delay().toNanos(), null, null, null, null);
    }

    record Timing(long plannedStopDelayNanos, Long actualStopDelayNanos, Long snapshotAgeNanos,
                  String snapshotOwner, Long snapshotCommittedNextOffset) {
    }

    record Result(Timing timing, boolean appStopped, boolean targetShutdownConfirmed, Set<String> preStopMemberIds,
                  List<String> reasons) {
    }

    @FunctionalInterface
    interface Lookup {
        AdminState read() throws InterruptedException, ExecutionException, TimeoutException;
    }

    record AdminState(String owner, Long committedNextOffset) {
    }

    static final class Snapshots {
        private final MonotonicClock clock;
        private final Set<String> memberIds = new HashSet<>();
        private Snapshot latest;
        private boolean frozen;

        Snapshots(MonotonicClock clock) {
            this.clock = clock;
        }

        Thread sampleInBackground(Lookup lookup) {
            return Thread.ofVirtual().name("consumer-test-admin-sampler").start(() -> {
                try {
                    while (!Thread.currentThread().isInterrupted()) {
                        try {
                            var state = lookup.read();
                            complete(state.owner(), state.committedNextOffset());
                        } catch (ExecutionException | TimeoutException failed) {
                            // An unsuccessful lookup cannot replace the last completed snapshot.
                        }
                        Thread.sleep(100);
                    }
                } catch (InterruptedException stopped) {
                    Thread.currentThread().interrupt();
                }
            });
        }

        synchronized void complete(String owner, Long committedOffset) {
            if (!frozen) {
                if (owner != null) {
                    memberIds.add(owner);
                }
                latest = new Snapshot(clock.now(), owner, committedOffset);
            }
        }

        synchronized void observeMembers(Set<String> observed) {
            if (!frozen) {
                memberIds.addAll(observed);
            }
        }

        synchronized Cut freeze() {
            frozen = true;
            return new Cut(clock.now(), latest, Set.copyOf(memberIds));
        }
    }

    private record Snapshot(long completedAt, String owner, Long committedOffset) {
    }

    private record Cut(long stopStartedAt, Snapshot snapshot, Set<String> memberIds) {
    }
}
