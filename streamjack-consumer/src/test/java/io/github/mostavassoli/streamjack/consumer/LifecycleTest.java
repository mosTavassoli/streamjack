package io.github.mostavassoli.streamjack.consumer;

import static org.junit.jupiter.api.Assertions.*;

import io.github.mostavassoli.streamjack.testkit.Histories;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

class LifecycleTest {
    private static final long MS = 1_000_000;
    private static final ConsumerConfig.Schedule SCHEDULE =
            new ConsumerConfig.Schedule(Duration.ofMillis(100), Duration.ofMillis(20));
    private static final List<String> START = List.of("start", "literal arg");
    private static final List<String> STOP = List.of("stop", "literal arg");

    @Test
    void slowAdminCannotDelayStopOrReplaceTheCompletedSnapshot() throws Exception {
        var clock = new FakeClock();
        var slot = new TimedStop.Snapshots(clock);
        slot.complete("first", 1L);
        clock.nanos = 5 * MS;
        slot.complete("first", 2L);
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var sampler = slot.sampleInBackground(() -> {
            entered.countDown();
            release.await();
            return new TimedStop.AdminState("too-late", 3L);
        });
        var app = new FakeChild();
        try (var controller = fakeController(clock, false, app)) {
            controller.start(START);
            assertTrue(entered.await(5, TimeUnit.SECONDS));
            var stopped = TimedStop.at(10 * MS, SCHEDULE, "first", clock, slot, app::alive, () -> {
                assertEquals(1L, release.getCount(), "Admin is still blocked at stop");
                release.countDown();
                return controller.stop();
            });
            assertEquals(100 * MS, stopped.timing().actualStopDelayNanos());
            assertEquals(105 * MS, stopped.timing().snapshotAgeNanos());
            assertEquals(2L, stopped.timing().snapshotCommittedNextOffset());
            assertTrue(stopped.reasons().isEmpty());
            assertTrue(app.forced);
        } finally {
            sampler.interrupt();
            sampler.join(Duration.ofSeconds(5));
        }
    }

    @Test
    void stopBeyondToleranceIsMissedEvenWithASnapshot() throws Exception {
        var clock = new FakeClock();
        clock.extraSleep = 40 * MS;
        var slot = new TimedStop.Snapshots(clock);
        slot.complete("first", null);
        var app = new FakeChild();
        try (var controller = fakeController(clock, false, app)) {
            controller.start(START);
            var stopped = TimedStop.at(0, SCHEDULE, "first", clock, slot, app::alive, controller::stop);
            assertTrue(stopped.timing().actualStopDelayNanos() > 120 * MS);
            assertTrue(stopped.reasons().stream().anyMatch(reason -> reason.contains("tolerance")));
            var summary = TrialSummary.from(Histories.finish("test", List.of(), stopped.reasons()), stopped.timing());
            assertEquals(TrialSummary.Status.MISSED_WINDOW, summary.status());
            assertTrue(summary.reasons().contains(TrialSummary.Reason.MISSED_WINDOW));
            assertTrue(summary.text().contains("diagnostic only"));
        }
    }

    @Test
    void absenceOfCompletedSnapshotIsMissedEvenWithAnOnTimeStop() throws Exception {
        var clock = new FakeClock();
        var slot = new TimedStop.Snapshots(clock);
        var app = new FakeChild();
        try (var controller = fakeController(clock, false, app)) {
            controller.start(START);
            var stopped = TimedStop.at(0, SCHEDULE, "first", clock, slot, app::alive, controller::stop);
            assertEquals(100 * MS, stopped.timing().actualStopDelayNanos());
            assertNull(stopped.timing().snapshotAgeNanos());
            assertEquals(List.of("MISSED_WINDOW: No Admin snapshot completed before stop"), stopped.reasons());
        }
    }

    @Test
    void earlyExitIsNotAConfirmedStopAndDoesNotWaitForDeadline() throws Exception {
        var clock = new FakeClock();
        var slot = new TimedStop.Snapshots(clock);
        slot.complete("first", null);
        var app = new FakeChild();
        try (var controller = fakeController(clock, false, app)) {
            controller.start(START);
            app.alive = false;
            var stopped = TimedStop.at(0, SCHEDULE, "first", clock, slot, app::alive, controller::stop);
            assertFalse(stopped.appStopped());
            assertNull(stopped.timing().actualStopDelayNanos());
            assertEquals(0, clock.nanos);
            assertEquals(List.of("MISSED_WINDOW: App exited before the scheduled stop"), stopped.reasons());
        }
    }

    @Test
    void nonzeroStopCommandRecordsFailureAndForcesApp() throws Exception {
        var app = new FakeChild();
        var command = new FakeChild();
        command.alive = false;
        command.exitCode = 7;
        try (var controller = fakeController(new FakeClock(), true, app, command)) {
            controller.start(START);
            var stopped = controller.stop();
            assertTrue(stopped.gone());
            assertTrue(app.forced);
            assertEquals(List.of("Stop command exited with code 7; forcing the foreground app"), stopped.issues());
        }
    }

    @Test
    void timedOutStopCommandAndAppAreBothTerminated() throws Exception {
        var app = new FakeChild();
        var command = new FakeChild();
        try (var controller = fakeController(new FakeClock(), true, app, command)) {
            controller.start(START);
            var stopped = controller.stop();
            assertTrue(stopped.gone());
            assertTrue(app.forced);
            assertTrue(command.forced);
            assertEquals(List.of("Stop command timed out; forcing the foreground app"), stopped.issues());
        }
    }

    @Test
    void exceptionAndInterruptionStillCleanUp() {
        var app = new FakeChild();
        var clock = new FakeClock();
        try {
            assertThrows(IllegalStateException.class, () -> {
                try (var controller = fakeController(clock, false, app)) {
                    controller.start(START);
                    Thread.currentThread().interrupt();
                    throw new IllegalStateException("test failure");
                }
            });
            assertTrue(Thread.currentThread().isInterrupted());
            assertTrue(app.forced);
            assertFalse(app.alive());
        } finally {
            Thread.interrupted();
        }
    }

    @Test
    void staleOwnerCannotSatisfyRestartEvenAfterMultipleObservations() throws Exception {
        var clock = new FakeClock();
        var stale = AssignmentObserver.await(wait -> List.of("old"), Set.of("old"), () -> true,
                Duration.ofMillis(250), clock);
        assertNull(stale.owner());
        assertFalse(stale.appExited());
        assertEquals(250 * MS, clock.nanos);
        var observations = new AtomicInteger();
        var joined = AssignmentObserver.await(wait -> List.of(switch (observations.incrementAndGet()) {
            case 1 -> "old";
            case 2 -> "last-seen";
            default -> "new";
        }), Set.of("old", "last-seen"), () -> true, Duration.ofMillis(250), clock);
        assertEquals("new", joined.owner());
        assertEquals(3, observations.get());
    }

    @Test
    void exitDuringRestartAssignmentIsNotAnAssignmentTimeout() throws Exception {
        var clock = new FakeClock();
        var app = new FakeChild();
        var result = AssignmentObserver.await(wait -> {
            app.alive = false;
            return List.of("new");
        }, Set.of("old"), app::alive, Duration.ofSeconds(1), clock);
        assertTrue(result.appExited());
        assertNull(result.owner());
    }

    private static ProcessController fakeController(FakeClock clock, boolean useCommand, FakeChild... children) {
        var launches = new ArrayDeque<>(List.of(children));
        var policy = new ConsumerConfig.Stop(useCommand ? STOP : List.of(), Duration.ofSeconds(1));
        return new ProcessController(policy, argv -> {
            assertEquals(launches.size() == children.length ? START : STOP, argv);
            return launches.removeFirst();
        }, clock);
    }

    private static final class FakeClock implements MonotonicClock {
        volatile long nanos;
        long extraSleep;

        @Override
        public long now() {
            return nanos;
        }

        @Override
        public void sleep(long duration) {
            nanos += duration + extraSleep;
        }
    }

    private static final class FakeChild implements ProcessController.Child {
        boolean alive = true;
        boolean forced;
        int exitCode;

        @Override
        public boolean alive() {
            return alive;
        }

        @Override
        public boolean await(long nanos) {
            return !alive;
        }

        @Override
        public void force() {
            forced = true;
            alive = false;
        }

        @Override
        public int exitCode() {
            return exitCode;
        }
    }
}
