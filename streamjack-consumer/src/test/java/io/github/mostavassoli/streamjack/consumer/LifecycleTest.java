package io.github.mostavassoli.streamjack.consumer;

import static org.junit.jupiter.api.Assertions.*;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.mostavassoli.streamjack.core.history.History;
import io.github.mostavassoli.streamjack.core.history.HistoryEvent;
import io.github.mostavassoli.streamjack.core.history.HistoryReader;
import io.github.mostavassoli.streamjack.testkit.Histories;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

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
        var app = new FakeChild(clock);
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
        var app = new FakeChild(clock);
        try (var controller = fakeController(clock, false, app)) {
            controller.start(START);
            var stopped = TimedStop.at(0, SCHEDULE, "first", clock, slot, app::alive, controller::stop);
            assertTrue(stopped.timing().actualStopDelayNanos() > 120 * MS);
            assertTrue(stopped.reasons().stream().anyMatch(reason -> reason.contains("tolerance")));
            var summary = TrialSummary.from(Histories.finish("test", List.of(), stopped.reasons()), stopped.timing());
            assertEquals(TrialSummary.Status.MISSED_WINDOW, summary.status());
            assertTrue(summary.reasons().contains(TrialSummary.Reason.MISSED_WINDOW));
            assertTrue(summary.text().contains("Result: NOT VERIFIED."));
            assertFalse(summary.text().contains("then restarted"));
        }
    }

    @Test
    void theKillCountsFromTheOutageAndNotFromTheLastRecord() throws Exception {
        // The outage started at 10 ms, and the last record was sent at 90 ms or later.
        assertEquals(100 * MS, stopInOutage(90 * MS, 10 * MS).timing().actualStopDelayNanos());
        assertTrue(stopInOutage(90 * MS, 10 * MS).reasons().isEmpty());
        var late = stopInOutage(200 * MS, 10 * MS);
        assertEquals(190 * MS, late.timing().actualStopDelayNanos());
        assertEquals(List.of("MISSED_WINDOW: Stop started after the configured tolerance"), late.reasons());
        var never = stopInOutage(90 * MS, null);
        assertNull(never.timing().actualStopDelayNanos());
        assertTrue(never.reasons().getFirst().startsWith("MISSED_WINDOW: The outage did not start"));
    }

    private static TimedStop.Result stopInOutage(long now, Long startedAt) throws Exception {
        var clock = new FakeClock();
        clock.nanos = now;
        var slot = new TimedStop.Snapshots(clock);
        slot.complete("first", 2L);
        var app = new FakeChild(clock);
        try (var controller = fakeController(clock, false, app)) {
            controller.start(START);
            return TimedStop.inOutage((deadline, alive) -> startedAt, 0, SCHEDULE, "first", clock, slot, app::alive,
                    controller::stop);
        }
    }

    @Test
    void absenceOfCompletedSnapshotIsMissedEvenWithAnOnTimeStop() throws Exception {
        var clock = new FakeClock();
        var slot = new TimedStop.Snapshots(clock);
        var app = new FakeChild(clock);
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
        var app = new FakeChild(clock);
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
    void nonzeroStopCommandForcesLauncherButDoesNotConfirmStopOrRestart() throws Exception {
        var clock = new FakeClock();
        var app = new FakeChild(clock);
        var command = new FakeChild(clock);
        command.exitsAt = 130 * MS;
        command.exitCode = 7;
        var snapshots = new TimedStop.Snapshots(clock);
        snapshots.complete("old", 2L);
        try (var controller = fakeController(clock, true, app, command)) {
            controller.start(START);
            var stopped = TimedStop.at(0, SCHEDULE, "old", clock, snapshots, app::alive, controller::stop);
            assertTrue(app.forced);
            assertFalse(app.alive());
            assertFalse(stopped.appStopped());
            assertFalse(stopped.targetShutdownConfirmed());
            assertEquals(List.of("MISSED_WINDOW: Stop command exited with code 7; forcing the foreground app"),
                    stopped.reasons());
            assertNull(RestartObservation.run(stopped, controller, START, wait -> fail("assignment attempted"),
                    Duration.ofSeconds(1), clock, new ArrayList<>(), owner -> fail("restarted")));
            assertEquals(TrialSummary.Status.MISSED_WINDOW,
                    TrialSummary.from(Histories.finish("test", List.of(), stopped.reasons()), stopped.timing()).status());
        }
    }

    @Test
    void stopCommandUsesItsOwnLauncherSoItsOutputStaysOutOfTheAppLog() throws Exception {
        var clock = new FakeClock();
        var app = new FakeChild(clock);
        var command = new FakeChild(clock);
        command.exitsAt = 10 * MS;
        app.exitsAt = 20 * MS;
        var appLaunches = new ArrayList<List<String>>();
        var commandLaunches = new ArrayList<List<String>>();
        var policy = new ConsumerConfig.Stop(STOP, Duration.ofSeconds(1));
        try (var controller = new ProcessController(policy,
                argv -> { appLaunches.add(argv); return app; },
                argv -> { commandLaunches.add(argv); return command; }, clock)) {
            controller.start(START);
            assertTrue(controller.stop().targetShutdownConfirmed());
        }
        assertEquals(List.of(START), appLaunches);
        assertEquals(List.of(STOP), commandLaunches);
    }

    @Test
    void timedOutStopCommandAndAppAreBothTerminated() throws Exception {
        var clock = new FakeClock();
        var app = new FakeChild(clock);
        var command = new FakeChild(clock);
        try (var controller = fakeController(clock, true, app, command)) {
            controller.start(START);
            var stopped = controller.stop();
            assertTrue(stopped.directProcessesGone());
            assertFalse(stopped.targetShutdownConfirmed());
            assertTrue(app.forced);
            assertTrue(command.forced);
            assertEquals(List.of("Stop command timed out; forcing the foreground app"), stopped.issues());
            assertEquals(1000 * MS, clock.now());
        }
    }

    @Test
    void stopCommandAndForegroundExitShareOneWaitBudget() throws Exception {
        var clock = new FakeClock();
        var app = new FakeChild(clock);
        var command = new FakeChild(clock);
        command.exitsAt = 700 * MS;
        app.exitsAt = 1100 * MS;
        try (var controller = fakeController(clock, true, app, command)) {
            controller.start(START);
            var stopped = controller.stop();
            assertTrue(stopped.directProcessesGone());
            assertFalse(stopped.targetShutdownConfirmed());
            assertFalse(command.forced);
            assertTrue(app.forced);
            assertEquals(List.of(1000 * MS), command.budgets);
            assertEquals(List.of(300 * MS, 1000 * MS), app.budgets);
            assertEquals(1000 * MS, clock.now());
        }
    }

    @Test
    void exceptionAndInterruptionStillCleanUp() {
        var clock = new FakeClock();
        var app = new FakeChild(clock);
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
        var app = new FakeChild(clock);
        var result = AssignmentObserver.await(wait -> {
            app.alive = false;
            return List.of("new");
        }, Set.of("old"), app::alive, Duration.ofSeconds(1), clock);
        assertTrue(result.appExited());
        assertNull(result.owner());
    }

    @Test
    void transientPreStopOwnerAndUnassignedMembersCannotSatisfyRestart() throws Exception {
        var clock = new FakeClock();
        var snapshots = new TimedStop.Snapshots(clock);
        snapshots.complete("A", 0L);
        snapshots.observeMembers(Set.of("unassigned-member"));
        snapshots.complete("B", 1L);
        snapshots.complete("A", 2L);
        var old = new FakeChild(clock);
        var replacement = new FakeChild(clock);
        var launches = new ArrayDeque<>(List.of(old, replacement));
        try (var controller = new ProcessController(new ConsumerConfig.Stop(List.of(), Duration.ofSeconds(1)),
                argv -> launches.removeFirst(), clock)) {
            controller.start(START);
            var stopped = TimedStop.at(0, SCHEDULE, "A", clock, snapshots, old::alive, () -> {
                snapshots.complete("post-stop", 3L);
                return controller.stop();
            });
            assertEquals(Set.of("A", "B", "unassigned-member"), stopped.preStopMemberIds());
            assertEquals(2L, stopped.timing().snapshotCommittedNextOffset());
            assertTrue(stopped.reasons().isEmpty());
            var owners = new ArrayDeque<>(List.of("B", "unassigned-member", "post-stop"));
            assertEquals("post-stop", RestartObservation.run(stopped, controller, START,
                    wait -> List.of(owners.removeFirst()), Duration.ofSeconds(1), clock, new ArrayList<>(),
                    owner -> assertEquals("post-stop", owner)));
            assertTrue(owners.isEmpty());
        }
    }

    @ParameterizedTest
    @EnumSource(RestartFailure.class)
    void restartFailuresPreservePartialArtifactsAndReportMissedWindow(RestartFailure failure, @TempDir Path temp)
            throws Exception {
        var clock = new FakeClock();
        var replacement = new FakeChild(clock);
        if (failure == RestartFailure.EARLY_EXIT) {
            replacement.alive = false;
        }
        var reasons = new ArrayList<String>();
        var stopped = new TimedStop.Result(TimedStop.notStarted(SCHEDULE), true, true, Set.of("old"), List.of());
        try (var controller = new ProcessController(new ConsumerConfig.Stop(List.of(), Duration.ofSeconds(1)), argv -> {
            if (failure == RestartFailure.LAUNCH_ERROR) {
                throw new IOException("fake launch failure");
            }
            return replacement;
        }, clock)) {
            var config = Files.writeString(temp.resolve("test.yaml"), """
                    apiVersion: streamjack.dev/v1alpha1
                    kind: ConsumerTest
                    spec:
                      bootstrap: localhost:9092
                      topics: {input: input, output: output, dlq: dlq}
                      group: {type: classic, id: group}
                      commands: {start: ['ignored']}
                      records: [{key: a, value: abc}]
                    """);
            var stdout = new ByteArrayOutputStream();
            int exit = ConsumerTestCli.execute(new String[]{"run", config.toString(), temp.toString()},
                    new PrintStream(stdout, false, StandardCharsets.UTF_8), System.err, (ignored, log) -> {
                        RestartObservation.run(stopped, controller, START, wait -> {
                            if (failure == RestartFailure.ASSIGNMENT_ERROR) {
                                throw new IOException("fake Admin failure");
                            }
                            return List.of(failure == RestartFailure.ASSIGNMENT_TIMEOUT ? "old" : "new");
                        }, Duration.ofMillis(250), clock, reasons, owner -> {
                            assertEquals(RestartFailure.OBSERVATION_EXIT, failure);
                            replacement.alive = false;
                            throw new IOException("fake observation interrupted by app exit");
                        });
                        var input = new HistoryEvent(1, HistoryEvent.Type.PRODUCED, "a", "producer", "input", 0, 0L,
                                null, "group", null, null, null, null, null);
                        return new ConsumerTestCli.Evidence(Histories.finish("test", List.of(input), reasons), stopped.timing());
                    });
            assertEquals(5, exit);
            String text = stdout.toString(StandardCharsets.UTF_8);
            assertTrue(text.contains("Result: NOT VERIFIED.") && text.contains("Record outcomes not verified"), text);
            assertTrue(text.contains("Technical: not verified, evidence=PARTIAL."), text);
            assertFalse(text.contains("status=") || text.contains("reasons="), text);
            var history = new HistoryReader().read(temp.resolve("history.json"));
            assertEquals(History.Status.PARTIAL, history.completeness().status());
            assertEquals(List.of(TimedStop.MISSED_PREFIX + failure.reason), history.completeness().reasons());
            var json = new ObjectMapper().readTree(temp.resolve("summary.json").toFile());
            assertEquals("MISSED_WINDOW", json.path("status").textValue());
            assertEquals("a", json.path("inputs").get(0).path("recordId").textValue());
        }
    }

    enum RestartFailure {
        ASSIGNMENT_TIMEOUT("Timed out waiting for a different group owner"),
        EARLY_EXIT("Replacement app exited before reassignment"),
        OBSERVATION_EXIT("Replacement app exited before observation completed"),
        LAUNCH_ERROR("Could not launch replacement app"),
        ASSIGNMENT_ERROR("Could not verify replacement assignment");

        final String reason;

        RestartFailure(String reason) {
            this.reason = reason;
        }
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
        final FakeClock clock;
        final List<Long> budgets = new ArrayList<>();
        boolean alive = true;
        boolean forced;
        int exitCode;
        long exitsAt = Long.MAX_VALUE;

        FakeChild(FakeClock clock) {
            this.clock = clock;
        }

        @Override
        public boolean alive() {
            return alive && clock.now() < exitsAt;
        }

        @Override
        public boolean await(long nanos) {
            budgets.add(nanos);
            if (alive()) {
                clock.nanos += Math.min(nanos, exitsAt - clock.now());
            }
            return !alive();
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
