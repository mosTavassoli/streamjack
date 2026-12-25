package io.github.mostavassoli.streamjack.outside;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.mostavassoli.streamjack.outside.Harness.Point;
import io.github.mostavassoli.streamjack.outside.Harness.Run;
import io.github.mostavassoli.streamjack.outside.Harness.Status;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;

/** Tests the harness with our own sample apps. It never downloads or starts an outside app. */
class HarnessIT {
    private static final Path TARGET = Path.of(System.getProperty("outside.target"));

    /** Runs in every full build. */
    @Test
    void killsOnTheChosenSideOfACommitAndKeepsTheAppInside() throws Exception {
        try (var harness = new Harness(TARGET, "short");
             var onComputer = new ServerSocket(0, 5, InetAddress.getLoopbackAddress())) {
            String computer = "host.docker.internal:";
            var ways = new ArrayList<>(List.of("1.1.1.1:443", computer + onComputer.getLocalPort(),
                    computer + harness.kafkaPort()));
            String gateway = harness.innerGateway();
            if (!gateway.isEmpty()) {
                ways.addAll(List.of(gateway + ":" + onComputer.getLocalPort(), gateway + ":" + harness.kafkaPort()));
            }
            assertTrue(harness.reachable(false, List.of("1.1.1.1:443")).get("1.1.1.1:443"), "the probe itself works");
            var inside = harness.reachable(true, ways);
            System.out.println("from the app's network: " + inside);
            assertFalse(inside.containsValue(true), inside::toString);

            var observed = harness.observe(Samples.SAFE);
            assertClean(observed);
            var points = Harness.points(observed, 1);
            check(harness.kill(Samples.SAFE, points.get(0)));
            check(harness.kill(Samples.SAFE, points.get(1)));
        }
    }

    /** An app that exits by itself: a real duplicate and a real loss must both be reported. Runs in every full build. */
    @Test
    void givesTheKnownAnswersForAppsThatExit() throws Exception {
        try (var harness = new Harness(TARGET, "once")) {
            for (var app : List.of(Samples.SAFE_ONCE, Samples.EARLY_ONCE)) {
                var observed = harness.observe(app);
                assertClean(observed);
                var points = Harness.points(observed, 1);
                assertEquals(2, points.size(), observed::toString);
                for (var point : points) {
                    check(harness.kill(app, point));
                }
            }
        }
    }

    /** All kill points of all samples. Opt in with {@code -Doutside.samples=true}. */
    @Test
    @EnabledIfSystemProperty(named = "outside.samples", matches = "true")
    void givesTheKnownAnswersForTheSampleApps() throws Exception {
        var runs = new ArrayList<Run>();
        try (var harness = new Harness(TARGET, "samples")) {
            for (var app : List.of(Samples.SAFE, Samples.EARLY, Samples.TIMER)) {
                var direct = harness.observeDirectly(app);
                save(runs, direct);
                assertClean(direct);
                var observed = harness.observe(app);
                save(runs, observed);
                assertClean(observed);
                for (var point : Harness.points(observed, 5)) {
                    save(runs, harness.kill(app, point));
                }
            }
        }
        var kills = runs.stream().filter(run -> run.point() != null).toList();
        assertTrue(kills.stream().filter(run -> run.app().equals("timer")).count() >= 4, "timer app: enough commits");
        assertAll(kills.stream().map(run -> () -> check(run)));
    }

    private static void save(List<Run> runs, Run run) throws Exception {
        runs.add(run);
        System.out.printf("%s %s %s kill=%s lost=%s repeated=%s %s (%d s)%n", run.app(),
                run.point() == null ? run.viaProxy() ? "observe" : "observe directly" : run.point(), run.status(),
                run.kill(), run.lost(), run.repeated(), run.detail(), run.millis() / 1000);
        new ObjectMapper().writerWithDefaultPrettyPrinter()
                .writeValue(TARGET.resolve("outside").resolve("samples.json").toFile(), runs);
    }

    private static void assertClean(Run run) {
        assertEquals(Status.COUNTED, run.status(), run::toString);
        assertTrue(run.records().values().stream().allMatch(seen -> seen.results() == 1 && seen.covered()),
                run::toString);
    }

    private static void check(Run run) {
        assertEquals(Status.COUNTED, run.status(), run::toString);
        boolean before = run.point().before();
        switch (run.app()) {
            case "safe", "safe-once" -> {
                assertEquals(List.of(), run.lost(), run::toString);
                assertEquals(before ? List.of(committedRecord(run)) : List.of(), run.repeated(), run::toString);
            }
            case "early", "early-once" -> {
                assertEquals(before ? List.of() : List.of(committedRecord(run)), run.lost(), run::toString);
                assertEquals(List.of(), run.repeated(), run::toString);
            }
            default -> {
                assertEquals(List.of(), run.lost(), run::toString);
                assertTrue(!before || !run.repeated().isEmpty(), run::toString);
            }
        }
    }

    /** These samples commit one record at a time, so the stopped commit names the record. */
    private static String committedRecord(Run run) {
        Point point = run.point();
        return run.records().entrySet().stream().filter(entry -> entry.getValue().partition() == point.partition()
                && entry.getValue().offset() == run.kill().actualOffset() - 1).findFirst().orElseThrow().getKey();
    }
}
