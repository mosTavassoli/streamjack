package io.github.mostavassoli.streamjack.commitpoint;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.mostavassoli.streamjack.commitpoint.CommitProxy.When;
import io.github.mostavassoli.streamjack.commitpoint.Harness.App;
import io.github.mostavassoli.streamjack.commitpoint.Harness.Point;
import io.github.mostavassoli.streamjack.commitpoint.Harness.Run;
import io.github.mostavassoli.streamjack.commitpoint.Harness.Status;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;

/**
 * The registered experiment (openspec change try-commit-point-kills). Opt in with {@code -Dcommit.point.study=samples}
 * or {@code -Dcommit.point.study=smallrye}. Every run is saved, including those that do not count.
 */
class CommitPointStudyIT {
    private static final int REPEATS = 3;
    private final Path out = Path.of(System.getProperty("commit.point.out"));

    private record Entry(String phase, Run run) {
    }

    @Test
    @EnabledIfSystemProperty(named = "commit.point.study", matches = "samples")
    void samples() throws Exception {
        var entries = new ArrayList<Entry>();
        try (var harness = new Harness(out)) {
            for (var app : List.of(Apps.SAFE, Apps.EARLY)) {
                for (var point : points(harness, app, entries, "samples")) {
                    for (int repeat = 0; repeat < REPEATS; repeat++) {
                        add(entries, "samples", "kill", harness.run(app, point));
                    }
                }
            }
        }
        assertAll(
                () -> assertReliable(entries),
                () -> assertTrue(kills(entries, Apps.SAFE).allMatch(run -> run.lost().isEmpty()), "safe app: no loss"),
                () -> assertTrue(kills(entries, Apps.SAFE).allMatch(run ->
                        run.duplicated().equals(run.point().when() == When.BEFORE ? List.of(record(run)) : List.of())),
                        "safe app: the interrupted record is repeated before a commit, nothing after it"),
                () -> assertTrue(kills(entries, Apps.EARLY).allMatch(run ->
                        run.lost().equals(run.point().when() == When.AFTER ? List.of(record(run)) : List.of())),
                        "early app: the interrupted record is lost after a commit, nothing before it"));
    }

    @Test
    @EnabledIfSystemProperty(named = "commit.point.study", matches = "smallrye")
    void smallRye() throws Exception {
        assertTrue(Files.exists(Path.of(System.getProperty("commit.point.smallrye.jar"))), "package :loss-fuzzer first");
        var entries = new ArrayList<Entry>();
        try (var harness = new Harness(out)) {
            for (var app : List.of(Apps.SMALLRYE_CONCURRENT, Apps.SMALLRYE_SEQUENTIAL)) {
                var losses = new ArrayList<Point>();
                for (var point : points(harness, app, entries, "smallrye")) {
                    var run = harness.run(app, point);
                    add(entries, "smallrye", "kill", run);
                    if (run.status() == Status.COUNTED && !run.lost().isEmpty()) {
                        losses.add(point);
                    }
                }
                for (var point : losses) {
                    for (int repeat = 0; repeat < REPEATS; repeat++) {
                        add(entries, "smallrye", "repeat", harness.run(app, point));
                    }
                }
            }
        }
        var repeats = entries.stream().filter(entry -> entry.phase().equals("repeat")).map(Entry::run)
                .filter(run -> run.app().equals(Apps.SMALLRYE_CONCURRENT.name())).toList();
        assertAll(
                () -> assertReliable(entries),
                () -> assertTrue(repeats.stream().map(Run::point).distinct().anyMatch(point -> repeats.stream()
                        .filter(run -> run.point().equals(point) && run.status() == Status.COUNTED
                                && run.lost().contains("fail-slow")).count() == REPEATS), "#3655 found and repeated 3 of 3"),
                () -> assertTrue(entries.stream().map(Entry::run)
                        .filter(run -> run.app().equals(Apps.SMALLRYE_SEQUENTIAL.name()) && run.status() == Status.COUNTED)
                        .allMatch(run -> run.lost().isEmpty()), "sequential app: no loss"));
    }

    /** Runs the app once without a kill and returns both sides of every commit it made. */
    private List<Point> points(Harness harness, App app, List<Entry> entries, String file) throws Exception {
        var direct = harness.observeDirectly(app);
        add(entries, file, "observe-without-proxy", direct);
        var observed = harness.observe(app);
        add(entries, file, "observe", observed);
        assertEquals(direct.records(), observed.records(), "the proxy changed the outcome");
        assertEquals(Status.COUNTED, observed.status(), observed::toString);
        assertEquals(List.of(), observed.lost(), "without a kill");
        assertEquals(List.of(), observed.duplicated(), "without a kill");
        var points = new LinkedHashSet<Point>();
        for (var when : When.values()) {
            observed.commits().forEach(commit -> points.add(new Point(commit, when)));
        }
        return List.copyOf(points);
    }

    private void add(List<Entry> entries, String file, String phase, Run run) throws Exception {
        entries.add(new Entry(phase, run));
        System.out.printf("%s %s %s %s lost=%s duplicated=%s stored=%s %s (%d s)%n", run.app(), phase,
                run.point() == null ? "-" : run.point().when() + " " + run.point().commit(), run.status(), run.lost(),
                run.duplicated(), run.storedAfterKill(), run.detail(), run.millis() / 1000);
        new ObjectMapper().writerWithDefaultPrettyPrinter().writeValue(out.resolve(file + ".json").toFile(), entries);
    }

    /** Rule 4, and at most one in four kill runs of an app may not count. */
    private static void assertReliable(List<Entry> entries) {
        for (String app : entries.stream().map(entry -> entry.run().app()).distinct().toList()) {
            var runs = entries.stream().filter(entry -> !entry.phase().startsWith("observe")).map(Entry::run)
                    .filter(run -> run.app().equals(app)).toList();
            long uncounted = runs.stream().filter(run -> run.status() != Status.COUNTED).count();
            assertTrue(uncounted * 4 <= runs.size(), app + ": " + uncounted + " of " + runs.size() + " do not count");
        }
    }

    private static java.util.stream.Stream<Run> kills(List<Entry> entries, App app) {
        return entries.stream().map(Entry::run).filter(run -> run.app().equals(app.name()) && run.point() != null
                && run.status() == Status.COUNTED);
    }

    /** The samples commit after every record, so the committed offset names the record. */
    private static String record(Run run) {
        return "r" + run.point().commit().offset();
    }
}
