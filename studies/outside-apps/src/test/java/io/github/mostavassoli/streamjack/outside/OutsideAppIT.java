package io.github.mostavassoli.streamjack.outside;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.mostavassoli.streamjack.outside.Harness.Run;
import io.github.mostavassoli.streamjack.outside.Harness.Status;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;

/**
 * The experiment (openspec change try-five-outside-apps). It builds and runs code we did not write, so it only starts
 * with {@code -Doutside.app=<name>}. Add {@code -Doutside.kill=true} for the kills. Without it, the app only runs
 * normally. Every run is saved, including those that do not count.
 */
@EnabledIfSystemProperty(named = "outside.app", matches = ".+")
class OutsideAppIT {
    private static final int KILL_POINTS = 5;
    private static final int REPEATS = 3;
    private static final Path TARGET = Path.of(System.getProperty("outside.target"));

    private record Entry(String phase, Run run) {
    }

    @Test
    void run() throws Exception {
        App app = switch (System.getProperty("outside.app")) {
            case "telegraf" -> new Telegraf();
            case "redpanda-connect" -> new RedpandaConnect();
            case "go-zero-looklook" -> new GoZeroLooklook();
            case "svix-bridge" -> new SvixBridge();
            case "olake-go" -> new OLakeGo();
            default -> throw new IllegalArgumentException(System.getProperty("outside.app"));
        };
        var entries = new ArrayList<Entry>();
        try (var harness = new Harness(TARGET, app.name())) {
            Docker.buildApp(TARGET.resolveSibling("apps"), app);
            assertCorrect(add(entries, "observe-without-proxy", harness.observeDirectly(app)));
            var observed = add(entries, "observe", harness.observe(app));
            assertCorrect(observed);
            var points = Harness.points(observed, KILL_POINTS);
            points.forEach(point -> System.out.println("kill point " + point));
            assertTrue(!points.isEmpty(), "the app made no commit");
            if (!Boolean.getBoolean("outside.kill")) {
                return;
            }
            for (var point : points) {
                var run = add(entries, "kill", harness.kill(app, point));
                if (run.status() == Status.COUNTED && !app.problems(run).isEmpty()) {
                    for (int repeat = 0; repeat < REPEATS; repeat++) {
                        add(entries, "repeat", harness.kill(app, point));
                    }
                }
            }
        }
        long kills = entries.stream().filter(entry -> entry.phase().equals("kill")).count();
        long counted = entries.stream().filter(entry -> entry.phase().equals("kill")
                && entry.run().status() == Status.COUNTED).count();
        System.out.println(app.name() + ": " + counted + " of " + kills + " kill runs count");
        assertTrue(4 * counted >= 3 * kills, "at least three in four kill runs must count");
    }

    private static Run add(List<Entry> entries, String phase, Run run) throws Exception {
        entries.add(new Entry(phase, run));
        System.out.printf("%s %s %s %s lost=%s repeated=%s kill=%s %s (%d s)%n", run.app(), phase,
                run.point() == null ? "-" : run.point(), run.status(), run.lost(), run.repeated(), run.kill(),
                run.detail(), run.millis() / 1000);
        new ObjectMapper().writerWithDefaultPrettyPrinter()
                .writeValue(TARGET.resolve("outside").resolve(run.app() + ".json").toFile(), entries);
        return run;
    }

    private static void assertCorrect(Run run) {
        assertEquals(Status.COUNTED, run.status(), run::toString);
        assertTrue(run.records().values().stream().allMatch(seen -> seen.covered() && seen.results() == 1),
                run::toString);
    }
}
