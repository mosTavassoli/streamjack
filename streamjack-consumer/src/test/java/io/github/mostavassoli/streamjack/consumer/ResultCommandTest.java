package io.github.mostavassoli.streamjack.consumer;

import static org.junit.jupiter.api.Assertions.*;

import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class ResultCommandTest {
    private static final Duration LONG = Duration.ofSeconds(30);

    @Test
    void countsLinesOfTestRecordsAndOthers() throws Exception {
        assertEquals(new ResultCommand.Reading(Map.of("a", 2, "b", 1), 2),
                command(LONG, "bom", "a", " b ", "", "a", "A", "other").read());
        assertEquals(new ResultCommand.Reading(Map.of(), 0), command(LONG, "print").read());
    }

    @Test
    void neverReturnsAnUnfinishedReading() {
        // It printed a line first, which must not count.
        assertFails("exited with code 3", command(LONG, "fail", "a"));
        assertFails("did not finish within 2 seconds", command(Duration.ofSeconds(2), "hang", "a"));
        assertFails("printed more than " + ResultCommand.MAX_OUTPUT, command(LONG, "flood"));
        assertFails("printed more than " + ResultCommand.MAX_RESULTS, command(LONG, "many"));
        assertFails("could not be started", new ResultCommand(List.of("no-such-program-for-streamjack"), Set.of("a"), null,
                LONG, MonotonicClock.SYSTEM));
    }

    @Test
    void waitsUntilTheResultsStopChanging(@TempDir Path temp) throws Exception {
        var file = temp.resolve("runs");
        // The first three runs print one, two and three lines. Later runs print three.
        var reading = command(LONG, "grow", file.toString()).readStable(Duration.ofSeconds(1));
        assertEquals(Map.of("a", 3), reading.counts());
        assertTrue(Files.size(file) > 3, "it read again after the last change");
    }

    @Test
    void acceptsOnlyReadingsThatStayTheSameForTheWholeQuietTime() throws Exception {
        var clock = new FakeClock();
        long quiet = Duration.ofSeconds(5).toNanos();
        // Changes every 4 seconds until second 12, which is shorter than the quiet time.
        var reading = ResultCommand.readStable(Duration.ofNanos(quiet), clock,
                () -> reading((int) Math.min(3, clock.now / Duration.ofSeconds(4).toNanos())));
        assertEquals(3, reading.counts().get("a"));
        assertTrue(clock.now >= Duration.ofSeconds(12).toNanos() + quiet, () -> "accepted at " + clock.now);
    }

    @Test
    void failsWhenResultsNeverStopChanging() {
        var clock = new FakeClock();
        var failed = assertThrows(ResultCommand.Failed.class, () -> ResultCommand.readStable(Duration.ofSeconds(5), clock,
                () -> reading((int) (clock.now / Duration.ofSeconds(1).toNanos()))));
        assertTrue(failed.getMessage().contains("still changing"), failed::getMessage);
    }

    private static ResultCommand.Reading reading(int count) {
        return new ResultCommand.Reading(Map.of("a", count), 0);
    }

    private static final class FakeClock implements MonotonicClock {
        private long now;

        @Override
        public long now() {
            return now;
        }

        @Override
        public void sleep(long nanos) {
            now += nanos;
        }
    }

    private static void assertFails(String message, ResultCommand command) {
        var failed = assertThrows(ResultCommand.Failed.class, command::read);
        assertTrue(failed.getMessage().contains(message), failed::getMessage);
    }

    private static ResultCommand command(Duration timeout, String... args) {
        var argv = new ArrayList<>(List.of(ProcessHandle.current().info().command().orElseThrow(), "-cp",
                System.getProperty("java.class.path"), Printer.class.getName()));
        argv.addAll(List.of(args));
        return new ResultCommand(argv, Set.of("a", "b"), null, timeout, MonotonicClock.SYSTEM);
    }

    /** Stands in for a database client. */
    public static final class Printer {
        private Printer() {
        }

        public static void main(String[] args) throws Exception {
            switch (args[0]) {
                case "grow" -> {
                    var file = Path.of(args[1]);
                    Files.writeString(file, "x", StandardOpenOption.CREATE, StandardOpenOption.APPEND);
                    System.out.print("a\n".repeat((int) Math.min(3, Files.size(file))));
                }
                case "many" -> System.out.print("a\n".repeat(ResultCommand.MAX_RESULTS + 1));
                case "flood" -> System.out.print("a\n".repeat(ResultCommand.MAX_OUTPUT));
                default -> {
                    if (args[0].equals("bom")) {
                        System.out.write(new byte[] {(byte) 0xEF, (byte) 0xBB, (byte) 0xBF});
                    }
                    for (int i = 1; i < args.length; i++) {
                        System.out.println(args[i]);
                    }
                    if (args[0].equals("fail")) {
                        System.exit(3);
                    }
                    if (args[0].equals("hang")) {
                        Thread.sleep(Duration.ofMinutes(5));
                    }
                }
            }
        }
    }
}
