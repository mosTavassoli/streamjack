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
                command(LONG, "print", "a", " b ", "", "a", "A", "other").read());
        assertEquals(new ResultCommand.Reading(Map.of(), 0), command(LONG, "print").read());
    }

    @Test
    void neverReturnsAnUnfinishedReading() {
        // It printed a line first, which must not count.
        assertFails("exited with code 3", command(LONG, "fail", "a"));
        assertFails("did not finish within 2 seconds", command(Duration.ofSeconds(2), "hang", "a"));
        assertFails("printed more than", command(LONG, "flood"));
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
                case "flood" -> System.out.print("a\n".repeat(ResultCommand.MAX_OUTPUT));
                default -> {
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
