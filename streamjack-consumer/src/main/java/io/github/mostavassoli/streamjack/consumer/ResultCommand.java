package io.github.mostavassoli.streamjack.consumer;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * Runs the user's command that prints one line per stored result, and counts the lines of each test record. A reading
 * that could not be completed is an error, never an empty result.
 */
final class ResultCommand {
    static final String FILE = "results.log";
    static final String SOURCE = "result-command";
    static final Duration TIMEOUT = Duration.ofSeconds(30);
    static final int MAX_OUTPUT = 1024 * 1024;
    static final int MAX_RESULTS = 10_000;
    private static final long POLL = Duration.ofMillis(500).toNanos();
    /** On top of the quiet time, for results that are still changing and for a slow command. */
    private static final Duration ALLOWANCE = Duration.ofSeconds(60);

    private final List<String> argv;
    private final Set<String> expected;
    private final Path errors;
    private final Duration timeout;
    private final MonotonicClock clock;

    /** {@code errors} receives the command's standard error; it is discarded when null. */
    ResultCommand(List<String> argv, Set<String> expected, Path errors, Duration timeout, MonotonicClock clock) {
        this.argv = List.copyOf(argv);
        this.expected = Set.copyOf(expected);
        this.errors = errors;
        this.timeout = timeout;
        this.clock = clock;
    }

    /** {@code counts} holds only test records. {@code otherLines} are lines that name none. */
    record Reading(Map<String, Integer> counts, int otherLines) {
        Reading {
            counts = Map.copyOf(counts);
        }
    }

    static final class Failed extends Exception {
        private static final long serialVersionUID = 1L;

        Failed(String message) {
            super(message);
        }
    }

    @FunctionalInterface
    interface Source {
        Reading read() throws Failed, InterruptedException;
    }

    /** Reads until two readings at least {@code quiet} apart, and all between them, are the same. */
    Reading readStable(Duration quiet) throws Failed, InterruptedException {
        return readStable(quiet, clock, this::read);
    }

    static Reading readStable(Duration quiet, MonotonicClock clock, Source source) throws Failed, InterruptedException {
        long deadline = clock.now() + 2 * quiet.toNanos() + ALLOWANCE.toNanos();
        Reading last = source.read();
        // After the reading, because a change during a slow one could be missing from it.
        long since = clock.now();
        while (clock.now() < deadline) {
            clock.sleep(Math.min(POLL, quiet.toNanos()));
            long started = clock.now();
            Reading now = source.read();
            if (!now.equals(last)) {
                last = now;
                since = clock.now();
            } else if (started - since >= quiet.toNanos()) {
                return now;
            }
        }
        throw new Failed("Results were still changing at the time limit");
    }

    Reading read() throws Failed, InterruptedException {
        final Process process;
        try {
            process = new ProcessBuilder(argv).redirectError(errors == null ? ProcessBuilder.Redirect.DISCARD
                    : ProcessBuilder.Redirect.appendTo(errors.toFile())).start();
        } catch (IOException failed) {
            throw new Failed("Result command could not be started: " + argv.getFirst());
        }
        long deadline = System.nanoTime() + timeout.toNanos();
        try {
            process.getOutputStream().close();
            var output = new CompletableFuture<byte[]>();
            Thread.ofVirtual().start(() -> {
                try (InputStream in = process.getInputStream()) {
                    output.complete(in.readNBytes(MAX_OUTPUT + 1));
                } catch (IOException failed) {
                    output.completeExceptionally(failed);
                }
            });
            byte[] bytes = output.get(Math.max(0, deadline - System.nanoTime()), TimeUnit.NANOSECONDS);
            if (bytes.length > MAX_OUTPUT) {
                throw new Failed("Result command printed more than " + MAX_OUTPUT + " bytes");
            }
            if (!process.waitFor(Math.max(0, deadline - System.nanoTime()), TimeUnit.NANOSECONDS)) {
                throw new TimeoutException();
            }
            if (process.exitValue() != 0) {
                throw new Failed("Result command exited with code " + process.exitValue()
                        + (errors == null ? "" : "; see " + errors.getFileName()));
            }
            return count(new String(bytes, StandardCharsets.UTF_8));
        } catch (TimeoutException slow) {
            throw new Failed("Result command did not finish within " + timeout.toSeconds() + " seconds");
        } catch (IOException | ExecutionException failed) {
            throw new Failed("Result command output could not be read");
        } finally {
            process.descendants().forEach(ProcessHandle::destroyForcibly);
            process.destroyForcibly();
        }
    }

    private Reading count(String output) throws Failed {
        var counts = new LinkedHashMap<String, Integer>();
        int other = 0;
        // Some Windows programs start their output with a byte order mark.
        String text = output.startsWith("\uFEFF") ? output.substring(1) : output;
        for (String line : text.lines().map(String::strip).filter(line -> !line.isEmpty()).toList()) {
            if (expected.contains(line)) {
                counts.merge(line, 1, Integer::sum);
            } else {
                other++;
            }
        }
        if (counts.values().stream().mapToInt(Integer::intValue).sum() > MAX_RESULTS) {
            throw new Failed("Result command printed more than " + MAX_RESULTS + " results of test records");
        }
        return new Reading(counts, other);
    }
}
