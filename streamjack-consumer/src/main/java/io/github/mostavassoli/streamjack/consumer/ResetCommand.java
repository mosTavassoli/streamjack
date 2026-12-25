package io.github.mostavassoli.streamjack.consumer;

import java.io.IOException;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.stream.Stream;

/** Runs the user's command that prepares a trial, for example by emptying a table. */
final class ResetCommand {
    static final String FILE = "reset.log";
    private static final Duration TIMEOUT = Duration.ofSeconds(60);
    private static final Duration STOP = Duration.ofSeconds(10);

    private ResetCommand() {
    }

    /** {@code log} receives everything it prints; that is discarded when null. */
    static void run(List<String> argv, Path log) throws InterruptedException, TrialPreflight.Rejected {
        run(argv, log, TIMEOUT);
    }

    static void run(List<String> argv, Path log, Duration timeout) throws InterruptedException, TrialPreflight.Rejected {
        final Process process;
        try {
            process = new ProcessBuilder(argv).redirectErrorStream(true).redirectOutput(log == null
                    ? ProcessBuilder.Redirect.DISCARD : ProcessBuilder.Redirect.appendTo(log.toFile())).start();
        } catch (IOException failed) {
            throw new TrialPreflight.Rejected("Reset command could not be started: " + argv.getFirst(), failed);
        }
        try {
            process.getOutputStream().close();
            if (!process.waitFor(timeout.toMillis(), TimeUnit.MILLISECONDS)) {
                // Not a rejection, which would let the next trial start: something of it could still be running.
                throw new IllegalStateException("Reset command did not finish within " + timeout.toSeconds() + " seconds");
            }
            if (process.exitValue() != 0) {
                throw new TrialPreflight.Rejected("Reset command exited with code " + process.exitValue() + "; see " + FILE);
            }
        } catch (IOException failed) {
            throw new TrialPreflight.Rejected("Reset command could not be run", failed);
        } finally {
            stop(process);
        }
    }

    private static void stop(Process process) throws InterruptedException {
        var all = Stream.concat(process.descendants(), Stream.of(process.toHandle())).toList();
        all.forEach(ProcessHandle::destroyForcibly);
        try {
            CompletableFuture.allOf(all.stream().map(ProcessHandle::onExit).toArray(CompletableFuture[]::new))
                    .get(STOP.toMillis(), TimeUnit.MILLISECONDS);
        } catch (ExecutionException | TimeoutException running) {
            throw new IllegalStateException("The reset command could not be stopped", running);
        }
    }
}
