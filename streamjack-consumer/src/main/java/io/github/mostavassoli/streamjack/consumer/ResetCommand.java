package io.github.mostavassoli.streamjack.consumer;

import java.io.IOException;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.TimeUnit;

/** Runs the user's command that prepares a trial, for example by emptying a table. */
final class ResetCommand {
    static final String FILE = "reset.log";
    private static final Duration TIMEOUT = Duration.ofSeconds(60);

    private ResetCommand() {
    }

    /** {@code log} receives everything it prints; that is discarded when null. */
    static void run(List<String> argv, Path log) throws InterruptedException, TrialPreflight.Rejected {
        final Process process;
        try {
            process = new ProcessBuilder(argv).redirectErrorStream(true).redirectOutput(log == null
                    ? ProcessBuilder.Redirect.DISCARD : ProcessBuilder.Redirect.appendTo(log.toFile())).start();
        } catch (IOException failed) {
            throw new TrialPreflight.Rejected("Reset command could not be started: " + argv.getFirst(), failed);
        }
        try {
            process.getOutputStream().close();
            if (!process.waitFor(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS)) {
                throw new TrialPreflight.Rejected("Reset command did not finish within " + TIMEOUT.toSeconds() + " seconds");
            }
            if (process.exitValue() != 0) {
                throw new TrialPreflight.Rejected("Reset command exited with code " + process.exitValue() + "; see " + FILE);
            }
        } catch (IOException failed) {
            throw new TrialPreflight.Rejected("Reset command could not be run", failed);
        } finally {
            process.descendants().forEach(ProcessHandle::destroyForcibly);
            process.destroyForcibly().onExit().join();
        }
    }
}
