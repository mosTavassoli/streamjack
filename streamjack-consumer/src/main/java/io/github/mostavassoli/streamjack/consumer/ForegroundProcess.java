package io.github.mostavassoli.streamjack.consumer;

import java.io.IOException;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.TimeUnit;

/** Controls only the directly launched foreground process. */
final class ForegroundProcess implements AutoCloseable {
    private static final Duration STOP_WAIT = Duration.ofSeconds(10);
    private final Process process;

    ForegroundProcess(List<String> argv) throws IOException {
        process = new ProcessBuilder(argv)
                .redirectOutput(ProcessBuilder.Redirect.DISCARD)
                .redirectError(ProcessBuilder.Redirect.DISCARD)
                .start();
    }

    ProcessHandle handle() {
        return process.toHandle();
    }

    void requireAlive() {
        if (!process.isAlive()) {
            throw new IllegalStateException("Consumer exited unexpectedly: " + process.exitValue());
        }
    }

    @Override
    public void close() {
        if (!process.isAlive()) {
            return;
        }
        process.destroyForcibly();
        try {
            if (!process.waitFor(STOP_WAIT.toMillis(), TimeUnit.MILLISECONDS)) {
                throw new IllegalStateException("Consumer did not exit after force stop");
            }
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted waiting for consumer exit", interrupted);
        }
    }
}
