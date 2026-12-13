package io.github.mostavassoli.streamjack.consumer;

import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Duration;

/** Test-only cross-platform graceful stop command; communicates with the bundled app, not the runner. */
public final class DemoStopCommand {
    private DemoStopCommand() {
    }

    public static void main(String[] args) throws Exception {
        var signal = Path.of(args[0]);
        var audit = Path.of(args[1]);
        Files.createFile(signal);
        long start = System.nanoTime();
        while (Files.exists(signal)) {
            if (System.nanoTime() - start > Duration.ofSeconds(8).toNanos()) {
                throw new IllegalStateException("Demo app did not acknowledge the stop request");
            }
            Thread.sleep(25);
        }
        Files.writeString(audit, "stopped\n", StandardOpenOption.CREATE, StandardOpenOption.APPEND);
    }
}
