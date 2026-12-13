package io.github.mostavassoli.streamjack.consumer;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.mostavassoli.streamjack.core.history.History;
import java.io.IOException;
import java.io.PrintStream;
import java.nio.file.Files;
import java.nio.file.Path;

/** Step-2 entry point; lifecycle still uses the fixed walking-skeleton milestones. */
public final class ConsumerTestCli {
    private ConsumerTestCli() {
    }

    public static void main(String[] args) {
        System.exit(execute(args, System.out, System.err, config -> ConsumerDemo.run(config).history()));
    }

    static int execute(String[] args, PrintStream out, PrintStream err, Collect collect) {
        if (args.length != 2) {
            err.println("Usage: ConsumerTestCli <consumer-test.yaml> <artifact-directory>");
            return 2;
        }
        final ConsumerConfig config;
        final Path artifacts;
        try {
            config = ConsumerConfig.read(Path.of(args[0]));
            artifacts = Path.of(args[1]);
        } catch (IOException | IllegalArgumentException invalid) {
            err.println("Invalid ConsumerTest config or arguments: " + invalid.getMessage());
            return 2;
        }
        try {
            Files.createDirectories(artifacts);
            var history = collect.run(config);
            var summary = TrialSummary.from(history);
            var json = new ObjectMapper().writerWithDefaultPrettyPrinter();
            json.writeValue(artifacts.resolve("history.json").toFile(), history);
            json.writeValue(artifacts.resolve("summary.json").toFile(), summary);
            out.print(summary.text());
            return summary.status() == TrialSummary.Status.CLEAN ? 0 : 1;
        } catch (Exception failed) {
            if (failed instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
            err.println("Consumer test could not finish: " + failed.getMessage());
            return 3;
        }
    }

    @FunctionalInterface
    interface Collect {
        History run(ConsumerConfig config) throws Exception;
    }
}
