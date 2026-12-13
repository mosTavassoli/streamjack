package io.github.mostavassoli.streamjack.consumer;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.mostavassoli.streamjack.core.history.History;
import java.io.IOException;
import java.io.PrintStream;
import java.nio.file.Files;
import java.nio.file.Path;

/** Strict config and artifact entry point for one disposable consumer trial. */
public final class ConsumerTestCli {
    private ConsumerTestCli() {
    }

    public static void main(String[] args) {
        System.exit(execute(args, System.out, System.err, config -> ConsumerDemo.run(config).evidence()));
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
            var evidence = collect.run(config);
            var summary = TrialSummary.from(evidence.history(), evidence.timing());
            var json = new ObjectMapper().writerWithDefaultPrettyPrinter();
            json.writeValue(artifacts.resolve("history.json").toFile(), evidence.history());
            json.writeValue(artifacts.resolve("summary.json").toFile(), summary);
            out.print(summary.text());
            return summary.status() == TrialSummary.Status.CLEAN ? 0 : 1;
        } catch (TrialPreflight.Rejected failure) {
            err.println("Consumer test preflight rejected: " + failure.getMessage());
            return 4;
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
        Evidence run(ConsumerConfig config) throws Exception;
    }

    record Evidence(History history, TimedStop.Timing timing) {
    }
}
