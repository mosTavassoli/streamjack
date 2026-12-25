package io.github.mostavassoli.streamjack.consumer;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.mostavassoli.streamjack.core.history.History;
import java.io.IOException;
import java.io.PrintStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

/** Strict config and artifact entry point for one disposable consumer trial. */
public final class ConsumerTestCli {
    private static final String DISPOSABLE_KAFKA = "--disposable-kafka";
    private static final String HELP = """
            Usage: java -jar streamjack-consumer-cli.jar run <config.yaml> [output-folder] [--disposable-kafka]
                   java -jar streamjack-consumer-cli.jar --help

            Run one timed stop/restart against a disposable Kafka cluster and a classic consumer group.
            Only run config files you trust: they launch local commands.
            Topics must be pre-created, unless you pass --disposable-kafka. It needs Docker 28.3.3 or
            later and spec.bootstrap set to 127.0.0.1:<port>. It starts a fresh Kafka container on that port, creates
            the configured topics, and removes the container after the trial.
            Writes history.json, summary.json and app.log (your app's own output) to the output folder
            (default: streamjack-results/<id>). Action trials also write actions.jsonl.
            Trials with spec.results also write results.log (what your result command printed as errors).

            Exit codes:
              0  CLEAN or help
              1  NOT_CLEAN with complete evidence
              2  Invalid config or arguments
              3  Runtime failure
              4  Preflight rejected
              5  MISSED_WINDOW or PARTIAL evidence
            """;

    private ConsumerTestCli() {
    }

    public static void main(String[] args) {
        System.exit(execute(args, System.out, System.err, (config, appLog) -> ConsumerDemo.run(config, appLog).evidence()));
    }

    static int execute(String[] args, PrintStream out, PrintStream err, Collect collect) {
        return execute(args, out, err, collect, DisposableKafka::start);
    }

    static int execute(String[] arguments, PrintStream out, PrintStream err, Collect collect, StartKafka startKafka) {
        var positional = new ArrayList<>(List.of(arguments));
        boolean disposable = positional.remove(DISPOSABLE_KAFKA);
        String[] args = positional.toArray(String[]::new);
        if ((args.length == 1 && "--help".equals(args[0]))
                || (args.length == 2 && "run".equals(args[0]) && "--help".equals(args[1]))) {
            out.print(HELP);
            return 0;
        }
        if ((args.length != 2 && args.length != 3) || !"run".equals(args[0])
                || positional.stream().anyMatch(argument -> argument.startsWith("--"))) {
            err.print(HELP);
            return 2;
        }
        final ConsumerConfig config;
        final Path artifacts;
        try {
            config = ConsumerConfig.read(Path.of(args[1]));
            if (disposable) {
                DisposableKafka.Address.parse(config.bootstrap());
            }
            artifacts = (args.length == 3 ? Path.of(args[2]) : Path.of("streamjack-results", UUID.randomUUID().toString()))
                    .toAbsolutePath().normalize();
        } catch (IOException | IllegalArgumentException invalid) {
            err.println("Invalid ConsumerTest config or arguments: " + invalid.getMessage());
            return 2;
        }
        try {
            Files.createDirectories(artifacts);
            var appLog = artifacts.resolve("app.log");
            final Evidence evidence;
            if (disposable) {
                try (var kafka = startKafka.start(config, out, err)) {
                    out.println("Kafka: " + kafka.description());
                    evidence = collect.run(config, appLog);
                }
            } else {
                evidence = collect.run(config, appLog);
            }
            var summary = TrialSummary.from(evidence.history(), evidence.timing(), config.action() != null,
                    config.results() != null, evidence.results());
            var json = new ObjectMapper().writerWithDefaultPrettyPrinter();
            json.writeValue(artifacts.resolve("history.json").toFile(), evidence.history());
            json.writeValue(artifacts.resolve("summary.json").toFile(), summary);
            out.print(summary.text());
            out.println("Output folder: " + artifacts);
            if (Files.exists(appLog)) {
                out.println("App stdout and stderr: " + appLog);
            }
            if (summary.status() == TrialSummary.Status.MISSED_WINDOW
                    || summary.completeness().status() == History.Status.PARTIAL) {
                return 5;
            }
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
        /** Runs one trial; the app's stdout and stderr go to {@code appLog}. */
        Evidence run(ConsumerConfig config, Path appLog) throws Exception;
    }

    @FunctionalInterface
    interface StartKafka {
        Kafka start(ConsumerConfig config, PrintStream out, PrintStream err) throws Exception;
    }

    /** A broker owned by one trial. Closing it reports problems but never replaces the trial's result. */
    interface Kafka extends AutoCloseable {
        String description();

        @Override
        void close();
    }

    /** {@code results} is null without a result command, and when its results could not be read. */
    record Evidence(History history, TimedStop.Timing timing, ResultCommand.Reading results) {
        Evidence(History history, TimedStop.Timing timing) {
            this(history, timing, null);
        }
    }
}
