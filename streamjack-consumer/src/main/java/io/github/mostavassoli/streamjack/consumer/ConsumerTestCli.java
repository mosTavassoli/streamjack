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
                   java -jar streamjack-consumer-cli.jar explore <config.yaml> [output-folder] --disposable-kafka
                       [--commits <1-20>]
                   java -jar streamjack-consumer-cli.jar --help

            run: one timed stop/restart against a disposable Kafka cluster and a classic consumer group.
            With spec.outage, run also cuts the app off from its database before it stops it.
            explore: no time to choose. Runs the app without a kill, then kills it just before and just after each
            of its first commits (default 5), every time with a fresh Kafka, and repeats every problem three times.
            This takes many minutes. Also writes explore.json, and one folder for each trial.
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
            For explore: 0 nothing found, 1 problem found, 5 too little could be tested.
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
        if (!positional.isEmpty() && "explore".equals(positional.getFirst())) {
            return explore(positional, out, err);
        }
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
                    config.results() != null, evidence.results()).withOutage(evidence.outage());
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

    private static int explore(List<String> arguments, PrintStream out, PrintStream err) {
        final ConsumerConfig config;
        final Path artifacts;
        final int port;
        int commits = Explorer.DEFAULT_COMMITS;
        try {
            if (arguments.equals(List.of("explore", "--help"))) {
                out.print(HELP);
                return 0;
            }
            int option = arguments.indexOf("--commits");
            if (option >= 0) {
                String value = option + 1 < arguments.size() ? arguments.get(option + 1) : "";
                if (!value.matches("[0-9]{1,2}") || Integer.parseInt(value) < 1
                        || Integer.parseInt(value) > Explorer.MAX_COMMITS) {
                    throw new IllegalArgumentException("--commits must be a number from 1 to " + Explorer.MAX_COMMITS);
                }
                commits = Integer.parseInt(value);
                arguments.subList(option, option + 2).clear();
            }
            if (!arguments.remove(DISPOSABLE_KAFKA)) {
                throw new IllegalArgumentException("explore needs --disposable-kafka");
            }
            if (arguments.size() < 2 || arguments.size() > 3
                    || arguments.stream().anyMatch(argument -> argument.startsWith("--"))) {
                err.print(HELP);
                return 2;
            }
            config = ConsumerConfig.read(Path.of(arguments.get(1)));
            port = DisposableKafka.Address.parse(config.bootstrap()).port();
            if (config.action() != null) {
                throw new IllegalArgumentException("explore does not support spec.action yet");
            }
            if (config.outage() != null) {
                throw new IllegalArgumentException("explore does not support spec.outage yet: use run");
            }
            if (!config.stop().command().isEmpty()) {
                throw new IllegalArgumentException("explore does not support spec.stop.command: it must kill at once");
            }
            if (config.results() != null && config.reset() == null) {
                throw new IllegalArgumentException("explore runs many trials, so spec.results also needs spec.reset.command"
                        + " to remove the results of the trial before");
            }
            artifacts = (arguments.size() == 3 ? Path.of(arguments.get(2))
                    : Path.of("streamjack-results", UUID.randomUUID().toString())).toAbsolutePath().normalize();
            if (Files.exists(artifacts.resolve(Explorer.FILE))) {
                throw new IllegalArgumentException("Output folder already has an " + Explorer.FILE + ": " + artifacts);
            }
        } catch (IOException | IllegalArgumentException invalid) {
            err.println("Invalid ConsumerTest config or arguments: " + invalid.getMessage());
            return 2;
        }
        try {
            Files.createDirectories(artifacts);
            out.println("Exploring up to " + commits + " commits. Every trial starts a fresh Kafka, so this takes a while.");
            if (!config.schedule().equals(ConsumerConfig.DEFAULT_SCHEDULE)) {
                out.println("spec.schedule is not used: explore finds the kill moments itself.");
            }
            var report = new Explorer(artifacts, out, (folder, viaProxy, target) -> {
                var behind = viaProxy ? DisposableKafka.BehindProxy.onFreePorts(port) : null;
                var kafka = DisposableKafka.start(config, behind, out, err);
                try {
                    return behind == null ? CommitTrial.run(config, folder, CommitTrial.Route.DIRECT, null)
                            : CommitTrial.run(config.withBootstrap(behind.bootstrap()), folder,
                                    new CommitTrial.Route(port, behind.appPort()), target);
                } finally {
                    kafka.close();
                }
            }).run(commits);
            out.println();
            out.print(Explorer.text(report));
            out.println("Output folder: " + artifacts);
            return report.exitCode();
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

    /**
     * {@code results} is null without a result command, and when its results could not be read. {@code outage} is
     * null if none was planned.
     */
    record Evidence(History history, TimedStop.Timing timing, ResultCommand.Reading results,
                    TrialSummary.Outage outage) {
        Evidence(History history, TimedStop.Timing timing) {
            this(history, timing, null, null);
        }
    }
}
