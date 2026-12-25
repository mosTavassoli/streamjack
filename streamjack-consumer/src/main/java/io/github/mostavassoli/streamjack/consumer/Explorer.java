package io.github.mostavassoli.streamjack.consumer;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.mostavassoli.streamjack.consumer.CommitTrial.Outcome;
import io.github.mostavassoli.streamjack.consumer.CommitTrial.Status;
import java.io.IOException;
import java.io.PrintStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.stream.Collectors;

/** Kills the app on both sides of its first commits, each in a trial of its own, and repeats every problem. */
final class Explorer {
    static final String FILE = "explore.json";
    static final int DEFAULT_COMMITS = 5;
    static final int MAX_COMMITS = 20;
    private static final int REPEATS = 3;

    @FunctionalInterface
    interface Trials {
        /** {@code target} is null for a trial without a kill. */
        Outcome run(Path folder, boolean viaProxy, CommitProxy.Target target) throws Exception;
    }

    /** {@code suspected}: records that look lost in a trial that does not count, only because later ones were not finished. */
    @JsonInclude(JsonInclude.Include.NON_NULL)
    record Trial(String folder, String moment, Long plannedOffset, Status status, List<String> reasons,
                 CommitTrial.Kill kill, List<String> lost, List<String> repeated, List<String> suspected) {
        boolean problem() {
            return status == Status.COUNTED && !(lost.isEmpty() && repeated.isEmpty());
        }

        /** The side and the commit that was really hit: trials that planned different commits can meet the same one. */
        String hit() {
            return moment.split(" ")[0] + " " + (kill == null ? plannedOffset : (Long) kill.commitOffset());
        }
    }

    enum Result { NOTHING_FOUND, PROBLEM_FOUND, NOT_VERIFIED }

    record Report(Result result, String message, List<Trial> trials) {
        int exitCode() {
            return switch (result) {
                case NOTHING_FOUND -> 0;
                case PROBLEM_FOUND -> 1;
                case NOT_VERIFIED -> 5;
            };
        }
    }

    private final Path artifacts;
    private final PrintStream out;
    private final Trials runner;
    private final List<Trial> trials = new ArrayList<>();

    Explorer(Path artifacts, PrintStream out, Trials runner) {
        this.artifacts = artifacts;
        this.out = out;
        this.runner = runner;
    }

    Report run(int commits) throws Exception {
        for (boolean viaProxy : new boolean[] {false, true}) {
            // With and without the proxy, so that a mistake in the proxy cannot look like one in the app.
            var outcome = trial(viaProxy ? "no kill, commits watched" : "no kill", viaProxy, null);
            var trial = trials.getLast();
            if (trial.status() != Status.COUNTED) {
                return report(Result.NOT_VERIFIED, "The app could not be checked without a kill: " + trial.reasons());
            }
            if (trial.problem() && viaProxy) {
                return report(Result.NOT_VERIFIED, "The app was right without the commit proxy but not with it, so this "
                        + "says nothing certain about the app, and no kill was tried.");
            }
            if (trial.problem()) {
                return report(Result.PROBLEM_FOUND, "Records were already lost or repeated without a kill, so no kill was tried.");
            }
            if (viaProxy) {
                return explore(advances(outcome.commits(), commits));
            }
        }
        throw new IllegalStateException();
    }

    private Report explore(List<Long> offsets) throws Exception {
        if (offsets.isEmpty()) {
            return report(Result.NOT_VERIFIED, "The app made no commit, so nothing was tested.");
        }
        int kills = 0;
        var tested = new HashSet<String>();
        // What the first trial of each moment met. Its repeats can meet other commits, but are still the same moment.
        var met = new HashMap<String, String>();
        for (int commit = 0; commit < offsets.size(); commit++) {
            for (boolean before : new boolean[] {true, false}) {
                var target = new CommitProxy.Target(before, offsets.get(commit));
                String moment = (before ? "before" : "after") + " commit " + (commit + 1);
                trial(moment, true, target);
                kills++;
                var first = trials.getLast();
                met.put(moment, first.hit());
                if (first.status() == Status.COUNTED) {
                    tested.add(first.hit());
                }
                if (first.problem() || first.suspected() != null) {
                    for (int repeat = 0; repeat < REPEATS; repeat++) {
                        trial(moment, true, target);
                    }
                }
            }
        }
        long problems = trials.stream().filter(Trial::problem).map(trial -> met.get(trial.moment())).distinct().count();
        String coverage = "%d of %d kill moments could be tested.".formatted(tested.size(), kills);
        boolean suspected = trials.stream().anyMatch(trial -> trial.suspected() != null);
        if (problems > 0) {
            long losses = trials.stream().filter(trial -> !trial.lost().isEmpty())
                    .map(trial -> met.get(trial.moment())).distinct().count();
            return report(Result.PROBLEM_FOUND, (losses > 0
                    ? "%d of %d kill moments possibly lost a record. ".formatted(losses, kills)
                    : "%d of %d kill moments repeated a record, and none %slost one. Most Kafka apps repeat work after a crash. "
                            .formatted(problems, kills, suspected ? "certainly " : "") + "It is a bug if yours must not. ")
                    + (suspected ? "A record looks lost in a trial that does not count. " : "") + coverage);
        }
        if (suspected) {
            return report(Result.NOT_VERIFIED, "A record looks lost, but only in trials that do not count, because the app did "
                    + "not finish the later records. Try a longer spec.timeouts.recoverySeconds. " + coverage);
        }
        // The same limit as in the experiments: fewer say too little about the app.
        return 4 * tested.size() >= 3 * kills ? report(Result.NOTHING_FOUND, "Nothing was lost or repeated. " + coverage)
                : report(Result.NOT_VERIFIED, "Nothing was lost or repeated, but too little was tested. " + coverage);
    }

    /** The first commits that moved the offset forward. */
    static List<Long> advances(List<Long> commits, int limit) {
        var advances = new ArrayList<Long>();
        long highest = 0;
        for (long offset : commits) {
            if (offset > highest && advances.size() < limit) {
                highest = offset;
                advances.add(offset);
            }
        }
        return advances;
    }

    /** Null if a trial with a kill was rejected before the app started. It is listed, and the others still run. */
    private Outcome trial(String moment, boolean viaProxy, CommitProxy.Target target) throws Exception {
        String name = "%02d-%s".formatted(trials.size() + 1, moment.replaceAll("[^a-z0-9]+", "-"));
        var folder = Files.createDirectories(artifacts.resolve(name));
        Long planned = target == null ? null : target.offset();
        final Outcome outcome;
        try {
            outcome = runner.run(folder, viaProxy, target);
        } catch (Exception failed) {
            add(new Trial(name, moment, planned, Status.INCOMPLETE, List.of("The trial could not run: "
                    + (failed.getMessage() == null ? failed : failed.getMessage())), null, List.of(), List.of(), null));
            if (target != null && failed instanceof TrialPreflight.Rejected) {
                return null;
            }
            throw failed;
        }
        CommitTrial.write(outcome, folder);
        var lost = keys(outcome, input -> input.settled() && count(input) == 0);
        var repeated = keys(outcome, input -> count(input) > 1);
        boolean counted = outcome.status() == Status.COUNTED;
        boolean suspected = target != null && outcome.status() == Status.INCOMPLETE && !lost.isEmpty()
                && outcome.reasons().equals(List.of(ConsumerDemo.TAIL_OPEN));
        add(new Trial(name, moment, planned, outcome.status(), outcome.reasons(), outcome.kill(),
                counted ? lost : List.of(), counted ? repeated : List.of(), suspected ? lost : null));
        return outcome;
    }

    private void add(Trial trial) throws IOException {
        trials.add(trial);
        save(null);
        out.println(line(trial));
    }

    private static int count(TrialSummary.Input input) {
        return input.outputs() + input.dlq() + (input.results() == null ? 0 : input.results());
    }

    private static List<String> keys(Outcome outcome, java.util.function.Predicate<TrialSummary.Input> wanted) {
        return outcome.summary().inputs().stream().filter(wanted).map(TrialSummary.Input::recordId).toList();
    }

    private static String line(Trial trial) {
        String result = trial.status() != Status.COUNTED ? "NOT COUNTED: " + String.join("; ", trial.reasons())
                        + (trial.suspected() == null ? "" : ". Looks lost: " + shorten(trial.suspected()))
                : !trial.problem() ? "ok"
                : (trial.lost().isEmpty() ? "" : "possibly lost: " + shorten(trial.lost()) + " ")
                        + (trial.repeated().isEmpty() ? "" : "repeated: " + shorten(trial.repeated()));
        boolean other = trial.kill() != null && trial.kill().commitOffset() != trial.plannedOffset();
        return "  " + trial.folder() + ": " + result.strip() + (other ? " (at the commit of offset "
                + trial.kill().commitOffset() + ", planned " + trial.plannedOffset() + ")" : "");
    }

    private static String shorten(List<String> keys) {
        return String.join(", ", keys.subList(0, Math.min(5, keys.size())))
                + (keys.size() > 5 ? " and " + (keys.size() - 5) + " more" : "");
    }

    private Report report(Result result, String message) throws IOException {
        var report = new Report(result, message, List.copyOf(trials));
        save(report);
        return report;
    }

    /** After every trial, so that a stopped exploration still leaves its evidence. */
    private void save(Report report) throws IOException {
        var content = new LinkedHashMap<String, Object>();
        content.put("apiVersion", "streamjack.dev/explore/v1alpha1");
        content.put("result", report == null ? "UNFINISHED" : report.result());
        if (report != null) {
            content.put("message", report.message());
        }
        content.put("trials", trials);
        new ObjectMapper().writerWithDefaultPrettyPrinter().writeValue(artifacts.resolve(FILE).toFile(), content);
    }

    static String text(Report report) {
        var text = new StringBuilder();
        var moments = report.trials().stream().filter(trial -> trial.plannedOffset() != null)
                .collect(Collectors.groupingBy(Trial::moment, LinkedHashMap::new, Collectors.toList()));
        if (!moments.isEmpty()) {
            text.append("%-18s %-8s %-34s %s%n".formatted("Kill moment", "Counted", "Possibly lost", "Repeated"));
            moments.forEach((moment, all) -> {
                var counted = all.stream().filter(trial -> trial.status() == Status.COUNTED).toList();
                text.append("%-18s %-8s %-34s %s%n".formatted(moment, counted.size() + "/" + all.size(),
                        tally(counted.stream().map(Trial::lost).toList()),
                        tally(counted.stream().map(Trial::repeated).toList())));
            });
        }
        return text.append("Result: ").append(switch (report.result()) {
            case NOTHING_FOUND -> "NOTHING FOUND. ";
            case PROBLEM_FOUND -> "PROBLEM FOUND. ";
            case NOT_VERIFIED -> "NOT VERIFIED. ";
        }).append(report.message()).append(System.lineSeparator()).toString();
    }

    /** Which records had the problem, and in how many of the counted trials. */
    private static String tally(List<List<String>> trials) {
        Map<String, Integer> times = new TreeMap<>();
        trials.forEach(keys -> keys.forEach(key -> times.merge(key, 1, Integer::sum)));
        return times.isEmpty() ? "-" : shorten(times.entrySet().stream()
                .map(entry -> entry.getKey() + " (" + entry.getValue() + "x)").toList());
    }
}
