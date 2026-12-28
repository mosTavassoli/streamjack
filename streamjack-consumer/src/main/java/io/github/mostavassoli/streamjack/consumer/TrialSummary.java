package io.github.mostavassoli.streamjack.consumer;

import static io.github.mostavassoli.streamjack.core.history.HistoryEvent.Type.*;

import com.fasterxml.jackson.annotation.JsonInclude;
import io.github.mostavassoli.streamjack.core.check.delivery.DeliveryChecks;
import io.github.mostavassoli.streamjack.core.history.History;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;

/** Summarizes an M6 history, in which destination events already represent distinct log positions. */
record TrialSummary(String runId, Status status, List<Reason> reasons, History.Completeness completeness,
                    List<Input> inputs, TimedStop.Timing stopTiming, DeliveryChecks.Result missingExpectedDestination,
                    DeliveryChecks.Result acknowledgedBeforeCompletion,
                    @JsonInclude(JsonInclude.Include.NON_NULL) ResultLines resultLines,
                    @JsonInclude(JsonInclude.Include.NON_NULL) Outage outage) {
    /** What the result command printed: lines that name a test record, and all others. */
    record ResultLines(int matched, int other) {
    }

    /** {@code droppedBytes} is what the app sent to the database during the outage. It never arrived. */
    record Outage(boolean started, long droppedBytes) {
    }

    enum Status { CLEAN, NOT_CLEAN, MISSED_WINDOW }

    enum Reason { DUPLICATE_OUTPUT, DUPLICATE_DLQ, BOTH_DESTINATIONS, UNSETTLED, MISSING_DESTINATION,
        PARTIAL_EVIDENCE, NO_INPUTS, MISSED_WINDOW, DUPLICATED_ACTION, MISSING_ACTION, DUPLICATE_RESULT }

    enum ActionVerdict { OK, DUPLICATED_ACTION, MISSING, INCONCLUSIVE }

    record ActionResult(int count, ActionVerdict verdict) {
    }

    record Input(String recordId, boolean settled, int outputs, int dlq, boolean bothDestinations,
                 List<Reason> reasons, @JsonInclude(JsonInclude.Include.NON_NULL) ActionResult action,
                 @JsonInclude(JsonInclude.Include.NON_NULL) Integer results) {
        Input(String recordId, boolean settled, int outputs, int dlq, boolean bothDestinations, List<Reason> reasons) {
            this(recordId, settled, outputs, dlq, bothDestinations, reasons, null, null);
        }

        Input(String recordId, boolean settled, int outputs, int dlq, boolean bothDestinations, List<Reason> reasons,
              ActionResult action) {
            this(recordId, settled, outputs, dlq, bothDestinations, reasons, action, null);
        }
    }

    static TrialSummary from(History history) {
        return from(history, null);
    }

    static TrialSummary from(History history, TimedStop.Timing stopTiming) {
        return from(history, stopTiming, false);
    }

    static TrialSummary from(History history, TimedStop.Timing stopTiming, boolean expectActions) {
        return from(history, stopTiming, expectActions, false, null);
    }

    /** With {@code expectResults}, each record is expected once in the results or in the DLQ. */
    static TrialSummary from(History history, TimedStop.Timing stopTiming, boolean expectActions, boolean expectResults,
                             ResultCommand.Reading reading) {
        var destination = DeliveryChecks.missingExpectedDestination(history);
        var timing = DeliveryChecks.acknowledgedBeforeCompletion(history);
        var unsettled = new HashSet<>(destination.unsettledRecordIds());
        var outputCounts = new HashMap<String, Integer>();
        var dlqCounts = new HashMap<String, Integer>();
        var actionCounts = new HashMap<String, Integer>();
        var resultCounts = new HashMap<String, Integer>();
        if (expectActions) {
            DeliveryChecks.effectCounts(history, ActionCounter.SOURCE).forEach(effect ->
                    actionCounts.put(effect.recordId(), effect.eventSequences().size()));
        }
        var produced = new LinkedHashSet<String>();
        for (var event : history.events()) {
            switch (event.type()) {
                case PRODUCED -> produced.add(event.recordId());
                case EFFECT_RECORDED -> {
                    if (ResultCommand.SOURCE.equals(event.source())) {
                        resultCounts.merge(event.recordId(), 1, Integer::sum);
                    } else if (!ActionCounter.SOURCE.equals(event.source())) {
                        outputCounts.merge(event.recordId(), 1, Integer::sum);
                    }
                }
                case DLQ_OBSERVED -> dlqCounts.merge(event.recordId(), 1, Integer::sum);
                default -> { }
            }
        }
        var reasons = new LinkedHashSet<Reason>();
        boolean missed = history.completeness().reasons().stream().anyMatch(reason -> reason.startsWith(TimedStop.MISSED_PREFIX));
        if (missed) {
            reasons.add(Reason.MISSED_WINDOW);
        }
        if (history.completeness().status() == History.Status.PARTIAL) {
            reasons.add(Reason.PARTIAL_EVIDENCE);
        }
        if (produced.isEmpty()) {
            reasons.add(Reason.NO_INPUTS);
        }
        var inputs = new ArrayList<Input>();
        for (String id : produced) {
            var inputReasons = new ArrayList<Reason>();
            int outputs = outputCounts.getOrDefault(id, 0);
            int dlq = dlqCounts.getOrDefault(id, 0);
            int results = resultCounts.getOrDefault(id, 0);
            boolean both = outputs + results > 0 && dlq > 0;
            boolean settled = !unsettled.contains(id);
            if (!settled) {
                inputReasons.add(Reason.UNSETTLED);
            }
            if (outputs > 1) {
                inputReasons.add(Reason.DUPLICATE_OUTPUT);
            }
            if (results > 1) {
                inputReasons.add(Reason.DUPLICATE_RESULT);
            }
            if (dlq > 1) {
                inputReasons.add(Reason.DUPLICATE_DLQ);
            }
            if (both) {
                inputReasons.add(Reason.BOTH_DESTINATIONS);
            }
            // Without a reading, nothing is known about the results. That must not look like a missing one.
            boolean unread = expectResults && reading == null;
            if (!expectActions && !unread && outputs + results == 0 && dlq == 0) {
                inputReasons.add(Reason.MISSING_DESTINATION);
            }
            ActionResult action = null;
            if (expectActions) {
                int count = actionCounts.getOrDefault(id, 0);
                var verdict = missed || !settled || history.completeness().status() == History.Status.PARTIAL
                        ? ActionVerdict.INCONCLUSIVE : count == 0 ? ActionVerdict.MISSING
                        : count == 1 ? ActionVerdict.OK : ActionVerdict.DUPLICATED_ACTION;
                if (verdict == ActionVerdict.MISSING) {
                    inputReasons.add(Reason.MISSING_ACTION);
                } else if (verdict == ActionVerdict.DUPLICATED_ACTION) {
                    inputReasons.add(Reason.DUPLICATED_ACTION);
                }
                action = new ActionResult(count, verdict);
            }
            reasons.addAll(inputReasons);
            inputs.add(new Input(id, settled, outputs, dlq, both, List.copyOf(inputReasons), action,
                    expectResults && !unread ? results : null));
        }
        Status status = missed ? Status.MISSED_WINDOW : reasons.isEmpty() ? Status.CLEAN : Status.NOT_CLEAN;
        return new TrialSummary(history.runId(), status, List.copyOf(reasons), history.completeness(),
                List.copyOf(inputs), stopTiming, destination, timing, reading == null ? null : new ResultLines(
                        reading.counts().values().stream().mapToInt(Integer::intValue).sum(), reading.otherLines()), null);
    }

    /** The stop time of a trial with an outage counts from the start of the outage. */
    TrialSummary withOutage(Outage seen) {
        return new TrialSummary(runId, status, reasons, completeness, inputs, stopTiming, missingExpectedDestination,
                acknowledgedBeforeCompletion, resultLines, seen);
    }

    /** Plain-language report. The labels in summary.json stay unchanged; the last line repeats them. */
    String text() {
        boolean partial = completeness.status() == History.Status.PARTIAL;
        boolean missed = status == Status.MISSED_WINDOW;
        boolean actions = inputs.stream().anyMatch(input -> input.action() != null);
        boolean results = inputs.stream().anyMatch(input -> input.results() != null);
        var text = new StringBuilder("Result: ").append(missed
                ? "NOT VERIFIED. The planned stop or recovery could not be confirmed."
                : partial ? "NOT VERIFIED. The evidence is incomplete."
                : status == Status.CLEAN
                        ? actions ? "CLEAN. Every test record was covered by a commit and recorded exactly one action."
                        : results ? "CLEAN. Every test record was covered by a commit and seen once, in the results or in a configured DLQ."
                        : "CLEAN. Every test record was covered by a commit and seen once, in the output topic or the DLQ."
                        : "NOT CLEAN. At least one test record needs attention.").append('\n');
        text.append(partial
                ? "Evidence: PARTIAL. Details: " + completeness.reasons() + "\n"
                : results ? "Evidence: complete. Committed offsets and the results were read, and the DLQ if one is set.\n"
                : "Evidence: complete. Committed offsets, the output topic and the DLQ"
                        + (actions ? " and the action log" : "") + " were all read.\n");
        if (stopTiming != null && stopTiming.actualStopDelayNanos() != null && !inputs.isEmpty()) {
            text.append(String.format(Locale.ROOT, "Stop: initiated %.1f s after %s.%n",
                    stopTiming.actualStopDelayNanos() / 1_000_000_000.0,
                    outage == null ? "the last test record was written" : "the outage started"));
        }
        if (outage != null && outage.started() && status != Status.MISSED_WINDOW) {
            text.append(String.format(Locale.ROOT, "Outage: nothing new was passed on to the database until the app was stopped."
                    + " %d byte(s) from the app were dropped."
                    + " What it sent before the outage can still have arrived later.%n", outage.droppedBytes()));
        }
        if (resultLines != null) {
            text.append("Results: %d line(s) named a test record, %d did not.%s%n".formatted(resultLines.matched(),
                    resultLines.other(), resultLines.matched() == 0
                            ? " Nothing matched, so check first that the command prints the record keys." : ""));
        }
        if (inputs.isEmpty()) {
            text.append("No test records were written, so nothing was checked.\n");
        } else if (partial || missed) {
            text.append("Record outcomes not verified; see summary.json for observed counts.\n");
        } else {
            text.append("Records:\n");
            for (var input : inputs) {
                text.append("  %s: %s%n".formatted(input.recordId(), describe(input)));
            }
        }
        if (partial || missed) {
            text.append("Technical: not verified, evidence=%s. Diagnostic details are in summary.json.%n"
                    .formatted(completeness.status()));
        } else {
            text.append("Technical: status=%s, destination=%s, timing=%s, evidence=%s%s%n".formatted(status,
                    missingExpectedDestination.verdict(), acknowledgedBeforeCompletion.verdict(),
                    completeness.status(), reasons.isEmpty() ? "" : ", reasons=" + reasons));
        }
        return text.toString();
    }

    /** One plain sentence per record. A covering commit with nothing observed is only a possible loss. */
    static String describe(Input input) {
        if (input.action() != null) {
            return "%s. Action recorded %d time(s); output topic: %d, DLQ: %d.%s".formatted(
                    input.action().verdict().name().replace('_', ' '), input.action().count(), input.outputs(),
                    input.dlq(), input.reasons().stream().anyMatch(reason -> reason == Reason.DUPLICATE_OUTPUT
                            || reason == Reason.DUPLICATE_DLQ || reason == Reason.BOTH_DESTINATIONS)
                            ? " Kafka destination anomaly." : "");
        }
        // A trial uses either an output topic or a result command, never both.
        boolean command = input.results() != null;
        int stored = command ? input.results() : input.outputs();
        String place = command ? "the results" : "the output topic";
        String counts = "%s: %d, DLQ: %d".formatted(command ? "results" : "output topic", stored, input.dlq());
        if (stored == 0 && input.dlq() == 0) {
            return input.settled()
                    ? "POSSIBLE LOSS. A committed offset covered this record, but it was not seen in " + place + (command ? " or a configured DLQ " : " or the DLQ ")
                            + "while streamjack watched after the restart."
                    : "NOT SETTLED. No committed offset covered this record; it may be read again.";
        }
        if (stored > 1 || input.dlq() > 1) {
            return "DUPLICATED. Seen %d times (%s).".formatted(stored + input.dlq(), counts);
        }
        if (input.bothDestinations()) {
            return "DUPLICATED. Seen twice, once in " + place + " and once in the DLQ.";
        }
        String where = stored == 1 ? place : "the DLQ";
        return input.settled()
                ? "OK. Committed and seen once, in " + where + "."
                : "NOT SETTLED. Seen once, in " + where + ", but no committed offset covered this record.";
    }

}
