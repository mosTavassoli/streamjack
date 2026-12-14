package io.github.mostavassoli.streamjack.consumer;

import static io.github.mostavassoli.streamjack.core.history.HistoryEvent.Type.*;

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
                    DeliveryChecks.Result acknowledgedBeforeCompletion) {
    enum Status { CLEAN, NOT_CLEAN, MISSED_WINDOW }

    enum Reason { DUPLICATE_OUTPUT, DUPLICATE_DLQ, BOTH_DESTINATIONS, UNSETTLED, MISSING_DESTINATION,
        PARTIAL_EVIDENCE, NO_INPUTS, MISSED_WINDOW }

    record Input(String recordId, boolean settled, int outputs, int dlq, boolean bothDestinations,
                 List<Reason> reasons) {
    }

    static TrialSummary from(History history) {
        return from(history, null);
    }

    static TrialSummary from(History history, TimedStop.Timing stopTiming) {
        var destination = DeliveryChecks.missingExpectedDestination(history);
        var timing = DeliveryChecks.acknowledgedBeforeCompletion(history);
        var unsettled = new HashSet<>(destination.unsettledRecordIds());
        var outputCounts = new HashMap<String, Integer>();
        var dlqCounts = new HashMap<String, Integer>();
        var produced = new LinkedHashSet<String>();
        for (var event : history.events()) {
            switch (event.type()) {
                case PRODUCED -> produced.add(event.recordId());
                case EFFECT_RECORDED -> outputCounts.merge(event.recordId(), 1, Integer::sum);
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
            boolean both = outputs > 0 && dlq > 0;
            boolean settled = !unsettled.contains(id);
            if (!settled) {
                inputReasons.add(Reason.UNSETTLED);
            }
            if (outputs > 1) {
                inputReasons.add(Reason.DUPLICATE_OUTPUT);
            }
            if (dlq > 1) {
                inputReasons.add(Reason.DUPLICATE_DLQ);
            }
            if (both) {
                inputReasons.add(Reason.BOTH_DESTINATIONS);
            }
            if (outputs == 0 && dlq == 0) {
                inputReasons.add(Reason.MISSING_DESTINATION);
            }
            reasons.addAll(inputReasons);
            inputs.add(new Input(id, settled, outputs, dlq, both, List.copyOf(inputReasons)));
        }
        Status status = missed ? Status.MISSED_WINDOW : reasons.isEmpty() ? Status.CLEAN : Status.NOT_CLEAN;
        return new TrialSummary(history.runId(), status, List.copyOf(reasons), history.completeness(),
                List.copyOf(inputs), stopTiming, destination, timing);
    }

    /** Plain-language report. The labels in summary.json stay unchanged; the last line repeats them. */
    String text() {
        boolean partial = completeness.status() == History.Status.PARTIAL;
        boolean missed = status == Status.MISSED_WINDOW;
        var text = new StringBuilder("Result: ").append(missed
                ? "NOT VERIFIED. The planned stop or recovery could not be confirmed."
                : partial ? "NOT VERIFIED. The evidence is incomplete."
                : status == Status.CLEAN
                        ? "CLEAN. Every test record was covered by a commit and seen once, in the output topic or the DLQ."
                        : "NOT CLEAN. At least one test record needs attention.").append('\n');
        text.append(partial
                ? "Evidence: PARTIAL. Details: " + completeness.reasons() + "\n"
                : "Evidence: complete. Committed offsets, the output topic and the DLQ were all read.\n");
        if (stopTiming != null && stopTiming.actualStopDelayNanos() != null && !inputs.isEmpty()) {
            text.append(String.format(Locale.ROOT, "Stop: initiated %.1f s after the last test record was written.%n",
                    stopTiming.actualStopDelayNanos() / 1_000_000_000.0));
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
        String counts = "output topic: %d, DLQ: %d".formatted(input.outputs(), input.dlq());
        if (input.outputs() == 0 && input.dlq() == 0) {
            return input.settled()
                    ? "POSSIBLE LOSS. A committed offset covered this record, but it was not seen in the output topic or the DLQ "
                            + "while streamjack watched after the restart."
                    : "NOT SETTLED. No committed offset covered this record; it may be read again.";
        }
        if (input.outputs() > 1 || input.dlq() > 1) {
            return "DUPLICATED. Seen %d times (%s).".formatted(input.outputs() + input.dlq(), counts);
        }
        if (input.bothDestinations()) {
            return "DUPLICATED. Seen twice, once in the output topic and once in the DLQ.";
        }
        String where = input.outputs() == 1 ? "the output topic" : "the DLQ";
        return input.settled()
                ? "OK. Committed and seen once, in " + where + "."
                : "NOT SETTLED. Seen once, in " + where + ", but no committed offset covered this record.";
    }

}
