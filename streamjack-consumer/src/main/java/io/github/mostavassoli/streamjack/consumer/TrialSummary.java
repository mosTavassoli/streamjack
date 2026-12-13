package io.github.mostavassoli.streamjack.consumer;

import static io.github.mostavassoli.streamjack.core.history.HistoryEvent.Type.*;

import io.github.mostavassoli.streamjack.core.check.delivery.DeliveryChecks;
import io.github.mostavassoli.streamjack.core.history.History;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;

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

    String text() {
        var text = new StringBuilder("%s: %sdestination=%s, timing=%s, evidence=%s%n".formatted(
                status, status == Status.MISSED_WINDOW ? "diagnostic only: " : "",
                missingExpectedDestination.verdict(), acknowledgedBeforeCompletion.verdict(),
                completeness.status()));
        if (stopTiming != null) {
            text.append("Stop: planned=%s, actual=%s, snapshot age=%s%n".formatted(
                    millis(stopTiming.plannedStopDelayNanos()), millis(stopTiming.actualStopDelayNanos()),
                    millis(stopTiming.snapshotAgeNanos())));
        }
        if (!reasons.isEmpty()) {
            text.append("Reasons: ").append(reasons).append('\n');
        }
        if (!completeness.reasons().isEmpty()) {
            text.append("Evidence: ").append(completeness.reasons()).append('\n');
        }
        for (var input : inputs) {
            text.append("%s: output=%d, dlq=%d, settled=%s%s%n".formatted(input.recordId(), input.outputs(),
                    input.dlq(), input.settled(), input.reasons().isEmpty() ? "" : " " + input.reasons()));
        }
        return text.toString();
    }

    private static String millis(Long nanos) {
        return nanos == null ? "not observed" : "%.3f ms".formatted(nanos / 1_000_000.0);
    }
}
