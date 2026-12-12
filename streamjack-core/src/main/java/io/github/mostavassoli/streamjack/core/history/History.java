package io.github.mostavassoli.streamjack.core.history;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

public record History(String apiVersion, String runId, Completeness completeness, List<HistoryEvent> events) {

    public static final String API_VERSION = "streamjack.dev/history/v1alpha1";

    public History {
        if (!API_VERSION.equals(apiVersion)) {
            throw new IllegalArgumentException("apiVersion must be " + API_VERSION);
        }
        HistoryEvent.requireText(runId, "runId");
        if (completeness == null) {
            throw new IllegalArgumentException("completeness is required");
        }
        if (events == null) {
            throw new IllegalArgumentException("events is required");
        }
        Map<String, Long> lastNanos = new HashMap<>();
        for (int i = 0; i < events.size(); i++) {
            HistoryEvent event = events.get(i);
            if (event == null) {
                throw new IllegalArgumentException("events[" + i + "] must not be null");
            }
            if (i > 0 && event.sequence() <= events.get(i - 1).sequence()) {
                throw new IllegalArgumentException("events[" + i + "].sequence must be strictly increasing");
            }
            if (event.monotonicNanos() != null) {
                Long previous = lastNanos.put(event.source(), event.monotonicNanos());
                if (previous != null && previous > event.monotonicNanos()) {
                    throw new IllegalArgumentException(
                            "events[" + i + "].monotonicNanos contradicts sequence order for source " + event.source());
                }
            }
        }
        events = List.copyOf(events);
    }

    public enum Status { COMPLETE, PARTIAL }

    public record Completeness(Status status, List<String> reasons) {

        public Completeness {
            if (status == null || reasons == null) {
                throw new IllegalArgumentException("completeness.status and completeness.reasons are required");
            }
            if ((status == Status.PARTIAL) != !reasons.isEmpty()) {
                throw new IllegalArgumentException("completeness.reasons must be nonempty only for PARTIAL");
            }
            for (String reason : reasons) {
                HistoryEvent.requireText(reason, "completeness.reasons entry");
            }
            reasons = List.copyOf(reasons);
        }
    }
}
