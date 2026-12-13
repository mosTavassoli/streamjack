package io.github.mostavassoli.streamjack.lossfuzzer;

import static io.github.mostavassoli.streamjack.core.history.HistoryEvent.Type.*;

import io.github.mostavassoli.streamjack.core.history.History;
import io.github.mostavassoli.streamjack.core.history.HistoryEvent;
import io.github.mostavassoli.streamjack.core.history.HistoryEvent.Coordinates;
import io.github.mostavassoli.streamjack.core.history.HistoryEvent.Type;
import io.github.mostavassoli.streamjack.core.history.HistoryReader;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** Joins process-local observations to the original Kafka positions, preserving each process's order. */
final class LossHistory {
    static final String BEFORE = "before-kill";
    static final String AFTER = "after-restart";

    private final String runId;
    private final String group;
    private final String retryGroup;
    private final String retryTopic;
    private final Map<String, Coordinates> originals;
    private final List<HistoryEvent> events = new ArrayList<>();
    private final List<String> reasons;
    private final Map<String, Integer> attempts = new HashMap<>();
    private final Set<Coordinates> delivered = new HashSet<>();

    LossHistory(String runId, String group, String retryGroup, String retryTopic, Map<String, Coordinates> originals,
            List<String> reasons) {
        this.runId = runId;
        this.group = group;
        this.retryGroup = retryGroup;
        this.retryTopic = retryTopic;
        this.originals = originals;
        this.reasons = reasons;
        originals.forEach((id, position) -> add(PRODUCED, id, "test-producer", BEFORE, position, null));
    }

    void readProcess(Path file, String phase, String log) throws IOException {
        if (log.contains("Delivery history write failed")) {
            reasons.add(phase + ": consumer reported a history write error");
        }
        String text = Files.readString(file);
        if (!text.isEmpty() && !text.endsWith("\n")) {
            reasons.add(phase + ": incomplete final process event");
            text = text.substring(0, text.lastIndexOf('\n') + 1);
        }
        String localHistory = """
                {"apiVersion":"%s","runId":"process","completeness":{"status":"COMPLETE","reasons":[]},"events":[%s]}
                """.formatted(History.API_VERSION, String.join(",", text.lines().toList()));
        History local;
        try {
            local = new HistoryReader().read(new ByteArrayInputStream(localHistory.getBytes(StandardCharsets.UTF_8)),
                    file.toString());
        } catch (HistoryReader.HistoryException e) {
            reasons.add(phase + ": invalid process history: " + e.getMessage());
            return;
        }
        Map<Coordinates, Integer> activeAttempts = new HashMap<>();
        int localSequence = 0;
        for (HistoryEvent event : local.events()) {
            if (event.sequence() != ++localSequence) {
                reasons.add(phase + ": missing process events before sequence " + event.sequence());
                localSequence = event.sequence();
            }
            var original = originals.get(event.recordId());
            var retry = event.retryCoordinates();
            var position = retry == null ? event.coordinates() : retry;
            boolean knownPosition = original != null && (retry == null ? original.equals(position)
                    : event.coordinates() == null && retryTopic.equals(retry.topic()) && retry.partition() == 0);
            if (!knownPosition || !event.source().equals("consumer-" + phase)
                    || (event.type() != HANDLER_STARTED && event.type() != HANDLER_FINISHED
                        && event.type() != EFFECT_RECORDED)) {
                reasons.add(phase + ": unexpected process event " + event.sequence());
                continue;
            }
            String deliveryGroup = retry == null ? group : retryGroup;
            boolean repeated = false;
            if (event.type() == HANDLER_STARTED) {
                activeAttempts.put(position, attempts.merge(event.recordId(), 1, Integer::sum));
                repeated = !delivered.add(position);
            }
            Integer attempt = activeAttempts.get(position);
            if (attempt == null) {
                reasons.add(phase + ": process event without a handler start " + event.sequence());
                continue;
            }
            if (repeated) {
                appendProcess(REDELIVERED, event, original, deliveryGroup, attempt, phase);
            }
            appendProcess(event.type(), event, original, deliveryGroup, attempt, phase);
        }
    }

    private void appendProcess(Type type, HistoryEvent event, Coordinates original, String deliveryGroup, int attempt,
            String phase) {
        events.add(new HistoryEvent(events.size() + 1, type, event.recordId(), event.source(), original.topic(),
                original.partition(), original.offset(), event.retryCoordinates(), deliveryGroup, attempt,
                event.monotonicNanos(), phase, event.outcome(), null));
    }

    void commits(Map<String, Long> offsets, String phase) {
        String originalTopic = originals.values().iterator().next().topic();
        if (offsets.get("main") != null) {
            add(OFFSET_COMMITTED, null, "kafka-observer", phase,
                    new Coordinates(originalTopic, 0, offsets.get("main")), group);
        }
        if (offsets.get("retry") != null) {
            add(OFFSET_COMMITTED, null, "kafka-observer", phase,
                    new Coordinates(retryTopic, 0, offsets.get("retry")), retryGroup);
        }
    }

    void transition(Type type, String phase) {
        var interrupted = events.stream()
                .filter(e -> e.type() == HANDLER_STARTED && BEFORE.equals(e.phase()))
                .filter(start -> events.stream().noneMatch(finish -> finish.type() == HANDLER_FINISHED
                        && start.recordId().equals(finish.recordId()) && start.attempt().equals(finish.attempt())))
                .toList();
        interrupted.forEach(start -> add(type, start.recordId(), "test-runner", phase, start.coordinates(), null));
    }

    void deadLetter(String id) {
        Coordinates original = originals.get(id);
        if (original == null) {
            reasons.add("DLQ scan saw an unexpected record key");
            return;
        }
        // The key identifies the logical input, but the scan alone cannot identify the publishing attempt or group.
        add(DLQ_OBSERVED, id, "kafka-observer", "dlq-scan", original, null);
    }

    private void add(Type type, String id, String source, String phase, Coordinates coords, String eventGroup) {
        events.add(new HistoryEvent(events.size() + 1, type, id, source, coords.topic(), coords.partition(),
                coords.offset(), null, eventGroup, null, null, phase, null, null));
    }

    History history() {
        return new History(History.API_VERSION, runId,
                new History.Completeness(reasons.isEmpty() ? History.Status.COMPLETE : History.Status.PARTIAL, reasons),
                events);
    }
}
