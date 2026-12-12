package io.github.mostavassoli.streamjack.core.check.delivery;

import io.github.mostavassoli.streamjack.core.history.History;
import io.github.mostavassoli.streamjack.core.history.HistoryEvent;
import io.github.mostavassoli.streamjack.core.history.HistoryEvent.Coordinates;
import java.util.ArrayList;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

import static io.github.mostavassoli.streamjack.core.history.HistoryEvent.Type.*;

public final class DeliveryChecks {

    private DeliveryChecks() {
    }

    public static Result missingExpectedDestination(History history) {
        return evaluate(history, false);
    }

    public static Result acknowledgedBeforeCompletion(History history) {
        return evaluate(history, true);
    }

    /** Observed effect counts, including single effects, in order of first effect. */
    public static List<EffectCount> effectCounts(History history) {
        Map<String, List<Integer>> effects = new LinkedHashMap<>();
        for (HistoryEvent event : history.events()) {
            if (event.type() == EFFECT_RECORDED) {
                effects.computeIfAbsent(event.recordId(), ignored -> new ArrayList<>()).add(event.sequence());
            }
        }
        return effects.entrySet().stream().map(entry -> new EffectCount(entry.getKey(), entry.getValue())).toList();
    }

    private static Result evaluate(History history, boolean timing) {
        boolean partial = history.completeness().status() == History.Status.PARTIAL;
        Index index = new Index(history);
        List<RecordResult> records = new ArrayList<>();
        List<String> unsettledRecordIds = new ArrayList<>();
        for (var entry : index.records.entrySet()) {
            List<HistoryEvent> events = entry.getValue();
            Map<Integer, Coverage> covered = index.coverage(events);
            if (covered.isEmpty()) {
                unsettledRecordIds.add(entry.getKey());
                continue;
            }
            TreeMap<Integer, HistoryEvent> evidence = new TreeMap<>();
            Verdict verdict = Verdict.PASS;
            for (Coverage coverage : covered.values()) {
                evidence.put(coverage.ack.sequence(), coverage.ack);
                coverage.positions.forEach(event -> evidence.put(event.sequence(), event));
                Verdict one = timing
                        ? completionOrder(coverage, events, partial, evidence)
                        : destination(coverage.ack, events, partial, evidence);
                verdict = stronger(verdict, one);
            }
            String message = switch (verdict) {
                case PASS -> timing ? "completion observed before acknowledgement" : "destination or recovery observed";
                case FAIL -> timing ? "acknowledged before completion" : "lost: settled without destination or recovery";
                case INCONCLUSIVE -> timing ? "insufficient completion or ordering evidence"
                        : "insufficient destination or recovery evidence";
            };
            records.add(new RecordResult(entry.getKey(), verdict, List.copyOf(evidence.keySet()), message));
        }
        return Result.of(records, unsettledRecordIds, history.completeness());
    }

    private static Verdict destination(HistoryEvent ack, List<HistoryEvent> events, boolean partial,
                                       Map<Integer, HistoryEvent> evidence) {
        boolean reached = false;
        boolean unorderedRecovery = false;
        for (HistoryEvent event : events) {
            if (event.type() == EFFECT_RECORDED || event.type() == DLQ_OBSERVED) {
                evidence.put(event.sequence(), event);
                reached = true;
            } else if (event.type() == REDELIVERED) {
                evidence.put(event.sequence(), event);
                if (!sameSource(ack, event)) {
                    unorderedRecovery = true;
                } else if (compareLocal(ack, event) < 0) {
                    reached = true;
                }
            }
        }
        return reached ? Verdict.PASS : partial || unorderedRecovery ? Verdict.INCONCLUSIVE : Verdict.FAIL;
    }

    private static Verdict completionOrder(Coverage coverage, List<HistoryEvent> events, boolean partial,
                                           Map<Integer, HistoryEvent> evidence) {
        boolean before = false;
        boolean after = false;
        boolean unordered = false;
        for (HistoryEvent event : events) {
            if ((event.type() != HANDLER_FINISHED && event.type() != EFFECT_RECORDED)
                    || !coverage.matchesCompletion(event)) {
                continue;
            }
            evidence.put(event.sequence(), event);
            if (!sameSource(coverage.ack, event)) {
                unordered = true;
            } else if (compareLocal(event, coverage.ack) < 0) {
                before = true;
            } else {
                after = true;
            }
        }
        if (before) {
            return Verdict.PASS;
        }
        // An unobserved (or unorderable) completion could have been earlier.
        return after && !unordered && !partial ? Verdict.FAIL : Verdict.INCONCLUSIVE;
    }

    private static boolean sameSource(HistoryEvent first, HistoryEvent second) {
        return first.source().equals(second.source());
    }

    private static int compareLocal(HistoryEvent first, HistoryEvent second) {
        if (first.monotonicNanos() != null && second.monotonicNanos() != null) {
            int nanos = Long.compare(first.monotonicNanos(), second.monotonicNanos());
            if (nanos != 0) {
                return nanos;
            }
        }
        return Integer.compare(first.sequence(), second.sequence());
    }

    private static boolean compatible(Object first, Object second) {
        return first == null || second == null || first.equals(second);
    }

    private static Coordinates deliveryCoordinates(HistoryEvent event) {
        return event.retryCoordinates() == null ? event.coordinates() : event.retryCoordinates();
    }

    private static boolean locatesRecord(HistoryEvent event) {
        return switch (event.type()) {
            case PRODUCED, HANDLER_STARTED, HANDLER_FINISHED, EFFECT_RECORDED, REDELIVERED -> true;
            default -> false;
        };
    }

    private static Verdict stronger(Verdict first, Verdict second) {
        if (first == Verdict.FAIL || second == Verdict.FAIL) {
            return Verdict.FAIL;
        }
        return first == Verdict.INCONCLUSIVE || second == Verdict.INCONCLUSIVE ? Verdict.INCONCLUSIVE : Verdict.PASS;
    }

    private record Partition(String topic, int partition) {
        private Partition(Coordinates coordinates) {
            this(coordinates.topic(), coordinates.partition());
        }
    }

    private record Coverage(HistoryEvent ack, List<HistoryEvent> positions) {
        private boolean matchesCompletion(HistoryEvent event) {
            if (!compatible(ack.group(), event.group()) || !compatible(ack.attempt(), event.attempt())) {
                return false;
            }
            if (ack.type() == SHARE_ACK) {
                return compatible(deliveryCoordinates(ack), deliveryCoordinates(event));
            }
            return positions.stream().anyMatch(position -> compatible(position.attempt(), event.attempt())
                    && compatible(deliveryCoordinates(position), deliveryCoordinates(event)));
        }
    }

    private static final class Index {
        private final Map<String, List<HistoryEvent>> records = new LinkedHashMap<>();
        private final Map<Partition, List<HistoryEvent>> commits = new HashMap<>();

        private Index(History history) {
            for (HistoryEvent event : history.events()) {
                if (event.type() == OFFSET_COMMITTED) {
                    commits.computeIfAbsent(new Partition(event.coordinates()), ignored -> new ArrayList<>()).add(event);
                } else {
                    records.computeIfAbsent(event.recordId(), ignored -> new ArrayList<>()).add(event);
                }
            }
        }

        private Map<Integer, Coverage> coverage(List<HistoryEvent> events) {
            Map<Integer, Coverage> covered = new TreeMap<>();
            for (HistoryEvent event : events) {
                if (event.type() == SHARE_ACK && switch (event.ackType()) {
                    case ACCEPT, REJECT -> true;
                    case RELEASE, RENEW -> false;
                }) {
                    covered.put(event.sequence(), new Coverage(event, List.of()));
                }
                Coordinates position = deliveryCoordinates(event);
                if (!locatesRecord(event) || position == null) {
                    continue;
                }
                for (HistoryEvent commit : commits.getOrDefault(new Partition(position), List.of())) {
                    if (commit.offset() > position.offset() && compatible(event.group(), commit.group())
                            && compatible(event.attempt(), commit.attempt())) {
                        covered.computeIfAbsent(commit.sequence(), ignored -> new Coverage(commit, new ArrayList<>()))
                                .positions.add(event);
                    }
                }
            }
            return covered;
        }
    }

    public enum Verdict { PASS, FAIL, INCONCLUSIVE }

    public record RecordResult(String recordId, Verdict verdict, List<Integer> eventSequences, String message) {
        public RecordResult {
            eventSequences = List.copyOf(eventSequences);
        }
    }

    public record Result(Verdict verdict, int passed, int failed, int inconclusive, List<RecordResult> records,
                         List<String> unsettledRecordIds, List<String> completenessReasons) {
        public Result {
            records = List.copyOf(records);
            unsettledRecordIds = List.copyOf(unsettledRecordIds);
            completenessReasons = List.copyOf(completenessReasons);
        }

        public int unsettledCount() {
            return unsettledRecordIds.size();
        }

        private static Result of(List<RecordResult> records, List<String> unsettledRecordIds,
                                 History.Completeness completeness) {
            Map<Verdict, Integer> counts = new EnumMap<>(Verdict.class);
            Verdict verdict = Verdict.PASS;
            for (RecordResult record : records) {
                counts.merge(record.verdict(), 1, Integer::sum);
                verdict = stronger(verdict, record.verdict());
            }
            if (records.isEmpty() && completeness.status() == History.Status.PARTIAL) {
                verdict = Verdict.INCONCLUSIVE;
            }
            return new Result(verdict, counts.getOrDefault(Verdict.PASS, 0), counts.getOrDefault(Verdict.FAIL, 0),
                    counts.getOrDefault(Verdict.INCONCLUSIVE, 0), records, unsettledRecordIds, completeness.reasons());
        }
    }

    public record EffectCount(String recordId, List<Integer> eventSequences) {
        public EffectCount {
            eventSequences = List.copyOf(eventSequences);
        }

        public int count() {
            return eventSequences.size();
        }
    }
}
