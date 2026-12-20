package io.github.mostavassoli.streamjack.core.check.delivery;

import io.github.mostavassoli.streamjack.core.history.History;
import io.github.mostavassoli.streamjack.core.history.HistoryEvent;
import io.github.mostavassoli.streamjack.core.history.HistoryEvent.Coordinates;
import java.util.ArrayList;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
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
        return effectCounts(history, null);
    }

    /** Restrict counts to one evidence source when the history includes different kinds of effects. */
    public static List<EffectCount> effectCounts(History history, String source) {
        Map<String, List<Integer>> effects = new LinkedHashMap<>();
        for (HistoryEvent event : history.events()) {
            if (event.type() == EFFECT_RECORDED && (source == null || source.equals(event.source()))) {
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
                Scope scope = coverage.scope(events, evidence);
                Verdict one = scope.ambiguous() ? Verdict.INCONCLUSIVE : timing
                        ? completionOrder(coverage, scope.group(), events, partial, evidence)
                        : destination(coverage, scope.group(), events, covered.values(), partial, evidence);
                verdict = stronger(verdict, one);
            }
            String message = switch (verdict) {
                case PASS -> timing ? "completion observed before acknowledgement" : "destination or recovery observed";
                case FAIL -> timing ? "acknowledged before completion" : "settled without expected destination or recovery";
                case INCONCLUSIVE -> timing ? "insufficient completion or ordering evidence"
                        : "insufficient destination or recovery evidence";
            };
            records.add(new RecordResult(entry.getKey(), verdict, List.copyOf(evidence.keySet()), message));
        }
        return Result.of(records, unsettledRecordIds, history.completeness());
    }

    private static Verdict destination(Coverage coverage, String group, List<HistoryEvent> events,
                                       Iterable<Coverage> settlements, boolean partial, Map<Integer, HistoryEvent> evidence) {
        HistoryEvent ack = coverage.ack;
        boolean reached = false;
        boolean uncertain = partial;
        for (HistoryEvent event : events) {
            if ((event.type() != EFFECT_RECORDED && event.type() != DLQ_OBSERVED && event.type() != REDELIVERED)
                    || !compatible(group, event.group())) {
                continue;
            }
            evidence.put(event.sequence(), event);
            if (ambiguousGroup(event, group, events, evidence)) {
                uncertain = true;
                continue;
            }
            if (event.type() == EFFECT_RECORDED || event.type() == DLQ_OBSERVED) {
                reached = true;
            } else {
                if (!sameSource(ack, event)) {
                    uncertain = true;
                } else if (compareLocal(ack, event) < 0) {
                    reached = true;
                }
            }
        }
        if (reached) {
            return Verdict.PASS;
        }
        boolean handedOff = false;
        for (HistoryEvent event : events) {
            if (coverage.startsRetry(event)) {
                evidence.put(event.sequence(), event);
                handedOff = true;
                // Known retries are evaluated at their own position, not at the original watermark.
                boolean settled = false;
                for (Coverage settlement : settlements) {
                    if (settlement.settlesRetry(event)) {
                        settled = true;
                        break;
                    }
                }
                if (!settled) {
                    return Verdict.INCONCLUSIVE;
                }
            }
        }
        return handedOff ? Verdict.PASS : uncertain ? Verdict.INCONCLUSIVE : Verdict.FAIL;
    }

    private static Verdict completionOrder(Coverage coverage, String group, List<HistoryEvent> events, boolean partial,
                                           Map<Integer, HistoryEvent> evidence) {
        List<HistoryEvent> deliveries = events.stream()
                .filter(event -> locatesRecord(event) && compatible(group, event.group()) && coverage.matchesDelivery(event))
                .toList();
        var attempts = new LinkedHashSet<Integer>();
        if (coverage.ack.attempt() != null) {
            attempts.add(coverage.ack.attempt());
        } else {
            deliveries.stream().map(HistoryEvent::attempt).filter(attempt -> attempt != null).forEach(attempts::add);
        }
        if (attempts.isEmpty()) {
            attempts.add(null);
        }
        List<HistoryEvent> completions = deliveries.stream().filter(DeliveryChecks::isCompletion).toList();
        if (attempts.size() > 1 && completions.stream().anyMatch(event -> event.attempt() == null)) {
            deliveries.forEach(event -> evidence.put(event.sequence(), event));
            return Verdict.INCONCLUSIVE;
        }
        Verdict agreed = null;
        for (Integer attempt : attempts) {
            List<HistoryEvent> candidates = completions.stream()
                    .filter(event -> compatible(attempt, event.attempt())).toList();
            List<HistoryEvent> finishes = candidates.stream().filter(event -> event.type() == HANDLER_FINISHED).toList();
            Verdict verdict = compareCompletion(coverage.ack, finishes.isEmpty() ? candidates : finishes,
                    events, group, partial, evidence);
            if (candidates.isEmpty()) {
                deliveries.stream().filter(event -> compatible(attempt, event.attempt()))
                        .forEach(event -> evidence.put(event.sequence(), event));
            }
            agreed = agreed == null || agreed == verdict ? verdict : Verdict.INCONCLUSIVE;
        }
        return agreed;
    }

    private static Verdict compareCompletion(HistoryEvent ack, List<HistoryEvent> completions,
                                             List<HistoryEvent> events, String group, boolean partial,
                                             Map<Integer, HistoryEvent> evidence) {
        boolean before = false;
        boolean after = false;
        boolean unordered = false;
        for (HistoryEvent event : completions) {
            evidence.put(event.sequence(), event);
            if (!sameSource(ack, event) || ambiguousGroup(event, group, events, evidence)) {
                unordered = true;
            } else if (compareLocal(event, ack) < 0) {
                before = true;
            } else {
                after = true;
            }
        }
        if (before) {
            return after ? Verdict.INCONCLUSIVE : Verdict.PASS;
        }
        // An unobserved (or unorderable) completion could have been earlier.
        return after && !unordered && !partial ? Verdict.FAIL : Verdict.INCONCLUSIVE;
    }

    private static boolean isCompletion(HistoryEvent event) {
        return event.type() == HANDLER_FINISHED || event.type() == EFFECT_RECORDED;
    }

    private static boolean ambiguousGroup(HistoryEvent anchor, String group, List<HistoryEvent> events,
                                          Map<Integer, HistoryEvent> evidence) {
        if (anchor.group() != null || group == null) {
            return false;
        }
        List<HistoryEvent> conflicts = groupEvidence(anchor, events).stream()
                .filter(event -> !group.equals(event.group())).toList();
        conflicts.forEach(event -> evidence.put(event.sequence(), event));
        return !conflicts.isEmpty();
    }

    private static List<HistoryEvent> groupEvidence(HistoryEvent anchor, List<HistoryEvent> events) {
        Coordinates position = groupPosition(anchor, events);
        return events.stream()
                .filter(event -> event.group() != null && event.type() != STOPPED && event.type() != RESTARTED
                        && compatible(anchor.attempt(), event.attempt())
                        && compatible(position, groupPosition(event, events)))
                .toList();
    }

    private static Coordinates groupPosition(HistoryEvent event, List<HistoryEvent> events) {
        Coordinates explicit = deliveryCoordinates(event);
        if (explicit != null || event.attempt() == null) {
            return explicit;
        }
        // A position omitted from a handler observation can still be known from its numbered attempt.
        List<Coordinates> positions = events.stream()
                .filter(other -> event.attempt().equals(other.attempt()) && compatible(event.group(), other.group()))
                .map(DeliveryChecks::deliveryCoordinates)
                .filter(position -> position != null).distinct().limit(2).toList();
        return positions.size() == 1 ? positions.getFirst() : null;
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

    private record Scope(String group, boolean ambiguous) {
    }

    private record Coverage(HistoryEvent ack, List<HistoryEvent> positions) {
        private Scope scope(List<HistoryEvent> events, Map<Integer, HistoryEvent> evidence) {
            if (ack.group() == null) {
                List<HistoryEvent> observations = groupEvidence(ack, events);
                observations.forEach(event -> evidence.put(event.sequence(), event));
                List<String> groups = observations.stream().map(HistoryEvent::group).distinct().toList();
                return new Scope(groups.size() == 1 ? groups.getFirst() : null, groups.size() > 1);
            }
            boolean ambiguous = ack.type() == OFFSET_COMMITTED
                    && positions.stream().allMatch(position -> position.group() == null)
                    && positions.stream().allMatch(position -> ambiguousGroup(position, ack.group(), events, evidence));
            return new Scope(ack.group(), ambiguous);
        }

        private boolean matchesDelivery(HistoryEvent event) {
            if (!compatible(ack.attempt(), event.attempt())) {
                return false;
            }
            if (ack.type() == SHARE_ACK) {
                return compatible(deliveryCoordinates(ack), deliveryCoordinates(event));
            }
            return positions.stream().anyMatch(position -> compatible(position.attempt(), event.attempt())
                    && compatible(deliveryCoordinates(position), deliveryCoordinates(event)));
        }

        private boolean startsRetry(HistoryEvent retry) {
            return ack.type() == OFFSET_COMMITTED && retry.retryCoordinates() != null && locatesRecord(retry)
                    && positions.stream().anyMatch(position -> position.retryCoordinates() == null
                            && compatible(position.coordinates(), retry.coordinates())
                            && (position.attempt() == null || retry.attempt() == null
                                || position.attempt() < retry.attempt()));
        }

        private boolean settlesRetry(HistoryEvent retry) {
            if (ack.type() == OFFSET_COMMITTED) {
                return positions.contains(retry);
            }
            return compatible(ack.group(), retry.group()) && matchesDelivery(retry)
                    && (retry.retryCoordinates().equals(deliveryCoordinates(ack))
                        || (retry.attempt() != null && retry.attempt().equals(ack.attempt())));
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
