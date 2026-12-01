package io.github.mostavassoli.streamjack.orderedkey;

import io.github.mostavassoli.streamjack.orderedkey.ChildConsumer.Event;
import io.github.mostavassoli.streamjack.orderedkey.OffsetMonitor.Observation;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

/**
 * The plan's verdict rules as a pure function of the collected evidence, so they can be tested on synthetic traces.
 *
 * <ul>
 *   <li>Lead (positive evidence only): an observed committed next offset beyond an entered offset whose gate the parent
 *       had not yet opened when the observation completed; or, in one JVM's contiguous event trace within a single
 *       assignment, a record entering before an earlier record with the same key completed its work.</li>
 *   <li>Inconclusive: an unexpected rebalance (anything but one assignment per JVM), a trace with a sequence gap, or any
 *       reason supplied by the run. Lead evidence gathered during an unexpected rebalance is reported but demoted to
 *       inconclusive, because the registered guarantee is per assignment.</li>
 * </ul>
 */
final class Classifier {

    record Result(String outcome, List<String> leads, List<String> inconclusive) {
    }

    private Classifier() {
    }

    static Result classify(Map<String, List<Event>> events, List<Observation> observations,
            ChildConsumer.Releases releases, List<String> runInconclusive, boolean everyCheckPassed) {
        List<String> inconclusive = new ArrayList<>(runInconclusive);
        List<String> rebalances = rebalanceProblems(events);
        List<String> gaps = traceGaps(events);
        inconclusive.addAll(rebalances);
        inconclusive.addAll(gaps);

        List<String> leads = new ArrayList<>(skipLeads(events, observations, releases));
        leads.addAll(sameKeyLeads(events));
        if (!leads.isEmpty() && !rebalances.isEmpty()) {
            inconclusive.add("lead evidence during an unexpected rebalance (not counted as a lead): " + leads);
            leads.clear();
        }
        String outcome;
        if (!leads.isEmpty()) {
            outcome = "LEAD";
        } else if (!inconclusive.isEmpty()) {
            outcome = "INCONCLUSIVE";
        } else if (everyCheckPassed) {
            outcome = "PASS";
        } else {
            inconclusive.add("a numbered check failed without positive lead evidence");
            outcome = "INCONCLUSIVE";
        }
        return new Result(outcome, List.copyOf(leads), List.copyOf(inconclusive));
    }

    /** Each JVM must see exactly one assignment and no revocation or loss. */
    static List<String> rebalanceProblems(Map<String, List<Event>> events) {
        List<String> problems = new ArrayList<>();
        events.forEach((jvm, list) -> {
            long assigned = list.stream().filter(e -> e.kind().equals("ASSIGNED")).count();
            long other = list.stream().filter(e -> e.kind().equals("REVOKED") || e.kind().equals("LOST")).count();
            if (assigned != 1 || other != 0) {
                problems.add(jvm + ": unexpected rebalance (" + assigned + " assignments, " + other
                        + " revocations or losses)");
            }
        });
        return problems;
    }

    /** A JVM's trace must be the contiguous sequence 1..n; otherwise its event order cannot support a claim. */
    static List<String> traceGaps(Map<String, List<Event>> events) {
        List<String> problems = new ArrayList<>();
        events.forEach((jvm, list) -> {
            if (!contiguous(list)) {
                problems.add(jvm + ": the event trace has a sequence gap");
            }
        });
        return problems;
    }

    private static boolean contiguous(List<Event> list) {
        for (int i = 0; i < list.size(); i++) {
            if (list.get(i).seq() != i + 1) {
                return false;
            }
        }
        return true;
    }

    /**
     * An offset counts only if its ENTERED report had reached the parent before the read started (so the record was
     * demonstrably in flight), and its first release had not been sent by the time the read ended.
     */
    static List<String> skipLeads(Map<String, List<Event>> events, List<Observation> observations,
            ChildConsumer.Releases releases) {
        List<String> leads = new ArrayList<>();
        for (Observation observation : observations) {
            if (observation.committed() == null) {
                continue;
            }
            events.forEach((jvm, list) -> {
                Set<Long> enteredBefore = new LinkedHashSet<>();
                list.stream().filter(e -> e.kind().equals("ENTERED") && e.receivedNanos() < observation.startNanos())
                        .forEach(e -> enteredBefore.add(e.offset()));
                for (long offset : enteredBefore) {
                    Long released = releases.firstNanos(offset);
                    if (observation.committed() > offset && (released == null || released > observation.endNanos())) {
                        leads.add("committed next offset " + observation.committed() + " observed while offset "
                                + offset + " (entered in " + jvm + ") had its gate still closed");
                    }
                }
            });
        }
        return leads.stream().distinct().toList();
    }

    /**
     * In one JVM's contiguous trace, for two offsets with the same key that both entered there, the later offset must
     * not enter before the earlier one's WORK_COMPLETE. This includes outright reversal (the later offset entering
     * before the earlier one entered at all).
     */
    static List<String> sameKeyLeads(Map<String, List<Event>> events) {
        List<String> leads = new ArrayList<>();
        events.forEach((jvm, list) -> {
            if (!contiguous(list)) {
                return;
            }
            Map<Long, Event> firstEntered = new java.util.LinkedHashMap<>();
            Map<Long, Event> workComplete = new java.util.LinkedHashMap<>();
            for (Event e : list) {
                if (e.kind().equals("ENTERED")) {
                    firstEntered.putIfAbsent(e.offset(), e);
                } else if (e.kind().equals("WORK_COMPLETE")) {
                    workComplete.putIfAbsent(e.offset(), e);
                }
            }
            for (Event later : firstEntered.values()) {
                for (Event earlier : firstEntered.values()) {
                    if (!earlier.key().equals(later.key()) || earlier.offset() >= later.offset()) {
                        continue;
                    }
                    Optional<Event> done = Optional.ofNullable(workComplete.get(earlier.offset()));
                    if (done.isEmpty() || done.get().seq() > later.seq()) {
                        leads.add(jvm + ": ENTERED " + later.offset() + " (key " + later.key()
                                + ") before WORK_COMPLETE " + earlier.offset() + " in the child's event order");
                    }
                }
            }
        });
        return leads;
    }
}
