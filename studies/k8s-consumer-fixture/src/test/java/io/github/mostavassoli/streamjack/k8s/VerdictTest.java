package io.github.mostavassoli.streamjack.k8s;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static io.github.mostavassoli.streamjack.k8s.ConsumerShutdownIT.awaitForcedEvidence;
import static io.github.mostavassoli.streamjack.k8s.StudyData.*;
import static io.github.mostavassoli.streamjack.k8s.StudyHost.deadline;
import static io.github.mostavassoli.streamjack.k8s.Verdict.*;
import static org.junit.jupiter.api.Assertions.*;

class VerdictTest {
    private static final String OLD = "a".repeat(64);
    private static final String NEW = "b".repeat(64);
    private static final List<Input> INPUTS = List.of(new Input("primer", "primer", 0), new Input("target", "target", 1),
            new Input("tail", "tail", 2));
    private static final Identity ORIGINAL = new Identity("old", OLD);
    private static final Identity REPLACEMENT = new Identity("new", NEW);

    @Test
    void distinguishesRuntimeTimeoutFromExitOrKillAlone() throws Exception {
        var term = entry("Stop container \"" + OLD + "\" with signal terminated", 1);
        var timeout = entry("Stop container \"" + OLD + "\" with signal terminated timed out", 2);
        var kill = entry("Kill container \"" + OLD + "\"", 3);
        assertEquals(3, forcedEvidence(List.of(term, timeout, kill), OLD).size());
        assertEquals(3, forcedEvidence(List.of(entry("time=... msg=\"Stop container \\\"" + OLD
                + "\\\" with signal 15\"", 1), timeout, kill), OLD).size());
        assertTrue(forcedEvidence(List.of(term, kill), OLD).isEmpty());
        assertTrue(forcedEvidence(List.of(timeout, kill), OLD).isEmpty());
        assertTrue(forcedEvidence(List.of(term, timeout, kill), NEW).isEmpty());
        assertTrue(forcedEvidence(List.of(term, kill, timeout), OLD).isEmpty());
        assertTrue(forcedEvidence(List.of(term, timeout, entry("Kill container \"" + OLD + "\"", 0)), OLD).isEmpty());
        assertTrue(forcedEvidence(List.of(term, timeout, entry("Kill container \"" + NEW + "\"", 3)), OLD).isEmpty());
    }

    @Test
    void waitsForTheFullRuntimeSequenceAcrossJournalPolls() throws Exception {
        var term = entry("Stop container \"" + OLD + "\" with signal terminated", 1);
        var timeout = entry("Stop container \"" + OLD + "\" with signal terminated timed out", 2);
        var kill = entry("Kill container \"" + OLD + "\"", 3);
        var snapshots = List.of(List.of(term), List.of(term, timeout), List.of(term, timeout, kill)).iterator();

        assertEquals(forcedEvidence(List.of(term, timeout, kill), OLD),
                awaitForcedEvidence(deadline(5), snapshots::next, OLD));
    }

    @Test
    void returnsNoRuntimeEvidenceWhenTheDeadlineHasExpired() throws Exception {
        assertTrue(awaitForcedEvidence(deadline(0), () -> fail("probe after deadline"), OLD).isEmpty());
    }

    @Test
    void forcedLateRequiresDurableOriginalEffectAndSameOffsetReplacement() {
        var rows = new ArrayList<Row>();
        work(rows, "primer", 0, "p", ORIGINAL, "start", "effect", "finish");
        work(rows, "target", 1, "t1", ORIGINAL, "start", "effect");
        var barrier = snapshot(rows, 1);
        var exit = snapshot(rows, 1);
        work(rows, "target", 1, "t2", REPLACEMENT, "start", "effect", "finish");
        work(rows, "tail", 2, "tail", REPLACEMENT, "start", "effect", "finish");
        var source = new Source(0, 3, INPUTS);
        var end = snapshot(rows, 3);
        assertTrue(differences(Case.FORCED_LATE, barrier, exit, end, ORIGINAL, REPLACEMENT,
                INPUTS, source, 137).isEmpty());
        assertEquals(new Classification("target", 1, true, true, true, false), classify(source, end).get(1));
        assertEquals(new Classification("tail", 2, false, false, false, true), classify(source, snapshot(List.of(), 3)).get(2));
        rows.set(5, new Row("start", "target", 0, "t2", "new", NEW));
        assertFalse(differences(Case.FORCED_LATE, barrier, exit, snapshot(rows, 3), ORIGINAL, REPLACEMENT,
                INPUTS, source, 137).isEmpty());
    }

    private static String entry(String message, long time) throws Exception {
        return JSON.writeValueAsString(Map.of("MESSAGE", message, "_SYSTEMD_UNIT", "containerd.service",
                "__MONOTONIC_TIMESTAMP", Long.toString(time)));
    }

    private static void work(List<Row> rows, String id, long offset, String attempt, Identity owner, String... stage) {
        for (String value : stage) {
            rows.add(new Row(value, id, offset, attempt, owner.uid(), owner.container()));
        }
    }

    private static Snapshot snapshot(List<Row> rows, long next) {
        return new Snapshot(List.copyOf(rows), next, "Stable", List.of());
    }
}
