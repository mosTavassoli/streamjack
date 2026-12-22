package io.github.mostavassoli.streamjack.orderedkey;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.mostavassoli.streamjack.orderedkey.ChildConsumer.Event;
import io.github.mostavassoli.streamjack.orderedkey.OffsetMonitor.Observation;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

/** The verdict rules on synthetic traces, without Docker. */
class ClassifierTest {

    private static final String T = "topic";

    private static final class Trace {
        private final List<Event> events = new ArrayList<>();

        Trace add(String kind, long offset, String key) {
            int seq = events.size() + 1;
            events.add(switch (kind) {
                case "ASSIGNED", "REVOKED", "LOST" -> new Event(seq, 1, kind, T, 0, -1, "", "", "", seq);
                default -> new Event(seq, 1, kind, T, 0, offset, key, "", "", seq);
            });
            return this;
        }

        Trace dropSeq(int seq) {
            events.removeIf(e -> e.seq() == seq);
            return this;
        }

        List<Event> list() {
            return List.copyOf(events);
        }
    }

    private static ChildConsumer.Releases released(long... offsetThenNanos) {
        ChildConsumer.Releases releases = new ChildConsumer.Releases();
        for (int i = 0; i < offsetThenNanos.length; i += 2) {
            releases.recordAt(offsetThenNanos[i], offsetThenNanos[i + 1]);
        }
        return releases;
    }

    private static Trace openGap() {
        return new Trace().add("ASSIGNED", -1, "").add("ENTERED", 0, "P").add("ENTERED", 1, "A").add("ENTERED", 2, "B");
    }

    @Test
    void anObservationCompletedBeforeTheReleaseIsALead() {
        // Committed next offset 1 observed (ending at 90) before offset 0's gate opened (100).
        var result = Classifier.classify(Map.of("A", openGap().list()), List.of(new Observation(50, 90, 1L)),
                released(2, 10, 0, 100), List.of(), true);
        assertThat(result.outcome()).isEqualTo("LEAD");
    }

    @Test
    void anObservationStraddlingTheReleaseIsNotALead() {
        // The read started before and ended after the release: ambiguous, so not positive evidence.
        var result = Classifier.classify(Map.of("A", openGap().list()), List.of(new Observation(50, 150, 1L)),
                released(2, 10, 0, 100), List.of(), true);
        assertThat(result.outcome()).isEqualTo("PASS");
    }

    @Test
    void committingPastTheHeldOffsetIsALead() {
        var result = Classifier.classify(Map.of("A", openGap().list()), List.of(new Observation(200, 210, 3L)),
                released(2, 10, 0, 100), List.of(), true);
        assertThat(result.outcome()).isEqualTo("LEAD");
        assertThat(result.leads()).anyMatch(lead -> lead.contains("while offset 1 (entered in A)"));
    }

    @Test
    void sameKeyEnteringBeforeItsPredecessorCompletedIsALead() {
        Trace trace = openGap().add("WORK_COMPLETE", 2, "B").add("ENTERED", 3, "A").add("WORK_COMPLETE", 1, "A");
        var result = Classifier.classify(Map.of("A", trace.list()), List.of(), released(), List.of(), true);
        assertThat(result.outcome()).isEqualTo("LEAD");
    }

    @Test
    void outrightSameKeyReversalIsALead() {
        // 3:A enters before 1:A has even entered.
        Trace trace = new Trace().add("ASSIGNED", -1, "").add("ENTERED", 0, "P").add("ENTERED", 3, "A")
                .add("ENTERED", 1, "A").add("WORK_COMPLETE", 1, "A");
        var result = Classifier.classify(Map.of("A", trace.list()), List.of(), released(), List.of(), true);
        assertThat(result.outcome()).isEqualTo("LEAD");
    }

    @Test
    void anOffsetThatEnteredOnlyAfterTheReadIsNoEvidence() {
        // The read (start 1) precedes every ENTERED report (received at 2, 3, 4): nothing was demonstrably in flight.
        var result = Classifier.classify(Map.of("A", openGap().list()), List.of(new Observation(1, 2, 3L)),
                released(), List.of(), true);
        assertThat(result.leads()).isEmpty();
    }

    @Test
    void sameKeyAfterItsPredecessorCompletedPasses() {
        Trace trace = openGap().add("WORK_COMPLETE", 1, "A").add("ENTERED", 3, "A");
        var result = Classifier.classify(Map.of("A", trace.list()), List.of(), released(), List.of(), true);
        assertThat(result.outcome()).isEqualTo("PASS");
    }

    @Test
    void aRevocationBetweenSameKeyMarkersIsInconclusiveNotALead() {
        Trace trace = openGap().add("REVOKED", -1, "").add("ASSIGNED", -1, "").add("ENTERED", 3, "A");
        var result = Classifier.classify(Map.of("A", trace.list()), List.of(), released(), List.of(), true);
        assertThat(result.outcome()).isEqualTo("INCONCLUSIVE");
        assertThat(result.leads()).isEmpty();
    }

    @Test
    void aTruncatedTraceCannotSupportAnOrderingClaim() {
        // Sequence 5 (WORK_COMPLETE 1) is missing: the gap makes the trace unusable for ordering.
        Trace trace = openGap().add("WORK_COMPLETE", 1, "A").add("ENTERED", 3, "A").dropSeq(5);
        var result = Classifier.classify(Map.of("A", trace.list()), List.of(), released(), List.of(), true);
        assertThat(result.outcome()).isEqualTo("INCONCLUSIVE");
        assertThat(result.leads()).isEmpty();
    }

    @Test
    void aFailedCheckWithoutEvidenceIsInconclusive() {
        var result = Classifier.classify(Map.of("A", openGap().list()), List.of(), released(), List.of(), false);
        assertThat(result.outcome()).isEqualTo("INCONCLUSIVE");
    }

    @Test
    void aRunReasonIsInconclusive() {
        var result = Classifier.classify(Map.of("A", openGap().list()), List.of(), released(),
                List.of("R1: not observed"), true);
        assertThat(result.outcome()).isEqualTo("INCONCLUSIVE");
    }
}
