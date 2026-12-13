package io.github.mostavassoli.streamjack.consumer;

import static io.github.mostavassoli.streamjack.consumer.EvidenceBarrier.DrainResult.*;
import static org.junit.jupiter.api.Assertions.*;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.Uuid;
import org.junit.jupiter.api.Test;

class EvidenceBarrierTest {
    private static final TopicPartition OUTPUT = new TopicPartition("output", 0);
    private static final TopicPartition DLQ = new TopicPartition("dlq", 0);
    private static final long SECOND = Duration.ofSeconds(1).toNanos();

    @Test
    void recoveryAlwaysRunsToDeadlineAndRecordsCommitsAfterCoverage() throws Exception {
        var clock = new FakeClock();
        var commits = new ArrayList<Long>();
        assertTrue(EvidenceBarrier.observeRecovery(3, Duration.ofSeconds(3), clock,
                wait -> 2L + clock.now() / SECOND, commits::add));
        assertEquals(List.of(2L, 3L, 4L), commits);
        assertEquals(3 * SECOND, clock.now());

        assertFalse(EvidenceBarrier.observeRecovery(4, Duration.ofSeconds(2), clock, wait -> 3L, commits::add));
        assertEquals(5 * SECOND, clock.now());
    }

    @Test
    void appendDuringDrainRequiresAnotherFullQuietWindowAndDrain() throws Exception {
        var clock = new FakeClock();
        var drains = new ArrayList<Long>();
        var snapshots = new ArrayList<Map<TopicPartition, Long>>();
        String incomplete = EvidenceBarrier.quietAndDrain(Duration.ofSeconds(2), clock, Map.of(OUTPUT, 8L, DLQ, 4L),
                wait -> Map.of(OUTPUT, drains.isEmpty() ? 9L : 10L, DLQ, 4L),
                (ends, deadline) -> {
                    drains.add(clock.now());
                    snapshots.add(ends);
                    return REACHED;
                });
        assertNull(incomplete);
        assertEquals(List.of(2 * SECOND, 4 * SECOND), drains);
        assertEquals(List.of(Map.of(OUTPUT, 9L, DLQ, 4L), Map.of(OUTPUT, 10L, DLQ, 4L)), snapshots);
    }

    @Test
    void unreachedUncommittedEndAndEndOffsetRegressionArePartial() throws Exception {
        var clock = new FakeClock();
        var baseline = Map.of(OUTPUT, 8L, DLQ, 4L);
        assertEquals(EvidenceBarrier.DRAIN_DEADLINE, EvidenceBarrier.quietAndDrain(Duration.ofSeconds(2), clock, baseline,
                wait -> Map.of(OUTPUT, 9L, DLQ, 4L), (ends, deadline) -> {
                    assertEquals(9 * SECOND, deadline);
                    clock.nanos = deadline;
                    return DEADLINE;
                }));
        assertEquals(EvidenceBarrier.DRAIN_ERROR, EvidenceBarrier.quietAndDrain(Duration.ofSeconds(2), clock, baseline,
                wait -> Map.of(OUTPUT, 9L, DLQ, 4L), (ends, deadline) -> READER_ERROR));
        assertTrue(EvidenceBarrier.quietAndDrain(Duration.ofSeconds(2), clock, baseline,
                wait -> Map.of(OUTPUT, 7L, DLQ, 4L), (ends, deadline) -> fail("Should not drain a regressed topic"))
                .contains("regressed"));
    }

    @Test
    void changedTopicIdInvalidatesEvidenceEvenWhenNameAndOffsetsMatch() throws Exception {
        var clock = new FakeClock();
        var baseline = Map.of("output", Uuid.randomUuid());
        var replacement = Map.of("output", Uuid.randomUuid());
        String reason = EvidenceBarrier.quietAndDrain(Duration.ofSeconds(2), clock, Map.of(OUTPUT, 5L),
                wait -> {
                    TrialPreflight.verifyIds(baseline, clock.now() < SECOND ? baseline : replacement);
                    return Map.of(OUTPUT, 5L);
                }, (ends, deadline) -> fail("Should not drain a replaced topic"));
        assertEquals("Topic ID changed during observation: output", reason);
    }

    private static final class FakeClock implements MonotonicClock {
        private long nanos;

        @Override
        public long now() {
            return nanos;
        }

        @Override
        public void sleep(long duration) {
            nanos += duration;
        }
    }
}
