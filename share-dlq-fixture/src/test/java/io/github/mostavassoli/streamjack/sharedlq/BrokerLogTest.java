package io.github.mostavassoli.streamjack.sharedlq;

import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class BrokerLogTest {
    private static final String EARLIER = String.join("\n",
            "[2026-12-13 09:59:00,000] ERROR Failed to write to DLQ, proceeding to ARCHIVED regardless. (k.s.s.SharePartition)",
            "org.apache.kafka.common.errors.RecordTooLargeException: an earlier trial");
    private static final String THIS_TRIAL = String.join("\n",
            "[2026-12-13 10:00:00,000] INFO unrelated line (x)",
            "[2026-12-13 10:00:01,000] INFO created group share-l2e-abc (x)",
            "[2026-12-13 10:00:02,000] ERROR Failed to write to DLQ, proceeding to ARCHIVED regardless. (k.s.s.SharePartition)",
            "org.apache.kafka.common.errors.RecordTooLargeException: too large",
            "\tat some.Frame",
            "[2026-12-13 10:00:03,000] INFO another line (x)");

    @Test
    void keepsThisTrialsLinesAndUnprefixedFailuresAfterItsStart() {
        String logs = EARLIER + "\n" + THIS_TRIAL;
        int start = BrokerLog.lineCount(EARLIER);
        var lines = BrokerLog.correlated(logs, start, List.of("share-l2e-abc", "dlq.share-l2e-abc"));
        assertTrue(lines.stream().anyMatch(l -> l.contains("created group share-l2e-abc")), lines.toString());
        assertTrue(lines.stream().anyMatch(l -> l.contains("too large")), lines.toString());
        assertFalse(lines.stream().anyMatch(l -> l.contains("an earlier trial")), lines.toString());
        assertTrue(BrokerLog.reportsDlqFailure(lines));
    }

    @Test
    void aFailureBeforeTheTrialStartedIsNotItsEvidence() {
        String logs = EARLIER + "\n" + "[2026-12-13 10:00:00,000] INFO quiet trial (x)";
        var lines = BrokerLog.correlated(logs, BrokerLog.lineCount(EARLIER), List.of("share-c1a-zzz"));
        assertEquals(List.of(), lines);
        assertFalse(BrokerLog.reportsDlqFailure(lines));
    }
}
