package io.github.mostavassoli.streamjack.sharedlq;

import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Fixture self-checks for steps 3 and 4 on the two healthy controls. These are NOT study trials: the 24 measured
 * trials run separately under the registered plan. Here the external consumer rejects the record once, and the
 * independent DLQ observer finds and classifies the row.
 */
class ShareRejectorIT {
    @Test
    void healthyControlsProduceTheExpectedRow() throws Exception {
        try (var broker = ShareDlqFixture.newBroker()) {
            broker.start();
            try (var admin = ShareDlqFixture.admin(broker)) {
                ShareDlqFixture.configureCluster(admin, false);
                assertEquals(DlqObserver.Outcome.HEADERS_ONLY, rejectAndObserve(admin, broker, ShareDlqFixture.Arm.C1a));
                assertEquals(DlqObserver.Outcome.MATCHING, rejectAndObserve(admin, broker, ShareDlqFixture.Arm.C1b));
            }
        }
    }

    private static DlqObserver.Outcome rejectAndObserve(org.apache.kafka.clients.admin.Admin admin,
            org.testcontainers.kafka.KafkaContainer broker, ShareDlqFixture.Arm arm) throws Exception {
        String bootstrap = broker.getBootstrapServers();
        var snapshot = ShareDlqFixture.provision(admin, broker, arm);
        String trial = UUID.randomUUID().toString();
        var source = ShareRejector.produce(bootstrap, snapshot.source().name(), trial, ShareRejector.payload(256));
        assertEquals(0, source.offset());

        var rejection = ShareRejector.rejectFirst(bootstrap, snapshot.groupId(), source, Duration.ofSeconds(60));
        assertTrue(rejection.acquired(), arm + " acquired: " + rejection);
        assertEquals(1, rejection.deliveries().size(), arm + " exactly one delivery: " + rejection);
        assertEquals(1, rejection.deliveries().getFirst().deliveryCount(), arm + " first acquisition");
        assertFalse(rejection.commitResults().isEmpty(), arm + " commit reported a partition result");
        rejection.commitResults().values().forEach(result -> assertEquals("OK", result, arm + " " + rejection));

        var archive = ArchiveEvidence.await(admin, snapshot.groupId(), source, Duration.ofSeconds(120));
        assertEquals(ArchiveEvidence.Verdict.ARCHIVED_INFERRED, archive.verdict(), arm + " archival: " + archive);

        // The DLQ write is asynchronous on the broker: re-drain until a row appears or 60 s pass.
        DlqObserver.Classification result = null;
        long deadline = System.nanoTime() + Duration.ofSeconds(60).toNanos();
        while (System.nanoTime() < deadline) {
            var drain = DlqObserver.drain(bootstrap, snapshot.dlq().name(), Duration.ofSeconds(30));
            assertTrue(drain.complete(), arm + " drain reached the end offset: " + drain);
            result = DlqObserver.classify(drain, source, snapshot.groupId(), true);
            if (result.outcome() != DlqObserver.Outcome.NO_ROW) {
                break;
            }
            Thread.sleep(1000);
        }
        assertEquals(1, result.correlated().size(), arm + ": " + result);
        var row = result.correlated().getFirst();
        assertEquals(snapshot.groupId(), row.group(), arm + " group header");
        assertFalse(row.studyHeaderCopied(), arm + " original application header (source-based: not copied)");
        return result.outcome();
    }
}
