package io.github.mostavassoli.streamjack.sharedlq;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Fixture self-check of the full trial flow on the healthy copy-off control. NOT a study trial: the 24 scheduled
 * trials run separately under the registered plan and are reported against that denominator.
 */
class ShareDlqTrialIT {
    @Test
    void aHealthyControlTrialCompletesWithAllEvidence() throws Exception {
        try (var broker = ShareDlqFixture.newBroker()) {
            broker.start();
            try (var admin = ShareDlqFixture.admin(broker)) {
                ShareDlqFixture.configureCluster(admin, false);
                var trial = ShareDlqTrial.run(admin, broker, ShareDlqFixture.Arm.C1a, 0);

                assertEquals(ShareDlqTrial.Status.RESULT, trial.status(), trial.reasons().toString());
                assertEquals(ArchiveEvidence.Verdict.ARCHIVED_INFERRED, trial.archive().verdict());
                assertTrue(trial.replacement().sentinelsAccepted(), trial.replacement().toString());
                assertTrue(trial.sameGroupRedeliveries().isEmpty(), "no same-group redelivery");
                assertEquals(DlqObserver.Outcome.HEADERS_ONLY, trial.beforeRepair().classification().outcome());
                assertEquals(DlqObserver.Outcome.HEADERS_ONLY, trial.dlqOutcome());
                assertEquals(false, trial.brokerReportedDlqFailure(), "healthy control: " + trial.brokerLogBeforeRepair());
            }
        }
    }
}
