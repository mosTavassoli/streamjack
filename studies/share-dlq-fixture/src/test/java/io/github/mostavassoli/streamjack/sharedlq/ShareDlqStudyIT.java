package io.github.mostavassoli.streamjack.sharedlq;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import org.junit.jupiter.api.Test;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * The 24 scheduled trials of the registered plan: three rounds, each running every arm once. Opt-in only
 * ({@code -Dshare.dlq.study=true}) because it takes about an hour. Every trial is written, whatever its status;
 * nothing is replaced or dropped. This test asserts only that all 24 trials were recorded: the study reports
 * results, it does not pass or fail them.
 */
class ShareDlqStudyIT {
    @Test
    void runAllScheduledTrials() throws Exception {
        assumeTrue(Boolean.getBoolean("share.dlq.study"), "opt-in: -Dshare.dlq.study=true");
        Path out = Path.of(System.getProperty("share.dlq.study.dir", "target/share-dlq-study"))
                .resolve(Instant.now().toString().replace(':', '-'));
        Files.createDirectories(out);
        var json = new ObjectMapper().enable(SerializationFeature.INDENT_OUTPUT).findAndRegisterModules();
        List<String> table = new ArrayList<>(List.of("| Round | Arm | Status | DLQ before repair | DLQ after | "
                + "Same-group redelivery | Reasons |", "|---|---|---|---|---|---|---|"));
        int recorded = 0;
        for (int round = 1; round <= 3; round++) {
            for (boolean autoCreate : List.of(false, true)) {
                List<ShareDlqFixture.Arm> arms = new ArrayList<>();
                for (var arm : ShareDlqFixture.Arm.values()) {
                    if (arm.autoCreate == autoCreate) {
                        arms.add(arm);
                    }
                }
                List<ShareDlqTrial.Trial> trials = new ArrayList<>();
                try (var broker = ShareDlqFixture.newBroker()) {
                    broker.start();
                    try (var admin = ShareDlqFixture.admin(broker)) {
                        ShareDlqFixture.configureCluster(admin, autoCreate);
                        for (var arm : arms) {
                            // ShareDlqTrial.run keeps partial evidence and never throws for a trial failure.
                            trials.add(ShareDlqTrial.run(admin, broker, arm, round));
                        }
                    }
                } catch (Exception brokerFailure) {
                    // Scheduled trials that could not run are still recorded, never dropped or replaced.
                    for (var arm : arms.subList(trials.size(), arms.size())) {
                        trials.add(new ShareDlqTrial.Trial(arm.name(), round, null, null, null,
                                ShareDlqTrial.Status.INCONCLUSIVE, List.of("broker setup failure: " + brokerFailure),
                                null, null, null, null, null, null, null, null, null, null, null, null, false));
                    }
                }
                for (var trial : trials) {
                    json.writeValue(out.resolve(trial.arm() + "-round-" + round + ".json").toFile(), trial);
                    table.add("| " + round + " | " + trial.arm() + " | " + trial.status() + " | "
                            + describe(trial.beforeRepair()) + " | " + describe(trial.afterObservation())
                            + " | " + (trial.sameGroupRedeliveries() == null ? "?"
                            : trial.sameGroupRedeliveries().size()) + " | "
                            + String.join("; ", trial.reasons()).replace('|', '/') + " |");
                    recorded++;
                }
            }
        }
        Files.write(out.resolve("trials.md"), table);
        if (recorded != 24) {
            throw new AssertionError("expected 24 recorded trials, got " + recorded);
        }
    }

    private static String describe(ShareDlqTrial.DlqState state) {
        if (state == null) {
            return "?";
        }
        if (!state.exists()) {
            return "topic absent";
        }
        if (!state.drain().complete()) {
            return "drain incomplete";
        }
        return state.classification().outcome().toString();
    }
}
