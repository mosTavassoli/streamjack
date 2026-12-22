package io.github.mostavassoli.streamjack.scsdlq;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;

import io.github.mostavassoli.streamjack.core.check.delivery.DeliveryChecks.Verdict;
import io.github.mostavassoli.streamjack.core.history.History;
import io.github.mostavassoli.streamjack.testkit.Histories;
import java.io.IOException;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

class HistoryReplayTest {

    @ParameterizedTest
    @CsvSource({"control-1.json, PASS", "dlq-write-fails-max-attempts-3-1.json, FAIL"})
    void judgesCapturedHistoryWithoutKafka(String file, Verdict verdict) throws IOException {
        try (var input = getClass().getResourceAsStream("/histories/" + file)) {
            assertNotNull(input, file);
            var replay = Histories.replay(input, file);
            var result = replay.result();
            assertEquals(History.Status.COMPLETE, replay.history().completeness().status());
            assertEquals(1, result.records().size());
            assertEquals(verdict, result.verdict());
        }
    }
}
