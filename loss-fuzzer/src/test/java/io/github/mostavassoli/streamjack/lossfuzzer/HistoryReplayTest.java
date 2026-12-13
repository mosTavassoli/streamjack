package io.github.mostavassoli.streamjack.lossfuzzer;

import static io.github.mostavassoli.streamjack.core.check.delivery.DeliveryChecks.Verdict.PASS;
import static io.github.mostavassoli.streamjack.core.history.HistoryEvent.Type.*;
import static io.github.mostavassoli.streamjack.lossfuzzer.LossHistory.AFTER;
import static io.github.mostavassoli.streamjack.lossfuzzer.LossHistory.BEFORE;
import static org.assertj.core.api.Assertions.assertThat;

import io.github.mostavassoli.streamjack.core.check.delivery.DeliveryChecks;
import io.github.mostavassoli.streamjack.core.check.delivery.DeliveryChecks.RecordResult;
import io.github.mostavassoli.streamjack.core.check.delivery.DeliveryChecks.Verdict;
import io.github.mostavassoli.streamjack.core.history.History;
import io.github.mostavassoli.streamjack.core.history.HistoryEvent.Coordinates;
import io.github.mostavassoli.streamjack.core.history.HistoryReader;
import java.io.IOException;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

class HistoryReplayTest {

    @ParameterizedTest
    @CsvSource({"control-sequential.json, PASS", "retry-in-flight.json, FAIL"})
    void judgesCapturedHistoryWithoutKafka(String file, Verdict failSlowVerdict) throws IOException {
        try (var input = getClass().getResourceAsStream("/histories/" + file)) {
            assertThat(input).as(file).isNotNull();
            History history = new HistoryReader().read(input, file);
            var result = DeliveryChecks.missingExpectedDestination(history);
            assertThat(history.completeness().status()).isEqualTo(History.Status.COMPLETE);
            assertThat(result.unsettledRecordIds()).isEmpty();
            assertThat(result.verdict()).isEqualTo(failSlowVerdict);
            assertThat(result.records()).extracting(RecordResult::recordId)
                    .containsExactly("fail-slow", "fail-fast", "fast-ok", "slow-ok");
            assertThat(result.records()).extracting(RecordResult::verdict)
                    .containsExactly(failSlowVerdict, PASS, PASS, PASS);
            if (file.equals("retry-in-flight.json")) {
                assertMissingRetryEvidence(history);
            }
        }
    }

    private static void assertMissingRetryEvidence(History history) {
        String retryTopic = "retry-in-flight-in_retry_1000";
        String retryGroup = "kafka-delayed-retry-topic-retry-in-flight-group";
        var failSlowEvents = history.events().stream().filter(e -> "fail-slow".equals(e.recordId())).toList();
        assertThat(failSlowEvents).as("fail-slow started at retry offset 0 before the kill")
                .anyMatch(e -> e.type() == HANDLER_STARTED && BEFORE.equals(e.phase())
                        && new Coordinates(retryTopic, 0, 0L).equals(e.retryCoordinates()));
        assertThat(history.events()).as("retry group committed next offset 2 before the kill")
                .anyMatch(e -> e.type() == OFFSET_COMMITTED && BEFORE.equals(e.phase())
                        && retryGroup.equals(e.group()) && new Coordinates(retryTopic, 0, 2L).equals(e.coordinates()));
        assertThat(failSlowEvents).as("fail-slow had no effect, DLQ record or handler start after restart")
                .noneMatch(e -> e.type() == EFFECT_RECORDED || e.type() == DLQ_OBSERVED
                        || (e.type() == HANDLER_STARTED && AFTER.equals(e.phase())));
    }
}
