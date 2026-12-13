package io.github.mostavassoli.streamjack.lossfuzzer;

import static io.github.mostavassoli.streamjack.core.check.delivery.DeliveryChecks.Verdict.PASS;
import static org.assertj.core.api.Assertions.assertThat;

import io.github.mostavassoli.streamjack.core.check.delivery.DeliveryChecks;
import io.github.mostavassoli.streamjack.core.check.delivery.DeliveryChecks.RecordResult;
import io.github.mostavassoli.streamjack.core.check.delivery.DeliveryChecks.Verdict;
import io.github.mostavassoli.streamjack.core.history.History;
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
        }
    }
}
