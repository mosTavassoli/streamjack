package io.github.mostavassoli.streamjack.core.check.delivery;

import io.github.mostavassoli.streamjack.core.check.delivery.DeliveryChecks.EffectCount;
import io.github.mostavassoli.streamjack.core.check.delivery.DeliveryChecks.Result;
import io.github.mostavassoli.streamjack.core.check.delivery.DeliveryChecks.Verdict;
import io.github.mostavassoli.streamjack.core.history.History;
import io.github.mostavassoli.streamjack.core.history.HistoryEvent;
import io.github.mostavassoli.streamjack.core.history.HistoryReader;
import java.io.ByteArrayInputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import static io.github.mostavassoli.streamjack.core.check.delivery.DeliveryChecks.*;
import static io.github.mostavassoli.streamjack.core.check.delivery.DeliveryChecks.Verdict.*;
import static org.assertj.core.api.Assertions.assertThat;

class DeliveryChecksTest {

    @ParameterizedTest
    @CsvSource({
        "dlq-send-failed-committed, FAIL, '1,2,4'",
        "dlq-ok, PASS, '1,3,4'",
        "dlq-failed-requeued-redelivered, PASS, '1,3,4'",
        "retry-committed-process-stopped, FAIL, '2,3'",
        "retry-restart-finishes, PASS, '2,3,6,8'",
        "incomplete-evidence, INCONCLUSIVE, '1,2'",
        "renew-then-complete-then-accept, PASS, '4,5'",
        "destination-in-other-group, FAIL, '1'",
        "commit-with-ambiguous-group, INCONCLUSIVE, '1,2,3,4'",
        "input-committed-retry-unsettled, INCONCLUSIVE, '1,2,3'"
    })
    void checksDestinations(String name, Verdict verdict, String sequences) {
        History history = fixture(name);
        Result result = missingExpectedDestination(history);
        assertResult(result, verdict, sequences);
        assertThat(result).isEqualTo(missingExpectedDestination(history));
    }

    @ParameterizedTest
    @CsvSource({
        "ack-before-failed-future, FAIL, '2,3'",
        "completion-then-ack, PASS, '2,4'",
        "cross-source-timing, INCONCLUSIVE, '1,2'",
        "incomplete-evidence, INCONCLUSIVE, '1,2'",
        "renew-then-complete-then-accept, PASS, '3,5'",
        "commit-with-ambiguous-group, INCONCLUSIVE, '1,2,3,4'",
        "effect-then-ack-then-handler-failure, FAIL, '2,3'",
        "ack-with-ambiguous-attempts, INCONCLUSIVE, '1,2,3'"
    })
    void checksAcknowledgementOrder(String name, Verdict verdict, String sequences) {
        History history = fixture(name);
        Result result = acknowledgedBeforeCompletion(history);
        assertResult(result, verdict, sequences);
        assertThat(result).isEqualTo(acknowledgedBeforeCompletion(history));
    }

    @Test
    void oneWatermarkCoversEveryEarlierPositionButNotNextOffsetWrongGroupOrPartition() {
        History history = read("""
                {"sequence":1,"type":"HANDLER_STARTED","recordId":"a","source":"worker","topic":"in","partition":0,"offset":1},
                {"sequence":2,"type":"HANDLER_STARTED","recordId":"b","source":"worker","topic":"in","partition":0,"offset":2},
                {"sequence":3,"type":"HANDLER_STARTED","recordId":"c","source":"worker","topic":"in","partition":0,"offset":3},
                {"sequence":4,"type":"HANDLER_STARTED","recordId":"d","source":"worker","topic":"in","partition":1,"offset":1},
                {"sequence":5,"type":"HANDLER_STARTED","recordId":"e","source":"worker","topic":"in","partition":0,"offset":1,"group":"other"},
                {"sequence":6,"type":"OFFSET_COMMITTED","recordId":"b","source":"worker","topic":"in","partition":0,"offset":3,"group":"g"}
                """);
        Result result = missingExpectedDestination(history);
        assertThat(result.failed()).isEqualTo(2);
        assertThat(result.records()).extracting(RecordResult::recordId).containsExactly("a", "b");
        assertThat(result.records()).extracting(RecordResult::eventSequences)
                .containsExactly(List.of(1, 6), List.of(2, 6));
        assertThat(result.unsettledCount()).isEqualTo(3);
        assertThat(result.unsettledRecordIds()).containsExactly("c", "d", "e");
    }

    @Test
    void onlyTerminalShareAcknowledgementsSettleRecords() {
        Result result = missingExpectedDestination(read("""
                {"sequence":1,"type":"SHARE_ACK","recordId":"a","source":"worker","ackType":"ACCEPT"},
                {"sequence":2,"type":"SHARE_ACK","recordId":"b","source":"worker","ackType":"RELEASE"},
                {"sequence":3,"type":"SHARE_ACK","recordId":"c","source":"worker","ackType":"RENEW"},
                {"sequence":4,"type":"SHARE_ACK","recordId":"d","source":"worker","ackType":"REJECT"}
                """));
        assertThat(result.failed()).isEqualTo(2);
        assertThat(result.records()).extracting(RecordResult::recordId).containsExactly("a", "d");
        assertThat(result.unsettledRecordIds()).containsExactly("b", "c");
    }

    @Test
    void releaseAndRedeliveryWithoutSettlementAreOnlyReportedAsUnsettled() {
        assertUnsettled(fixture("release-before-completion"), "r1");
    }

    @Test
    void producedRecordWithNoHandlerOrSettlementIsOnlyReportedAsUnsettled() {
        assertUnsettled(read("""
                {"sequence":1,"type":"PRODUCED","recordId":"r","source":"fixture","topic":"in","partition":0,"offset":1}
                """), "r");
    }

    @Test
    void handlerSuccessAloneDoesNotEstablishDestination() {
        assertResult(missingExpectedDestination(read("""
                {"sequence":1,"type":"HANDLER_FINISHED","recordId":"r","source":"worker","outcome":"SUCCESS"},
                {"sequence":2,"type":"SHARE_ACK","recordId":"r","source":"worker","ackType":"ACCEPT"}
                """)), FAIL, "2");
    }

    private static void assertUnsettled(History history, String recordId) {
        for (Result result : List.of(missingExpectedDestination(history), acknowledgedBeforeCompletion(history))) {
            assertThat(result.verdict()).isEqualTo(PASS);
            assertThat(result.passed()).isZero();
            assertThat(result.failed()).isZero();
            assertThat(result.inconclusive()).isZero();
            assertThat(result.records()).isEmpty();
            assertThat(result.unsettledCount()).isEqualTo(1);
            assertThat(result.unsettledRecordIds()).containsExactly(recordId);
        }
    }

    @Test
    void sameSourceNanosCanOrderOrdinaryOffsets() {
        assertResult(acknowledgedBeforeCompletion(read("""
                {"sequence":1,"type":"OFFSET_COMMITTED","source":"worker",
                 "topic":"in","partition":0,"offset":2,"group":"g","monotonicNanos":10},
                {"sequence":2,"type":"HANDLER_FINISHED","recordId":"r","source":"worker","outcome":"SUCCESS",
                 "topic":"in","partition":0,"offset":1,"monotonicNanos":20}
                """)), FAIL, "1,2");
    }

    @Test
    void earlierRedeliveryAloneDoesNotProveRecovery() {
        Result result = missingExpectedDestination(read("""
                {"sequence":1,"type":"REDELIVERED","recordId":"r","source":"fixture"},
                {"sequence":2,"type":"SHARE_ACK","recordId":"r","source":"fixture","ackType":"ACCEPT"}
                """));
        assertResult(result, FAIL, "1,2");
        assertThat(result.records().getFirst().message()).isEqualTo("settled without expected destination or recovery");
    }

    @Test
    void destinationInAnotherGroupCannotClearAConfirmedCommit() {
        assertResult(missingExpectedDestination(read("""
                {"sequence":1,"type":"HANDLER_STARTED","recordId":"r","source":"fixture","group":"a",
                 "topic":"in","partition":0,"offset":7},
                {"sequence":2,"type":"OFFSET_COMMITTED","source":"fixture","topic":"in","partition":0,"offset":8,"group":"a"},
                {"sequence":3,"type":"EFFECT_RECORDED","recordId":"r","source":"fixture","group":"b"}
                """)), FAIL, "1,2");
    }

    @Test
    void unscopedDestinationWithConflictingGroupEvidenceIsInconclusive() {
        assertResult(missingExpectedDestination(read("""
                {"sequence":1,"type":"SHARE_ACK","recordId":"r","source":"fixture","group":"a","ackType":"ACCEPT"},
                {"sequence":2,"type":"HANDLER_STARTED","recordId":"r","source":"fixture","group":"b"},
                {"sequence":3,"type":"EFFECT_RECORDED","recordId":"r","source":"fixture"}
                """)), INCONCLUSIVE, "1,2,3");
    }

    @Test
    void laterOffsetRewindDoesNotCancelEarlierCoverage() {
        assertResult(missingExpectedDestination(read("""
                {"sequence":1,"type":"PRODUCED","recordId":"r","source":"fixture","topic":"in","partition":0,"offset":7},
                {"sequence":2,"type":"OFFSET_COMMITTED","source":"fixture","topic":"in","partition":0,"offset":8,"group":"g"},
                {"sequence":3,"type":"OFFSET_COMMITTED","source":"fixture","topic":"in","partition":0,"offset":7,"group":"g"}
                """)), FAIL, "1,2");
    }

    @Test
    void settledRetryStillNeedsItsOwnDestination() {
        History history = withAdditionalEvent(fixture("input-committed-retry-unsettled"), """
                {"sequence":5,"type":"OFFSET_COMMITTED","source":"kafka-observer","group":"retry-workers",
                 "topic":"retry","partition":2,"offset":8}
                """);
        assertResult(missingExpectedDestination(history), FAIL, "1,2,3,5");
        History recovered = withAdditionalEvent(history, """
                {"sequence":6,"type":"EFFECT_RECORDED","recordId":"r1","source":"worker","group":"retry-workers","attempt":2}
                """);
        assertResult(missingExpectedDestination(recovered), PASS, "1,2,3,5,6");
    }

    @Test
    void earlierAttemptCannotClearLaterAttemptAcknowledgement() {
        assertResult(acknowledgedBeforeCompletion(read("""
                {"sequence":1,"type":"HANDLER_FINISHED","recordId":"r","source":"worker","attempt":1,"outcome":"FAILURE"},
                {"sequence":2,"type":"SHARE_ACK","recordId":"r","source":"worker","attempt":2,"ackType":"ACCEPT"},
                {"sequence":3,"type":"HANDLER_FINISHED","recordId":"r","source":"worker","attempt":2,"outcome":"SUCCESS"}
                """)), FAIL, "2,3");
    }

    @Test
    void crossSourceRedeliveryIsNotProofOfLaterRecovery() {
        assertResult(missingExpectedDestination(read("""
                {"sequence":1,"type":"SHARE_ACK","recordId":"r","source":"worker","ackType":"ACCEPT","monotonicNanos":1},
                {"sequence":2,"type":"REDELIVERED","recordId":"r","source":"observer","monotonicNanos":2}
                """)), INCONCLUSIVE, "1,2");
    }

    @Test
    void partialEvidenceCanStillShowAnObservedDestination() {
        Result result = missingExpectedDestination(withAdditionalEvent(fixture("incomplete-evidence"), """
                {"sequence":3,"type":"EFFECT_RECORDED","recordId":"r1","source":"storage"}
                """));
        assertResult(result, PASS, "1,2,3");
        assertThat(result.completenessReasons()).containsExactly("effect and completion collection stopped early");
    }

    @Test
    void countsAllObservedEffectsWithoutChangingVerdict() {
        History history = read("""
                {"sequence":1,"type":"EFFECT_RECORDED","recordId":"r","source":"worker"},
                {"sequence":2,"type":"EFFECT_RECORDED","recordId":"r2","source":"worker"},
                {"sequence":3,"type":"EFFECT_RECORDED","recordId":"r","source":"worker"},
                {"sequence":4,"type":"EFFECT_RECORDED","recordId":"r","source":"worker"},
                {"sequence":5,"type":"EFFECT_RECORDED","recordId":"r","source":"worker"},
                {"sequence":6,"type":"SHARE_ACK","recordId":"r","source":"worker","ackType":"ACCEPT"}
                """);
        List<EffectCount> counts = effectCounts(history);
        assertThat(counts).containsExactly(new EffectCount("r", List.of(1, 3, 4, 5)), new EffectCount("r2", List.of(2)));
        assertThat(counts).extracting(EffectCount::count).containsExactly(4, 1);
        assertThat(counts).isEqualTo(effectCounts(history));
        assertThat(missingExpectedDestination(history).verdict()).isEqualTo(PASS);
        assertThat(acknowledgedBeforeCompletion(history).verdict()).isEqualTo(PASS);
    }

    private static History withAdditionalEvent(History partial, String additionalEvent) {
        List<HistoryEvent> events = new ArrayList<>(partial.events());
        events.add(read(additionalEvent).events().getFirst());
        return new History(partial.apiVersion(), partial.runId(), partial.completeness(), events);
    }

    private static void assertResult(Result result, Verdict verdict, String sequences) {
        assertThat(result.verdict()).isEqualTo(verdict);
        assertThat(result.passed()).isEqualTo(verdict == PASS ? 1 : 0);
        assertThat(result.failed()).isEqualTo(verdict == FAIL ? 1 : 0);
        assertThat(result.inconclusive()).isEqualTo(verdict == INCONCLUSIVE ? 1 : 0);
        assertThat(result.records()).singleElement().satisfies(record -> {
            assertThat(record.verdict()).isEqualTo(verdict);
            assertThat(record.eventSequences()).containsExactly(Arrays.stream(sequences.split(","))
                    .map(Integer::valueOf).toArray(Integer[]::new));
        });
    }

    private static History fixture(String name) {
        return new HistoryReader().read(DeliveryChecksTest.class.getResourceAsStream("/history/" + name + ".json"), name);
    }

    private static History read(String events) {
        String content = """
                {"apiVersion":"streamjack.dev/history/v1alpha1","runId":"test",
                 "completeness":{"status":"COMPLETE","reasons":[]},"events":[%s]}
                """.formatted(events);
        return new HistoryReader().read(new ByteArrayInputStream(content.getBytes(StandardCharsets.UTF_8)), "test");
    }
}
