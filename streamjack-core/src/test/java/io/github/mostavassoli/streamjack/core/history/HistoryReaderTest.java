package io.github.mostavassoli.streamjack.core.history;

import java.io.ByteArrayInputStream;
import java.nio.charset.StandardCharsets;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class HistoryReaderTest {

    private static final String HISTORY = """
            {"apiVersion":"streamjack.dev/history/v1alpha1","runId":"run",
             "completeness":{"status":"COMPLETE","reasons":[]},"events":[%s]}
            """;
    private static final String EVENT = """
            {"sequence":1,"type":"PRODUCED","recordId":"r","source":"fixture"}
            """;

    @Test
    void readsRetryCoordinatesSeparately() {
        History history = new HistoryReader().read(
                getClass().getResourceAsStream("/history/retry-committed-process-stopped.json"), "fixture");
        HistoryEvent retry = history.events().get(1);
        assertThat(retry.coordinates()).isEqualTo(new HistoryEvent.Coordinates("input", 0, 100L));
        assertThat(retry.retryCoordinates()).isEqualTo(new HistoryEvent.Coordinates("retry", 2, 7L));
        assertThat(history.events().get(2).offset()).isEqualTo(8);
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', textBlock = """
            "reasons":[] | "reasons":[],"extra":false | Unrecognized field "extra"
            "source":"fixture" | "source":"fixture","extra":false | events[0].extra
            "source":"fixture" | "source":"fixture","source":"duplicate" | Duplicate field 'source'
            "sequence":1 | "sequence":1,"sequence":2 | Duplicate field 'sequence'
            v1alpha1 | v1alpha2 | apiVersion must be streamjack.dev/history/v1alpha1
            "sequence":1, | | sequence is required
            "type":"PRODUCED", | | type is required
            "recordId":"r", | | recordId must be a nonblank string
            ,"source":"fixture" | | source must be a nonblank string
            ,"runId":"run" | | runId must be a nonblank string
            "sequence":1 | "sequence":"1" | events[0].sequence
            "sequence":1 | "sequence":1.5 | events[0].sequence
            "PRODUCED" | 1 | events[0].type
            "PRODUCED" | "HANDLER_FINISHED" | outcome is required
            "PRODUCED" | "SHARE_ACK" | ackType is required
            "PRODUCED" | "OFFSET_COMMITTED" | OFFSET_COMMITTED requires
            "status":"COMPLETE" | "status":"PARTIAL" | completeness.reasons
            """)
    void rejectsMalformedFields(String before, String after, String message) {
        assertInvalid(HISTORY.formatted(EVENT).replace(before, after == null ? "" : after), message);
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 1})
    void rejectsNonIncreasingSequence(int second) {
        assertInvalid(HISTORY.formatted(EVENT + "," + EVENT.replace(":1", ":" + second)),
                "events[1].sequence must be strictly increasing");
    }

    @Test
    void rejectsNanosContradictingSameSourceSequenceEvenAcrossUntimedEvents() {
        assertInvalid(HISTORY.formatted("""
                {"sequence":1,"type":"PRODUCED","recordId":"r","source":"fixture","monotonicNanos":20},
                {"sequence":2,"type":"PRODUCED","recordId":"s","source":"fixture"},
                {"sequence":3,"type":"PRODUCED","recordId":"t","source":"fixture","monotonicNanos":10}
                """), "events[2].monotonicNanos contradicts sequence order for source fixture");
    }

    @Test
    void rejectsTrailingDocuments() {
        assertInvalid(HISTORY.formatted(EVENT) + "{}", "Trailing token");
    }

    @Test
    void rejectsMissingEvents() {
        assertInvalid("""
                {"apiVersion":"streamjack.dev/history/v1alpha1","runId":"run",
                 "completeness":{"status":"COMPLETE","reasons":[]}}
                """, "events is required");
    }

    private static void assertInvalid(String content, String message) {
        assertThatThrownBy(() -> new HistoryReader().read(
                new ByteArrayInputStream(content.getBytes(StandardCharsets.UTF_8)), "test history"))
                .isInstanceOf(HistoryReader.HistoryException.class)
                .hasMessageStartingWith("test history: ")
                .hasMessageContaining(message);
    }
}
