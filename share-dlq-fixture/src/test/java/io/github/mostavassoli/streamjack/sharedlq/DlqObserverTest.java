package io.github.mostavassoli.streamjack.sharedlq;

import org.apache.kafka.common.header.internals.RecordHeaders;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.List;

import static io.github.mostavassoli.streamjack.sharedlq.DlqObserver.Outcome.DUPLICATE;
import static io.github.mostavassoli.streamjack.sharedlq.DlqObserver.Outcome.HEADERS_ONLY;
import static io.github.mostavassoli.streamjack.sharedlq.DlqObserver.Outcome.MATCHING;
import static io.github.mostavassoli.streamjack.sharedlq.DlqObserver.Outcome.NONMATCHING;
import static io.github.mostavassoli.streamjack.sharedlq.DlqObserver.Outcome.NO_ROW;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class DlqObserverTest {
    private static final String TRIAL = "00000000-0000-0000-0000-000000000001";
    private static final byte[] KEY = TRIAL.getBytes(StandardCharsets.US_ASCII);
    private static final byte[] VALUE = ShareRejector.payload(256);
    private static final ShareRejector.Source SOURCE = new ShareRejector.Source("input-t", 0, 7, VALUE.length,
            ShareRejector.sha256(KEY), ShareRejector.sha256(VALUE));

    @Test
    void noRowsIsNoRowOnlyWhenTheDrainIsReported() {
        var result = DlqObserver.classify(drain(true), SOURCE, "g", true);
        assertEquals(NO_ROW, result.outcome());
        assertTrue(result.drainComplete());
        assertFalse(DlqObserver.classify(drain(false), SOURCE, "g", true).drainComplete());
    }

    @Test
    void headersOnlyMatchingAndNonmatchingRows() {
        assertEquals(HEADERS_ONLY, classify(row(0, null, null, coordinates("input-t", "0", "7", "g"))));
        assertEquals(MATCHING, classify(row(0, KEY, VALUE, coordinates("input-t", "0", "7", "g"))));
        assertEquals(NONMATCHING, classify(row(0, KEY, ShareRejector.payload(255),
                coordinates("input-t", "0", "7", "g"))));
    }

    @Test
    void twoDistinctRowsForTheSameSourceAreDuplicates() {
        var headers = coordinates("input-t", "0", "7", "g");
        assertEquals(DUPLICATE, DlqObserver.classify(drain(true, row(0, null, null, headers),
                row(1, null, null, headers)), SOURCE, "g", true).outcome());
    }

    @Test
    void rowsForOtherRecordsOrGroupsDoNotCorrelate() {
        assertEquals(NO_ROW, classify(row(0, KEY, VALUE, coordinates("input-t", "0", "8", "g"))));
        assertEquals(NO_ROW, classify(row(0, KEY, VALUE, coordinates("other", "0", "7", "g"))));
        assertEquals(NO_ROW, classify(row(0, KEY, VALUE, coordinates("input-t", "0", "7", "other-group"))));
    }

    @Test
    void anOmittedGroupCorrelatesOnlyOnADedicatedTopic() {
        var row = row(0, null, null, coordinates("input-t", "0", "7", null));
        assertEquals(HEADERS_ONLY, DlqObserver.classify(drain(true, row), SOURCE, "g", true).outcome());
        assertEquals(NO_ROW, DlqObserver.classify(drain(true, row), SOURCE, "g", false).outcome());
    }

    @Test
    void malformedCoordinatesAreNeverAnAbsence() {
        var missingOffset = coordinates("input-t", "0", null, "g");
        var duplicateTopic = coordinates("input-t", "0", "7", "g");
        duplicateTopic.add(DlqObserver.TOPIC, "input-t".getBytes(StandardCharsets.UTF_8));
        var badPartition = coordinates("input-t", "zero", "7", "g");
        for (var headers : List.of(missingOffset, duplicateTopic, badPartition)) {
            var row = row(0, null, null, headers);
            assertFalse(row.problems().isEmpty(), row.toString());
            assertEquals(NONMATCHING, classify(row));
        }
    }

    @Test
    void recordsWhetherTheOriginalApplicationHeaderWasCopied() {
        var headers = coordinates("input-t", "0", "7", "g");
        assertFalse(row(0, KEY, VALUE, headers).studyHeaderCopied());
        headers.add(DlqObserver.STUDY_HEADER, KEY);
        assertTrue(row(0, KEY, VALUE, headers).studyHeaderCopied());
    }

    private static DlqObserver.Outcome classify(DlqObserver.Row row) {
        return DlqObserver.classify(drain(true, row), SOURCE, "g", true).outcome();
    }

    private static DlqObserver.Row row(long offset, byte[] key, byte[] value, RecordHeaders headers) {
        return DlqObserver.row(offset, key, value, headers);
    }

    private static DlqObserver.Drain drain(boolean complete, DlqObserver.Row... rows) {
        return new DlqObserver.Drain("dlq.t", rows.length, complete ? rows.length : 0, complete, List.of(rows));
    }

    private static RecordHeaders coordinates(String topic, String partition, String offset, String group) {
        var headers = new RecordHeaders();
        for (String[] pair : new String[][] {{DlqObserver.TOPIC, topic}, {DlqObserver.PARTITION, partition},
                {DlqObserver.OFFSET, offset}, {DlqObserver.GROUP, group}}) {
            if (pair[1] != null) {
                headers.add(pair[0], pair[1].getBytes(StandardCharsets.UTF_8));
            }
        }
        return headers;
    }
}
