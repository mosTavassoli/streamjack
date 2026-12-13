package io.github.mostavassoli.streamjack.sharedlq;

import org.apache.kafka.common.compress.Compression;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.apache.kafka.common.record.internal.MemoryRecords;
import org.apache.kafka.common.record.internal.SimpleRecord;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;

import static org.junit.jupiter.api.Assertions.assertTrue;

class ShareDlqFixtureTest {
    @Test
    void mandatoryContextAloneExceedsL2eLimitButFitsL2cLimit() {
        Header[] headers = {
            header("__dlq.errors.topic", "input"),
            header("__dlq.errors.partition", "0"),
            header("__dlq.errors.offset", "0")
        };
        int bytes = MemoryRecords.withRecords(Compression.NONE, new SimpleRecord(0L, (byte[]) null, null, headers))
                .sizeInBytes();
        assertTrue(bytes > ShareDlqFixture.Arm.L2e.dlqMaxBytes);
        assertTrue(bytes < ShareDlqFixture.Arm.L2c.dlqMaxBytes);
    }

    private static Header header(String name, String value) {
        return new RecordHeader(name, value.getBytes(StandardCharsets.UTF_8));
    }
}
