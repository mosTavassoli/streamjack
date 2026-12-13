package io.github.mostavassoli.streamjack.testkit;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.MockConsumer;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

class KafkaObservationsTest {

    private static final TopicPartition DLQ = new TopicPartition("dlq", 0);
    private static final Duration POLL = Duration.ofMillis(200);

    @Test
    void visitsEachBatchAndLeavesRecordSelectionToCaller() {
        try (var consumer = new MockConsumer<String, String>("none")) {
            consumer.assign(List.of(DLQ));
            consumer.seek(DLQ, 2);
            consumer.schedulePollTask(() -> consumer.addRecord(record(2, "first")));
            consumer.schedulePollTask(() -> {
                consumer.addRecord(record(3, "second"));
                consumer.addRecord(record(4, "past-snapshot"));
            });
            List<String> keys = new ArrayList<>();
            boolean reachedEnd = KafkaObservations.scan(consumer, 2, 4,
                    System.nanoTime() + Duration.ofSeconds(5).toNanos(), POLL, () -> consumer.position(DLQ),
                    record -> keys.add(record.key()));
            assertTrue(reachedEnd);
            assertEquals(List.of("first", "second", "past-snapshot"), keys);
            assertEquals(POLL, consumer.lastPollTimeout());
        }
    }

    @Test
    void expiredScanIsIncompleteUnlessAlreadyAtEnd() {
        try (var consumer = new MockConsumer<String, String>("none")) {
            consumer.schedulePollTask(() -> fail("scan must not poll"));
            long deadline = System.nanoTime() - 1;
            assertFalse(KafkaObservations.scan(consumer, 2, 3, deadline, POLL,
                    () -> fail("position must not be queried"), record -> fail("unexpected record")));
            assertTrue(KafkaObservations.scan(consumer, 3, 3, deadline, POLL,
                    () -> fail("position must not be queried"), record -> fail("unexpected record")));
        }
    }

    private static ConsumerRecord<String, String> record(long offset, String key) {
        return new ConsumerRecord<>(DLQ.topic(), DLQ.partition(), offset, key, "");
    }
}
