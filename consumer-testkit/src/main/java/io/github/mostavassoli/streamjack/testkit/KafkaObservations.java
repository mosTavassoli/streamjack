package io.github.mostavassoli.streamjack.testkit;

import java.time.Duration;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeoutException;
import java.util.function.LongSupplier;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.TopicPartition;

import static java.util.concurrent.TimeUnit.NANOSECONDS;

public final class KafkaObservations {

    private KafkaObservations() {
    }

    /** Returns the committed next offset, or null if the group has no commit for this partition. */
    public static Long committedOffset(Admin admin, String group, TopicPartition partition, Duration wait)
            throws InterruptedException, ExecutionException, TimeoutException {
        var metadata = admin.listConsumerGroupOffsets(group).partitionsToOffsetAndMetadata()
                .get(wait.toNanos(), NANOSECONDS).get(partition);
        return metadata == null ? null : metadata.offset();
    }

    /**
     * Polls an already positioned consumer until it reaches the observed end or the nanoTime deadline expires.
     * The caller supplies its position lookup and decides which records in each batch count as evidence.
     *
     * @return whether the observed end was reached
     */
    public static <K, V> boolean scan(Consumer<K, V> consumer, long position, long end, long deadline,
            Duration pollWait, LongSupplier nextPosition, java.util.function.Consumer<ConsumerRecord<K, V>> observe) {
        while (position < end && System.nanoTime() - deadline < 0) {
            consumer.poll(pollWait).forEach(observe);
            position = nextPosition.getAsLong();
        }
        return position >= end;
    }
}
