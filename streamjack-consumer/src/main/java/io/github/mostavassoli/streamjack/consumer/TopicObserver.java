package io.github.mostavassoli.streamjack.consumer;

import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import java.util.function.Consumer;
import org.apache.kafka.clients.consumer.CloseOptions;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.InterruptException;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;

/** Independent reader, never a member of the group under test. */
final class TopicObserver implements AutoCloseable {
    private static final Duration IO_WAIT = Duration.ofSeconds(5);
    private static final long POLL = Duration.ofMillis(200).toNanos();
    private final KafkaConsumer<byte[], byte[]> reader;
    private final Map<TopicPartition, Long> cursors;

    TopicObserver(String bootstrap, Map<TopicPartition, Long> baseline) {
        reader = new KafkaConsumer<>(Map.of("bootstrap.servers", bootstrap,
                "key.deserializer", ByteArrayDeserializer.class.getName(),
                "value.deserializer", ByteArrayDeserializer.class.getName(),
                "enable.auto.commit", false, "allow.auto.create.topics", false,
                "auto.offset.reset", "none", "isolation.level", "read_committed"));
        cursors = new HashMap<>(baseline);
        reader.assign(baseline.keySet());
    }

    boolean drain(Map<TopicPartition, Long> ends, long deadline, Consumer<ConsumerRecord<byte[], byte[]>> observe)
            throws InterruptedException {
        // A poll can pass the snapshot; rewind to its boundary for the next snapshot instead of losing records.
        cursors.forEach(reader::seek);
        try {
            while (!reached(ends)) {
                long remaining = deadline - System.nanoTime();
                if (remaining <= 0) {
                    return false;
                }
                reader.poll(Duration.ofNanos(Math.min(remaining, POLL))).forEach(record -> {
                    var partition = new TopicPartition(record.topic(), record.partition());
                    if (record.offset() >= cursors.get(partition) && record.offset() < ends.get(partition)) {
                        observe.accept(record);
                    }
                });
                for (var end : ends.entrySet()) {
                    long budget = deadline - System.nanoTime();
                    if (budget <= 0) {
                        return false;
                    }
                    var partition = end.getKey();
                    long position = reader.position(partition, Duration.ofNanos(Math.min(budget, POLL)));
                    cursors.put(partition, Math.min(end.getValue(), position));
                }
            }
            return true;
        } catch (InterruptException interrupted) {
            throw new InterruptedException("Interrupted while draining destination topics");
        } catch (KafkaException notDrained) {
            return false;
        }
    }

    private boolean reached(Map<TopicPartition, Long> ends) {
        return ends.entrySet().stream().allMatch(end -> cursors.get(end.getKey()) >= end.getValue());
    }

    @Override
    public void close() {
        reader.close(CloseOptions.timeout(IO_WAIT));
    }
}
