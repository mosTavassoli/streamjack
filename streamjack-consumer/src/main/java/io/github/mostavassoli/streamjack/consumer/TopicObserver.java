package io.github.mostavassoli.streamjack.consumer;

import io.github.mostavassoli.streamjack.testkit.KafkaObservations;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;
import org.apache.kafka.clients.consumer.CloseOptions;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;

/** Independent reader, never a member of the group under test. */
final class TopicObserver implements AutoCloseable {
    private static final Duration IO_WAIT = Duration.ofSeconds(5);
    private static final Duration POLL = Duration.ofMillis(200);
    private final KafkaConsumer<byte[], byte[]> reader;

    TopicObserver(String bootstrap) {
        reader = new KafkaConsumer<>(Map.of("bootstrap.servers", bootstrap,
                "key.deserializer", ByteArrayDeserializer.class.getName(),
                "value.deserializer", ByteArrayDeserializer.class.getName(),
                "enable.auto.commit", false, "allow.auto.create.topics", false, "isolation.level", "read_committed"));
    }

    void requireFresh(String topic) {
        var partition = new TopicPartition(topic, 0);
        if (reader.partitionsFor(topic, IO_WAIT).size() != 1
                || reader.endOffsets(List.of(partition), IO_WAIT).get(partition) != 0L) {
            throw new IllegalArgumentException("Demo requires an empty single-partition topic: " + topic);
        }
    }

    boolean scan(TopicPartition partition, Consumer<ConsumerRecord<byte[], byte[]>> observe) {
        var partitions = List.of(partition);
        reader.assign(partitions);
        long end = reader.endOffsets(partitions, IO_WAIT).get(partition);
        reader.seek(partition, 0);
        return KafkaObservations.scan(reader, 0, end, System.nanoTime() + IO_WAIT.toNanos(), POLL,
                () -> reader.position(partition, POLL), record -> {
                    if (record.offset() < end) {
                        observe.accept(record);
                    }
                });
    }

    @Override
    public void close() {
        reader.close(CloseOptions.timeout(IO_WAIT));
    }
}
