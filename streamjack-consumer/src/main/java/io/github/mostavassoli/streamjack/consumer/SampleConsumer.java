package io.github.mostavassoli.streamjack.consumer;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;

/** Quickstart app. Runs in a separate JVM and has no dependency on the runner. */
public final class SampleConsumer {
    private SampleConsumer() {
    }

    public static void main(String[] args) throws Exception {
        if (args.length != 5) {
            throw new IllegalArgumentException("Usage: SampleConsumer <bootstrap> <input> <output> <dlq> <group>");
        }
        try (var consumer = new KafkaConsumer<String, String>(Map.of(
                "bootstrap.servers", args[0], "group.id", args[4], "group.protocol", "classic",
                "enable.auto.commit", false, "auto.offset.reset", "earliest",
                "session.timeout.ms", 6000, "heartbeat.interval.ms", 1000,
                "key.deserializer", StringDeserializer.class.getName(),
                "value.deserializer", StringDeserializer.class.getName()));
             var producer = new KafkaProducer<String, String>(Map.of(
                     "bootstrap.servers", args[0], "acks", "all",
                     "key.serializer", StringSerializer.class.getName(),
                     "value.serializer", StringSerializer.class.getName()))) {
            consumer.subscribe(List.of(args[1]));
            while (true) {
                for (var record : consumer.poll(Duration.ofMillis(200))) {
                    String destination = record.value().startsWith("fail") ? args[3] : args[2];
                    producer.send(new ProducerRecord<>(destination, record.key(), record.value())).get(5, TimeUnit.SECONDS);
                    consumer.commitSync(Map.of(new TopicPartition(record.topic(), record.partition()),
                            new OffsetAndMetadata(record.offset() + 1)), Duration.ofSeconds(5));
                }
            }
        }
    }
}
