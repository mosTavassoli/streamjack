package io.github.mostavassoli.streamjack.consumer;

import java.nio.file.Files;
import java.nio.file.Path;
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

/** Bundled example, launched as its own JVM. It knows nothing about Streamjack or history. */
public final class DemoConsumer {
    private DemoConsumer() {
    }

    public static void main(String[] args) throws Exception {
        String bootstrap = args[0];
        String input = args[1];
        String output = args[2];
        String dlq = args[3];
        String group = args[4];
        Path stopSignal = args.length == 6 ? Path.of(args[5]) : null;
        try (var consumer = new KafkaConsumer<String, String>(Map.of(
                "bootstrap.servers", bootstrap, "group.id", group, "group.protocol", "classic",
                "enable.auto.commit", false, "auto.offset.reset", "earliest",
                "session.timeout.ms", 6000, "heartbeat.interval.ms", 1000,
                "key.deserializer", StringDeserializer.class.getName(),
                "value.deserializer", StringDeserializer.class.getName()));
             var producer = new KafkaProducer<String, String>(Map.of(
                     "bootstrap.servers", bootstrap, "acks", "all",
                     "key.serializer", StringSerializer.class.getName(),
                     "value.serializer", StringSerializer.class.getName()))) {
            consumer.subscribe(List.of(input));
            while (stopSignal == null || !Files.exists(stopSignal)) {
                for (var record : consumer.poll(Duration.ofMillis(200))) {
                    String destination = record.value().startsWith("fail") ? dlq : output;
                    producer.send(new ProducerRecord<>(destination, record.key(), record.value()))
                            .get(5, TimeUnit.SECONDS);
                    consumer.commitSync(Map.of(new TopicPartition(record.topic(), record.partition()),
                            new OffsetAndMetadata(record.offset() + 1)), Duration.ofSeconds(5));
                }
            }
        } finally {
            if (stopSignal != null) {
                Files.deleteIfExists(stopSignal);
            }
        }
    }
}
