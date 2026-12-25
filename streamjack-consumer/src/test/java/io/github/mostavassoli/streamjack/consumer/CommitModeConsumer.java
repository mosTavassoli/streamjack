package io.github.mostavassoli.streamjack.consumer;

import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;

/**
 * Copies records, and commits each one before its work ({@code early}), finished work about once a second
 * ({@code timer}), or nothing at all ({@code never}).
 *
 * <p>Arguments: mode, bootstrap, input topic, output topic, group.
 */
public final class CommitModeConsumer {
    private CommitModeConsumer() {
    }

    public static void main(String[] args) throws Exception {
        String mode = args[0];
        var settings = new HashMap<String, Object>(Map.of("bootstrap.servers", args[1], "group.id", args[4],
                "auto.offset.reset", "earliest", "session.timeout.ms", 6000, "heartbeat.interval.ms", 1000,
                "key.deserializer", StringDeserializer.class.getName(),
                "value.deserializer", StringDeserializer.class.getName()));
        settings.put("enable.auto.commit", mode.equals("timer"));
        settings.put("auto.commit.interval.ms", 1000);
        settings.put("max.poll.records", 1);
        try (var consumer = new KafkaConsumer<String, String>(settings);
             var producer = new KafkaProducer<String, String>(Map.of("bootstrap.servers", args[1], "acks", "all",
                     "key.serializer", StringSerializer.class.getName(),
                     "value.serializer", StringSerializer.class.getName()))) {
            consumer.subscribe(List.of(args[2]));
            while (true) {
                for (var record : consumer.poll(Duration.ofMillis(200))) {
                    if (mode.equals("early")) {
                        consumer.commitSync(Map.of(new TopicPartition(record.topic(), record.partition()),
                                new OffsetAndMetadata(record.offset() + 1)));
                    }
                    Thread.sleep(200);
                    producer.send(new ProducerRecord<>(args[3], record.key(), record.value())).get();
                }
            }
        }
    }
}
