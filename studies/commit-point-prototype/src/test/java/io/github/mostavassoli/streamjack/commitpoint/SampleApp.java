package io.github.mostavassoli.streamjack.commitpoint;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;

/** App under test. {@code safe} commits each record after its work; {@code early} commits before it. */
final class SampleApp {
    private SampleApp() {
    }

    public static void main(String[] args) throws Exception {
        boolean early = switch (args[0]) {
            case "early" -> true;
            case "safe" -> false;
            default -> throw new IllegalArgumentException(args[0]);
        };
        String bootstrap = args[1];
        String output = args[3];
        try (var consumer = new KafkaConsumer<String, String>(Map.of(
                "bootstrap.servers", bootstrap, "group.id", args[4], "enable.auto.commit", false,
                "auto.offset.reset", "earliest", "session.timeout.ms", 6000, "heartbeat.interval.ms", 1000,
                "key.deserializer", StringDeserializer.class.getName(),
                "value.deserializer", StringDeserializer.class.getName()));
             var producer = new KafkaProducer<String, String>(Map.of(
                     "bootstrap.servers", bootstrap, "acks", "all",
                     "key.serializer", StringSerializer.class.getName(),
                     "value.serializer", StringSerializer.class.getName()))) {
            consumer.subscribe(List.of(args[2]));
            while (true) {
                for (var record : consumer.poll(Duration.ofMillis(200))) {
                    var next = Map.of(new TopicPartition(record.topic(), record.partition()),
                            new OffsetAndMetadata(record.offset() + 1));
                    if (early) {
                        consumer.commitSync(next);
                    }
                    Thread.sleep(200);
                    producer.send(new ProducerRecord<>(output, record.key(), record.value())).get();
                    if (!early) {
                        consumer.commitSync(next);
                    }
                }
            }
        }
    }
}
