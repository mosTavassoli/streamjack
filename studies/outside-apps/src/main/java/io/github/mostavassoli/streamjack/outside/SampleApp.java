package io.github.mostavassoli.streamjack.outside;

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
 * Apps with known answers. {@code safe} commits each record after its work, {@code early} commits before it, and
 * {@code timer} lets the client commit finished work about once a second.
 *
 * <p>Arguments: mode, bootstrap, input topic, output topic, group, and optionally {@code once} to exit at the end of
 * the input.
 */
public final class SampleApp {
    private SampleApp() {
    }

    public static void main(String[] args) throws Exception {
        String mode = args[0];
        if (!List.of("safe", "early", "timer").contains(mode)) {
            throw new IllegalArgumentException(mode);
        }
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
            boolean once = args.length > 5 && args[5].equals("once");
            while (!once || !atEnd(consumer)) {
                for (var record : consumer.poll(Duration.ofMillis(200))) {
                    var next = Map.of(new TopicPartition(record.topic(), record.partition()),
                            new OffsetAndMetadata(record.offset() + 1));
                    if (mode.equals("early")) {
                        consumer.commitSync(next);
                    }
                    Thread.sleep(200);
                    producer.send(new ProducerRecord<>(args[3], record.key(), record.value())).get();
                    if (mode.equals("safe")) {
                        consumer.commitSync(next);
                    }
                }
            }
        }
    }

    /** False until partitions are assigned, which after a kill takes until the old member has timed out. */
    private static boolean atEnd(KafkaConsumer<String, String> consumer) {
        var assigned = consumer.assignment();
        return !assigned.isEmpty() && consumer.endOffsets(assigned).entrySet().stream()
                .allMatch(end -> consumer.position(end.getKey()) >= end.getValue());
    }
}
