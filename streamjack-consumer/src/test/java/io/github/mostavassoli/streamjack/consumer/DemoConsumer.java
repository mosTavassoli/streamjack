package io.github.mostavassoli.streamjack.consumer;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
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
        String mode = System.getProperty("demo.mode", "");
        try (var consumer = new KafkaConsumer<String, String>(Map.of(
                "bootstrap.servers", bootstrap, "group.id", group, "group.protocol", "classic",
                "enable.auto.commit", false, "auto.offset.reset", "earliest",
                "session.timeout.ms", 6000, "heartbeat.interval.ms", 1000,
                "key.deserializer", StringDeserializer.class.getName(),
                "value.deserializer", StringDeserializer.class.getName()));
             var producer = new KafkaProducer<String, String>(Map.of(
                     "bootstrap.servers", bootstrap, "acks", "all",
                     "key.serializer", StringSerializer.class.getName(),
                     "value.serializer", StringSerializer.class.getName()));
             var transactions = "open-transaction".equals(mode) ? transactionalProducer(bootstrap) : null) {
            consumer.subscribe(List.of(input));
            while (stopSignal == null || !Files.exists(stopSignal)) {
                for (var record : consumer.poll(Duration.ofMillis(200))) {
                    if ("late-output".equals(mode) && record.key().equals("late")) {
                        pauseFirstInstance();
                        consumer.commitSync(Map.of(new TopicPartition(record.topic(), record.partition()),
                                new OffsetAndMetadata(record.offset() + 1)), Duration.ofSeconds(5));
                        Thread.sleep(Duration.ofSeconds(3));
                        producer.send(new ProducerRecord<>(output, record.key(), record.value())).get(5, TimeUnit.SECONDS);
                        continue;
                    }
                    if (transactions != null && record.key().equals("open")) {
                        transactions.initTransactions();
                        transactions.beginTransaction();
                        transactions.send(new ProducerRecord<>(output, record.key(), record.value()))
                                .get(5, TimeUnit.SECONDS);
                        // Deliberately leave this transaction open while committing the source separately.
                    } else if (!("missing".equals(mode) && record.key().equals("drop"))) {
                        String destination = record.value().startsWith("fail") ? dlq : output;
                        producer.send(new ProducerRecord<>(destination, record.key(), record.value()))
                                .get(5, TimeUnit.SECONDS);
                        if ("duplicate".equals(mode) && record.key().equals("duplicate")) {
                            pauseFirstInstance();
                        }
                    }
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

    private static void pauseFirstInstance() throws Exception {
        var barrier = Path.of(System.getProperty("demo.marker"));
        if (!Files.exists(barrier)) {
            Files.createFile(barrier);
            Thread.sleep(Duration.ofHours(1)); // First instance must be killed before committing.
        }
    }

    private static KafkaProducer<String, String> transactionalProducer(String bootstrap) {
        return new KafkaProducer<>(Map.of("bootstrap.servers", bootstrap,
                "transactional.id", "demo-open-" + UUID.randomUUID(), "transaction.timeout.ms", 120_000,
                "key.serializer", StringSerializer.class.getName(), "value.serializer", StringSerializer.class.getName()));
    }
}
