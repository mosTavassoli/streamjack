package io.github.mostavassoli.streamjack.consumer;

import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.DriverManager;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;

/**
 * An app that stores each record's key in a table. {@code early} commits before it stores, {@code late} commits after,
 * and {@code safe} commits after and stores a key only once. The first instance hangs at the record {@code hit},
 * between the two steps.
 *
 * <p>Arguments: mode, bootstrap, input topic, group, JDBC URL, marker file.
 */
public final class DatabaseConsumer {
    private DatabaseConsumer() {
    }

    public static void main(String[] args) throws Exception {
        boolean early = args[0].equals("early");
        String insert = "INSERT INTO " + args[0] + " VALUES (?)" + (args[0].equals("safe") ? " ON CONFLICT DO NOTHING" : "");
        try (var consumer = new KafkaConsumer<String, String>(Map.of("bootstrap.servers", args[1], "group.id", args[3],
                "enable.auto.commit", false, "auto.offset.reset", "earliest",
                "session.timeout.ms", 6000, "heartbeat.interval.ms", 1000,
                "key.deserializer", StringDeserializer.class.getName(),
                "value.deserializer", StringDeserializer.class.getName()));
             var database = DriverManager.getConnection(args[4], "test", "test");
             var statement = database.prepareStatement(insert)) {
            consumer.subscribe(List.of(args[2]));
            while (true) {
                for (var record : consumer.poll(Duration.ofMillis(200))) {
                    var next = Map.of(new TopicPartition(record.topic(), record.partition()),
                            new OffsetAndMetadata(record.offset() + 1));
                    if (early) {
                        consumer.commitSync(next);
                        hangOnce(record.key(), Path.of(args[5]));
                    }
                    statement.setString(1, record.key());
                    statement.executeUpdate();
                    if (!early) {
                        hangOnce(record.key(), Path.of(args[5]));
                        consumer.commitSync(next);
                    }
                }
            }
        }
    }

    private static void hangOnce(String key, Path marker) throws Exception {
        if (key.equals("hit") && !Files.exists(marker)) {
            Files.createFile(marker);
            Thread.sleep(Duration.ofHours(1));
        }
    }
}
