package io.github.mostavassoli.streamjack.consumer;

import java.sql.DriverManager;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;

/** Disposable quickstart app. The commit-first mode is broken on purpose; do not copy it into a real consumer. */
public final class OrdersApp {
    private static final Duration IO_TIMEOUT = Duration.ofSeconds(5);

    private OrdersApp() {
    }

    public static void main(String[] args) throws Exception {
        if (args.length != 5 || !List.of("commit-first", "store-first").contains(args[0])) {
            throw new IllegalArgumentException(
                    "Usage: OrdersApp <commit-first|store-first> <bootstrap> <input> <group> <jdbc-url>");
        }
        boolean commitFirst = args[0].equals("commit-first");
        try (var consumer = new KafkaConsumer<String, String>(Map.of(
                "bootstrap.servers", args[1], "group.id", args[3], "group.protocol", "classic",
                "enable.auto.commit", false, "auto.offset.reset", "earliest",
                "session.timeout.ms", 6000, "heartbeat.interval.ms", 1000,
                "key.deserializer", StringDeserializer.class.getName(),
                "value.deserializer", StringDeserializer.class.getName()));
             var database = DriverManager.getConnection(args[4], "postgres", "streamjack-demo");
             var insert = database.prepareStatement("INSERT INTO orders (id) VALUES (?) ON CONFLICT (id) DO NOTHING")) {
            consumer.subscribe(List.of(args[2]));
            while (true) {
                var batch = consumer.poll(Duration.ofMillis(200));
                if (batch.isEmpty()) {
                    continue;
                }
                if (commitFirst) {
                    // Deliberate bug: Kafka now considers the whole batch done, though nothing has been stored yet.
                    consumer.commitSync(batch.nextOffsets(), IO_TIMEOUT);
                    // Give even a one-record batch a window when a crash would lose it.
                    Thread.sleep(Duration.ofSeconds(10));
                }
                for (var order : batch) {
                    Thread.sleep(Duration.ofMillis(500));
                    insert.setString(1, order.key());
                    insert.executeUpdate(); // Auto-commit is on: the insert is committed before this returns.
                    if (!commitFirst) {
                        consumer.commitSync(Map.of(new TopicPartition(order.topic(), order.partition()),
                                new OffsetAndMetadata(order.offset() + 1)), IO_TIMEOUT);
                    }
                }
            }
        }
    }
}
