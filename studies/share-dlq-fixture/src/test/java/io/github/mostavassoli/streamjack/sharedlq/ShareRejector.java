package io.github.mostavassoli.streamjack.sharedlq;

import org.apache.kafka.clients.consumer.AcknowledgeType;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaShareConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.TopicIdPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;

import java.security.MessageDigest;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.TreeMap;
import java.util.concurrent.TimeUnit;

/**
 * Step 3 of the study: an external share consumer that produces one source record, acquires it once in the
 * study's group and rejects it explicitly. It records what the client itself saw. A successful commit result is
 * not proof that the DLQ write or the archival finished: that terminal evidence is collected separately.
 */
final class ShareRejector {
    private ShareRejector() {
    }

    /** Synthetic payload: {@code size} bytes of a fixed pattern, so the digest is reproducible. */
    static byte[] payload(int size) {
        byte[] bytes = new byte[size];
        for (int i = 0; i < size; i++) {
            bytes[i] = (byte) ('a' + i % 26);
        }
        return bytes;
    }

    /** Key and the {@code study-trial} header both carry the 36-byte ASCII trial UUID, as the plan fixes. */
    static Source produce(String bootstrap, String topic, String trialId, byte[] value) throws Exception {
        byte[] key = trialId.getBytes(java.nio.charset.StandardCharsets.US_ASCII);
        Map<String, Object> config = Map.of(
                ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap,
                ProducerConfig.ACKS_CONFIG, "all",
                // The plan requires a single uncompressed record so the DLQ copy budget applies to it alone.
                ProducerConfig.COMPRESSION_TYPE_CONFIG, "none",
                ProducerConfig.LINGER_MS_CONFIG, "0",
                ProducerConfig.MAX_REQUEST_SIZE_CONFIG, Integer.toString(2 * 1024 * 1024),
                ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName(),
                ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        try (var producer = new KafkaProducer<byte[], byte[]>(config)) {
            var record = new ProducerRecord<>(topic, 0, key, value);
            record.headers().add("study-trial", key);
            var metadata = producer.send(record).get(30, TimeUnit.SECONDS);
            return new Source(metadata.topic(), metadata.partition(), metadata.offset(), value.length,
                    sha256(key), sha256(value));
        }
    }

    /**
     * Polls until the source record is acquired, rejects it, and commits. Records every delivery seen, so an
     * unexpected extra delivery is evidence, not noise.
     */
    static Rejection rejectFirst(String bootstrap, String group, Source source, Duration timeout) {
        Map<String, Object> config = Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap,
                ConsumerConfig.GROUP_ID_CONFIG, group,
                ConsumerConfig.SHARE_ACKNOWLEDGEMENT_MODE_CONFIG, "explicit",
                ConsumerConfig.MAX_PARTITION_FETCH_BYTES_CONFIG, Integer.toString(2 * 1024 * 1024),
                ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName(),
                ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        List<Delivery> deliveries = new ArrayList<>();
        try (var consumer = new KafkaShareConsumer<byte[], byte[]>(config)) {
            consumer.subscribe(List.of(source.topic()));
            long deadline = System.nanoTime() + timeout.toNanos();
            while (System.nanoTime() < deadline) {
                for (ConsumerRecord<byte[], byte[]> record : consumer.poll(Duration.ofMillis(500))) {
                    boolean target = record.partition() == source.partition() && record.offset() == source.offset();
                    deliveries.add(new Delivery(record.partition(), record.offset(),
                            record.deliveryCount().map(Short::intValue).orElse(null), target));
                    // Only the study record is rejected; anything else is released untouched and recorded.
                    consumer.acknowledge(record, target ? AcknowledgeType.REJECT : AcknowledgeType.RELEASE);
                }
                if (deliveries.stream().anyMatch(Delivery::target)) {
                    Map<String, String> results = new TreeMap<>();
                    consumer.commitSync(Duration.ofSeconds(30)).forEach((TopicIdPartition partition,
                            Optional<KafkaException> error) -> results.put(partition.topic() + "-"
                            + partition.partition(), error.map(e -> e.getClass().getSimpleName() + ": "
                            + e.getMessage()).orElse("OK")));
                    return new Rejection(true, List.copyOf(deliveries), results);
                }
            }
            return new Rejection(false, List.copyOf(deliveries), Map.of());
        }
    }

    static String sha256(byte[] bytes) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes));
        } catch (java.security.NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    record Source(String topic, int partition, long offset, int valueBytes, String keySha256, String valueSha256) {
    }

    record Delivery(int partition, long offset, Integer deliveryCount, boolean target) {
    }

    /** {@code commitResults}: per partition, "OK" or the client exception the commit reported. */
    record Rejection(boolean acquired, List<Delivery> deliveries, Map<String, String> commitResults) {
    }
}
