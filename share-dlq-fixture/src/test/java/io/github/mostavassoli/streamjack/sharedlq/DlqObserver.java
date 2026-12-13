package io.github.mostavassoli.streamjack.sharedlq;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.Headers;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * Step 4 of the study: reads a DLQ topic independently (directly assigned, no group) from the beginning up to the
 * broker end offset, and correlates rows to the study record by the {@code __dlq.errors.*} coordinate headers,
 * never by key. A drain that does not reach the end offset is reported as incomplete, never as an empty DLQ.
 */
final class DlqObserver {
    static final String TOPIC = "__dlq.errors.topic";
    static final String PARTITION = "__dlq.errors.partition";
    static final String OFFSET = "__dlq.errors.offset";
    static final String GROUP = "__dlq.errors.group";
    static final String DELIVERY_COUNT = "__dlq.errors.delivery.count";
    static final String MESSAGE = "__dlq.errors.message";
    static final String STUDY_HEADER = "study-trial";

    enum Outcome { NO_ROW, HEADERS_ONLY, MATCHING, NONMATCHING, DUPLICATE }

    private DlqObserver() {
    }

    /** Drains the single-partition DLQ topic up to its end offset, bounded by {@code timeout}. */
    static Drain drain(String bootstrap, String dlqTopic, Duration timeout) {
        Map<String, Object> config = Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap,
                ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false",
                ConsumerConfig.MAX_PARTITION_FETCH_BYTES_CONFIG, Integer.toString(2 * 1024 * 1024),
                ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName(),
                ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        var partition = new TopicPartition(dlqTopic, 0);
        List<Row> rows = new ArrayList<>();
        // The bound covers the whole drain, including the end-offset lookup; every wait is capped by what is left.
        long deadline = System.nanoTime() + timeout.toNanos();
        long end = -1;
        long position = -1;
        try (var consumer = new KafkaConsumer<byte[], byte[]>(config)) {
            consumer.assign(List.of(partition));
            consumer.seekToBeginning(List.of(partition));
            end = consumer.endOffsets(List.of(partition), remaining(deadline)).get(partition);
            position = consumer.position(partition, remaining(deadline));
            while (position < end) {
                for (ConsumerRecord<byte[], byte[]> record : consumer.poll(min(remaining(deadline),
                        Duration.ofMillis(500)))) {
                    rows.add(row(record.offset(), record.key(), record.value(), record.headers()));
                }
                position = consumer.position(partition, remaining(deadline));
            }
            boolean onTime = System.nanoTime() <= deadline;
            return new Drain(dlqTopic, end, position, onTime, List.copyOf(rows));
        } catch (org.apache.kafka.common.errors.TimeoutException late) {
            return new Drain(dlqTopic, end, position, false, List.copyOf(rows));
        }
    }

    /** Time left until {@code deadline}; throws Kafka's TimeoutException once it has passed. */
    private static Duration remaining(long deadline) {
        long left = deadline - System.nanoTime();
        if (left <= 0) {
            throw new org.apache.kafka.common.errors.TimeoutException("drain deadline passed");
        }
        return Duration.ofNanos(left);
    }

    private static Duration min(Duration a, Duration b) {
        return a.compareTo(b) <= 0 ? a : b;
    }

    static Row row(long dlqOffset, byte[] key, byte[] value, Headers headers) {
        List<String> problems = new ArrayList<>();
        String topic = single(headers, TOPIC, problems);
        Long partition = number(single(headers, PARTITION, problems), PARTITION, problems);
        Long offset = number(single(headers, OFFSET, problems), OFFSET, problems);
        String group = optional(headers, GROUP, problems);
        Long deliveryCount = number(optional(headers, DELIVERY_COUNT, problems), DELIVERY_COUNT, problems);
        String message = optional(headers, MESSAGE, problems);
        boolean studyHeader = headers.lastHeader(STUDY_HEADER) != null;
        return new Row(dlqOffset, topic, partition, offset, group, deliveryCount, message,
                key == null ? null : ShareRejector.sha256(key), value == null ? null : ShareRejector.sha256(value),
                value == null ? 0 : value.length, studyHeader, List.copyOf(problems));
    }

    /**
     * Classifies the DLQ evidence for one source record. Rows with malformed coordinates never count as "no row":
     * they make the result {@code NONMATCHING} so a broken observation cannot look like a clean absence.
     */
    static Classification classify(Drain drain, ShareRejector.Source source, String group, boolean dedicatedTopic) {
        List<Row> correlated = new ArrayList<>();
        List<Row> malformed = new ArrayList<>();
        for (Row row : drain.rows()) {
            if (!row.problems().isEmpty()) {
                malformed.add(row);
            } else if (source.topic().equals(row.topic()) && row.partition() == source.partition()
                    && row.offset() == source.offset()
                    && (group.equals(row.group()) || (row.group() == null && dedicatedTopic))) {
                correlated.add(row);
            }
        }
        Outcome outcome;
        if (!malformed.isEmpty()) {
            outcome = Outcome.NONMATCHING;
        } else if (correlated.isEmpty()) {
            outcome = Outcome.NO_ROW;
        } else if (correlated.size() > 1) {
            outcome = Outcome.DUPLICATE;
        } else {
            Row row = correlated.getFirst();
            if (row.keySha256() == null && row.valueSha256() == null) {
                outcome = Outcome.HEADERS_ONLY;
            } else if (source.keySha256().equals(row.keySha256()) && source.valueSha256().equals(row.valueSha256())) {
                outcome = Outcome.MATCHING;
            } else {
                outcome = Outcome.NONMATCHING;
            }
        }
        return new Classification(outcome, drain.complete(), List.copyOf(correlated), List.copyOf(malformed));
    }

    private static String single(Headers headers, String name, List<String> problems) {
        List<String> values = values(headers, name);
        if (values.size() != 1) {
            problems.add(name + " present " + values.size() + " times");
            return null;
        }
        return values.getFirst();
    }

    private static String optional(Headers headers, String name, List<String> problems) {
        List<String> values = values(headers, name);
        if (values.size() > 1) {
            problems.add(name + " present " + values.size() + " times");
            return null;
        }
        return values.isEmpty() ? null : values.getFirst();
    }

    private static List<String> values(Headers headers, String name) {
        List<String> values = new ArrayList<>();
        for (Header header : headers.headers(name)) {
            values.add(header.value() == null ? "" : new String(header.value(), StandardCharsets.UTF_8));
        }
        return values;
    }

    private static Long number(String text, String name, List<String> problems) {
        if (text == null) {
            return null;
        }
        try {
            return Long.parseLong(text);
        } catch (NumberFormatException e) {
            problems.add(name + " is not a number");
            return null;
        }
    }

    record Row(long dlqOffset, String topic, Long partition, Long offset, String group, Long deliveryCount,
               String message, String keySha256, String valueSha256, int valueBytes, boolean studyHeaderCopied,
               List<String> problems) {
    }

    /** {@code complete}: the reader reached {@code endOffset}. An incomplete drain is never an empty DLQ. */
    record Drain(String topic, long endOffset, long position, boolean complete, List<Row> rows) {
    }

    record Classification(Outcome outcome, boolean drainComplete, List<Row> correlated, List<Row> malformed) {
    }
}
