package io.github.mostavassoli.streamjack.sample.followup;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.github.mostavassoli.streamjack.core.protocol.AgentProtocol;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.function.Predicate;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;

/** Produces tickets with explicit event and message ids, and reads the agent's evidence back from Kafka. */
final class FollowUpTestSupport {

    static final Duration WAIT = Duration.ofSeconds(45);
    static final String GROUP = "streamjack-sample-agent";
    private static final ObjectMapper JSON = new ObjectMapper();

    private FollowUpTestSupport() {
    }

    static String ticketId() {
        return "T-" + (100_000_000_000L + ThreadLocalRandom.current().nextLong(899_999_999_999L));
    }

    /** Sends a correlated ticket; {@code messageId} may be null. Returns the record's offset. */
    static long ticket(String bootstrap, String eventId, String ticketId, String body, String messageId)
            throws Exception {
        ObjectNode value = JSON.createObjectNode()
                .put("ticketId", ticketId)
                .put("customerId", "C-1001")
                .put("subject", "Callback request")
                .put("body", body);
        if (messageId != null) {
            value.put("messageId", messageId);
        }
        RecordHeaders headers = new RecordHeaders();
        headers.add(AgentProtocol.RUN_ID_HEADER, bytes(UUID.randomUUID().toString()));
        headers.add(AgentProtocol.EVENT_ID_HEADER, bytes(eventId));
        headers.add(AgentProtocol.ORIGIN_HEADER, bytes(AgentProtocol.RUNNER_ORIGIN));
        return send(bootstrap, ticketId, value.toString(), headers);
    }

    /** Sends a ticket without any correlation headers. */
    static long uncorrelated(String bootstrap, String ticketId) throws Exception {
        return send(bootstrap, ticketId, JSON.createObjectNode().put("ticketId", ticketId).toString(),
                new RecordHeaders());
    }

    private static long send(String bootstrap, String key, String value, RecordHeaders headers) throws Exception {
        try (KafkaProducer<String, String> producer = new KafkaProducer<>(Map.of(
                "bootstrap.servers", bootstrap,
                "key.serializer", StringSerializer.class.getName(),
                "value.serializer", StringSerializer.class.getName()))) {
            return producer.send(new ProducerRecord<>("support.tickets", 0, key, value, headers))
                    .get(20, TimeUnit.SECONDS).offset();
        }
    }

    /**
     * Waits until every event id has a successful completion. A failed completion for any of them fails the test at
     * once, so a fixture cannot pass because the agent rejected the event instead of handling it.
     */
    static void awaitCompletions(String bootstrap, String... eventIds) throws Exception {
        List<String> wanted = List.of(eventIds);
        read(bootstrap, "streamjack.audit", records -> {
            for (JsonNode record : records) {
                if ("event-completed".equals(record.path("kind").asText())
                        && wanted.contains(record.path("sourceEventId").asText())
                        && !AgentProtocol.PROCESSED_STATUS.equals(record.path("status").asText())) {
                    throw new AssertionError("Event " + record.path("sourceEventId").asText() + " failed: " + record);
                }
            }
            return wanted.stream().allMatch(id -> records.stream().anyMatch(
                    r -> id.equals(r.path("sourceEventId").asText()) && "event-completed".equals(r.path("kind").asText())));
        });
    }

    /** Audit tool calls for the event ids, as "tool:eventId" or "tool:eventId:reason". */
    static List<String> toolCalls(String bootstrap, String... eventIds) throws Exception {
        List<String> wanted = List.of(eventIds);
        List<String> calls = new ArrayList<>();
        for (JsonNode record : all(bootstrap, "streamjack.audit", key -> true)) {
            String eventId = record.path("sourceEventId").asText();
            if ("tool-call".equals(record.path("kind").asText()) && wanted.contains(eventId)
                    && record.path("tool").asText().matches("createFollowUp|reviewFollowUp")) {
                String reason = record.path("arguments").path("reason").asText("");
                calls.add(record.path("tool").asText() + ":" + eventId + (reason.isEmpty() ? "" : ":" + reason));
            }
        }
        return calls;
    }

    /** Records on {@code topic} whose Kafka key is {@code key}, up to the current end of the partition. */
    static List<JsonNode> keyed(String bootstrap, String topic, String key) throws Exception {
        return all(bootstrap, topic, key::equals);
    }

    private static List<JsonNode> all(String bootstrap, String topic, Predicate<String> key) throws Exception {
        List<JsonNode> matches = new ArrayList<>();
        try (KafkaConsumer<String, String> consumer = consumer(bootstrap)) {
            TopicPartition partition = new TopicPartition(topic, 0);
            consumer.assign(List.of(partition));
            consumer.seekToBeginning(List.of(partition));
            long end = consumer.endOffsets(List.of(partition)).get(partition);
            long deadline = System.nanoTime() + WAIT.toNanos();
            while (consumer.position(partition) < end) {
                if (System.nanoTime() > deadline) {
                    throw new AssertionError("Timed out reading " + topic + " to offset " + end);
                }
                for (ConsumerRecord<String, String> record : consumer.poll(Duration.ofMillis(500))) {
                    if (key.test(record.key())) {
                        matches.add(JSON.readTree(record.value()));
                    }
                }
            }
        }
        return matches;
    }

    /** Waits until the agent's group has committed past {@code offset} on the ticket partition. */
    static void awaitCommittedPast(String bootstrap, long offset) throws Exception {
        long deadline = System.nanoTime() + WAIT.toNanos();
        try (Admin admin = Admin.create(Map.of("bootstrap.servers", bootstrap))) {
            while (System.nanoTime() < deadline) {
                OffsetAndMetadata committed = admin.listConsumerGroupOffsets(GROUP).partitionsToOffsetAndMetadata()
                        .get(20, TimeUnit.SECONDS).get(new TopicPartition("support.tickets", 0));
                if (committed != null && committed.offset() > offset) {
                    return;
                }
                Thread.sleep(250);
            }
        }
        throw new AssertionError("The agent's group did not commit past offset " + offset);
    }

    private static List<JsonNode> read(String bootstrap, String topic, Predicate<List<JsonNode>> done)
            throws Exception {
        long deadline = System.nanoTime() + WAIT.toNanos();
        List<JsonNode> records = new ArrayList<>();
        try (KafkaConsumer<String, String> consumer = consumer(bootstrap)) {
            TopicPartition partition = new TopicPartition(topic, 0);
            consumer.assign(List.of(partition));
            consumer.seekToBeginning(List.of(partition));
            while (true) {
                for (ConsumerRecord<String, String> record : consumer.poll(Duration.ofMillis(250))) {
                    records.add(JSON.readTree(record.value()));
                }
                if (done.test(records)) {
                    return records;
                }
                if (System.nanoTime() > deadline) {
                    throw new AssertionError("Timed out reading " + topic);
                }
            }
        }
    }

    private static KafkaConsumer<String, String> consumer(String bootstrap) {
        return new KafkaConsumer<>(Map.of(
                "bootstrap.servers", bootstrap,
                "key.deserializer", StringDeserializer.class.getName(),
                "value.deserializer", StringDeserializer.class.getName(),
                "enable.auto.commit", "false"));
    }

    private static byte[] bytes(String value) {
        return value.getBytes(StandardCharsets.UTF_8);
    }
}
