package io.github.mostavassoli.streamjack.lossfuzzer;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.concurrent.CompletionStage;
import io.smallrye.reactive.messaging.annotations.Blocking;
import io.smallrye.reactive.messaging.kafka.api.IncomingKafkaRecordMetadata;
import jakarta.enterprise.context.ApplicationScoped;
import org.apache.kafka.common.header.Header;
import org.eclipse.microprofile.reactive.messaging.Incoming;
import org.eclipse.microprofile.reactive.messaging.Message;
import org.jboss.logging.Logger;

/**
 * The consumer under test. Two channels with the same logic: {@code seq} processes one message at a time,
 * {@code par} processes concurrently. Each run enables one of them and configures it from system properties.
 *
 * <p>Payload behaviors, by prefix:
 * <ul>
 *   <li>{@code slow-ok}: succeeds after {@link #SLOW_MILLIS}.</li>
 *   <li>{@code fail-slow}: fails its first attempt; on a retry, succeeds after {@link #SLOW_MILLIS}.</li>
 *   <li>{@code fail-fast}: fails its first attempt 500 ms later (so it reaches a retry topic after {@code fail-slow});
 *       on a retry, succeeds at once.</li>
 *   <li>{@code fast-ok}: succeeds at once.</li>
 * </ul>
 * Handler observations are written to a process-local JSONL file.
 */
@ApplicationScoped
public class Workload {

    public static final long SLOW_MILLIS = 10_000;
    private static final Logger LOG = Logger.getLogger(Workload.class);
    private final ObjectMapper json = new ObjectMapper();
    private final Path history = Path.of(System.getProperty("loss.history.file"));
    private final String source = System.getProperty("loss.history.source");
    private int sequence;

    @Incoming("seq")
    @Blocking
    public CompletionStage<Void> sequential(Message<String> message) {
        return process(message);
    }

    @Incoming("par")
    @Blocking(ordered = false)
    public CompletionStage<Void> concurrent(Message<String> message) {
        return process(message);
    }

    private CompletionStage<Void> process(Message<String> message) {
        IncomingKafkaRecordMetadata<?, ?> metadata = message.getMetadata(IncomingKafkaRecordMetadata.class).orElseThrow();
        Header retryHeader = metadata.getHeaders().lastHeader("delayed-retry-count");
        int retry = retryHeader == null ? 0 : Integer.parseInt(new String(retryHeader.value(), StandardCharsets.UTF_8));
        String payload = message.getPayload();
        if (!payload.equals(metadata.getKey())) {
            throw new IllegalStateException("unexpected input key");
        }
        observe(metadata, payload, retry, "HANDLER_STARTED", null);
        if (payload.startsWith("fail-") && retry == 0) {
            if (payload.startsWith("fail-fast")) {
                pause(500);
            }
            observe(metadata, payload, retry, "HANDLER_FINISHED", "FAILURE");
            return message.nack(new IllegalStateException("first attempt fails on purpose"));
        }
        if (payload.startsWith("slow-ok") || payload.startsWith("fail-slow")) {
            pause(SLOW_MILLIS);
        }
        observe(metadata, payload, retry, "HANDLER_FINISHED", "SUCCESS");
        return message.ack();
    }

    private synchronized void observe(IncomingKafkaRecordMetadata<?, ?> metadata, String id, int retry, String type,
            String outcome) {
        ObjectNode event = event(metadata, id, retry, type);
        if (outcome != null) {
            event.put("outcome", outcome);
        }
        // The synthetic handler's effect is this record of completed work, not the subsequent ack request.
        String lines = event.toString() + "\n";
        if ("SUCCESS".equals(outcome)) {
            lines += event(metadata, id, retry, "EFFECT_RECORDED").toString() + "\n";
        }
        try {
            Files.writeString(history, lines, StandardOpenOption.CREATE, StandardOpenOption.APPEND);
        } catch (IOException e) {
            LOG.error("Delivery history write failed", e);
            throw new UncheckedIOException(e);
        }
    }

    private ObjectNode event(IncomingKafkaRecordMetadata<?, ?> metadata, String id, int retry, String type) {
        ObjectNode event = json.createObjectNode().put("sequence", ++sequence).put("type", type)
                .put("recordId", id).put("source", source).put("monotonicNanos", System.nanoTime());
        ObjectNode coordinates = retry == 0 ? event : event.putObject("retryCoordinates");
        coordinates.put("topic", metadata.getTopic()).put("partition", metadata.getPartition())
                .put("offset", metadata.getOffset());
        return event;
    }

    private static void pause(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
