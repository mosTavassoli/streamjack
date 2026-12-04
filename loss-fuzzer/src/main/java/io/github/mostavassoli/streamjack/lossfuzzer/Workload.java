package io.github.mostavassoli.streamjack.lossfuzzer;

import java.nio.charset.StandardCharsets;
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
 * Every step is logged as {@code LOSS <event> <payload> <topic>:<partition>:<offset> retry=<n>}.
 */
@ApplicationScoped
public class Workload {

    public static final long SLOW_MILLIS = 10_000;
    private static final Logger LOG = Logger.getLogger(Workload.class);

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

    static CompletionStage<Void> process(Message<String> message) {
        IncomingKafkaRecordMetadata<?, ?> metadata = message.getMetadata(IncomingKafkaRecordMetadata.class).orElseThrow();
        Header retryHeader = metadata.getHeaders().lastHeader("delayed-retry-count");
        int retry = retryHeader == null ? 0 : Integer.parseInt(new String(retryHeader.value(), StandardCharsets.UTF_8));
        String where = metadata.getTopic() + ":" + metadata.getPartition() + ":" + metadata.getOffset();
        String payload = message.getPayload();
        log("start", payload, where, retry);
        if (payload.startsWith("fail-") && retry == 0) {
            if (payload.startsWith("fail-fast")) {
                pause(500);
            }
            log("fail", payload, where, retry);
            return message.nack(new IllegalStateException("first attempt fails on purpose"));
        }
        if (payload.startsWith("slow-ok") || payload.startsWith("fail-slow")) {
            pause(SLOW_MILLIS);
        }
        log("done", payload, where, retry);
        return message.ack();
    }

    private static void pause(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private static void log(String event, String payload, String where, int retry) {
        LOG.info("LOSS " + event + " " + payload + " " + where + " retry=" + retry);
    }
}
