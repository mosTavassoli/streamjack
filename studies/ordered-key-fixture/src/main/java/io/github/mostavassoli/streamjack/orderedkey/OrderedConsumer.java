package io.github.mostavassoli.streamjack.orderedkey;

import io.smallrye.reactive.messaging.annotations.Blocking;
import io.smallrye.reactive.messaging.kafka.api.IncomingKafkaRecordMetadata;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import java.util.concurrent.CompletionStage;
import org.eclipse.microprofile.reactive.messaging.Acknowledgment;
import org.eclipse.microprofile.reactive.messaging.Incoming;
import org.eclipse.microprofile.reactive.messaging.Message;

/**
 * The record handler under test: runs on a worker pool with {@code ordered=key}, waits at its per-offset gate, marks its
 * work complete, then acknowledges explicitly and reports {@code ACKED} only once the ack stage has completed.
 */
@ApplicationScoped
public class OrderedConsumer {

    @Inject
    Barrier barrier;

    @Incoming("records")
    @Blocking(value = "fixture-pool", ordered = false)
    @Acknowledgment(Acknowledgment.Strategy.MANUAL)
    public CompletionStage<Void> consume(Message<String> message) {
        IncomingKafkaRecordMetadata<?, ?> record = message.getMetadata(IncomingKafkaRecordMetadata.class)
                .orElseThrow(() -> new IllegalStateException("Not a Kafka record"));
        String topic = record.getTopic();
        int partition = record.getPartition();
        long offset = record.getOffset();
        String key = String.valueOf(record.getKey());

        barrier.record("ENTERED", topic, partition, offset, key);
        try {
            barrier.awaitRelease(offset);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return message.nack(e);
        }
        barrier.record("WORK_COMPLETE", topic, partition, offset, key);
        return message.ack().thenRun(() -> barrier.record("ACKED", topic, partition, offset, key));
    }
}
