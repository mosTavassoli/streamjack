package io.github.mostavassoli.streamjack.orderedkey;

import io.smallrye.common.annotation.Identifier;
import io.smallrye.reactive.messaging.kafka.KafkaConsumerRebalanceListener;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import java.util.Collection;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.common.TopicPartition;

/**
 * Reports partition assignment changes, so the parent can tell the expected assignments (at startup and after the
 * restart) from a rebalance that would make a run inconclusive. It only observes; it does not seek or commit.
 */
@ApplicationScoped
@Identifier("fixture-rebalance")
public class RebalanceReporter implements KafkaConsumerRebalanceListener {

    @Inject
    Barrier barrier;

    @Override
    public void onPartitionsAssigned(Consumer<?, ?> consumer, Collection<TopicPartition> partitions) {
        report("ASSIGNED", partitions);
    }

    @Override
    public void onPartitionsRevoked(Consumer<?, ?> consumer, Collection<TopicPartition> partitions) {
        report("REVOKED", partitions);
    }

    @Override
    public void onPartitionsLost(Consumer<?, ?> consumer, Collection<TopicPartition> partitions) {
        report("LOST", partitions);
    }

    private void report(String kind, Collection<TopicPartition> partitions) {
        for (TopicPartition partition : partitions) {
            barrier.partition(kind, partition.topic(), partition.partition());
        }
    }
}
