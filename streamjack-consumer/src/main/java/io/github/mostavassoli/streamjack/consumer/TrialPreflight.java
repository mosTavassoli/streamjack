package io.github.mostavassoli.streamjack.consumer;

import java.time.Duration;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.Config;
import org.apache.kafka.clients.admin.ListOffsetsOptions;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.common.IsolationLevel;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.common.config.TopicConfig;
import org.apache.kafka.common.errors.GroupIdNotFoundException;
import org.apache.kafka.common.errors.UnknownTopicOrPartitionException;

/** Read-only preflight and topic checks. All inspected topics are provisioned outside the runner. */
final class TrialPreflight {
    private static final Duration IO = Duration.ofSeconds(5);

    private TrialPreflight() {
    }

    static Baseline capture(Admin admin, ConsumerConfig config) throws InterruptedException, Rejected {
        try {
            var topics = config.topics().all();
            var ids = topicIds(admin, topics, IO);
            var ends = ends(admin, topics, IO);
            verifyIds(ids, topicIds(admin, topics, IO));
            if (ends.get(partition(config.topics().input())) != 0L) {
                throw new Rejected("Input topic must be empty: " + config.topics().input());
            }
            var destinations = config.topics().destinations();
            requireUncompacted(destinations, resources ->
                    admin.describeConfigs(resources).all().get(IO.toNanos(), TimeUnit.NANOSECONDS));
            requireFreshGroup(admin, config.group());
            var destinationEnds = new LinkedHashMap<TopicPartition, Long>();
            destinations.forEach(topic -> destinationEnds.put(partition(topic), ends.get(partition(topic))));
            return new Baseline(ids, Map.copyOf(destinationEnds));
        } catch (ExecutionException | TimeoutException failed) {
            throw new Rejected("Could not verify topic metadata, cleanup policies, broker ends or consumer group", failed);
        }
    }

    static void requireUncompacted(List<String> topics, ConfigLookup lookup)
            throws InterruptedException, Rejected, ExecutionException, TimeoutException {
        var resources = topics.stream().map(topic -> new ConfigResource(ConfigResource.Type.TOPIC, topic)).toList();
        var configs = lookup.read(resources);
        for (var resource : resources) {
            var config = configs.get(resource);
            var policy = config == null ? null : config.get(TopicConfig.CLEANUP_POLICY_CONFIG);
            if (policy == null || policy.value() == null || policy.value().isBlank()) {
                throw new Rejected("Could not read cleanup.policy for destination topic: " + resource.name());
            }
            if (Arrays.stream(policy.value().split(",")).map(String::strip).anyMatch("compact"::equals)) {
                throw new Rejected("Destination topic cleanup.policy contains compact: " + resource.name());
            }
        }
    }

    static Map<TopicPartition, Long> currentEnds(Admin admin, Baseline baseline, Duration wait)
            throws InterruptedException, Rejected, ExecutionException, TimeoutException {
        long start = System.nanoTime();
        var all = List.copyOf(baseline.topicIds().keySet());
        verifyIds(baseline.topicIds(), topicIds(admin, all, wait));
        var destinations = baseline.destinationEnds().keySet().stream().map(TopicPartition::topic).toList();
        var ends = ends(admin, destinations, remaining(start, wait));
        verifyIds(baseline.topicIds(), topicIds(admin, all, remaining(start, wait)));
        return ends;
    }

    static void verifyIds(Map<String, Uuid> baseline, Map<String, Uuid> current) throws Rejected {
        for (var entry : baseline.entrySet()) {
            if (!entry.getValue().equals(current.get(entry.getKey()))) {
                throw new Rejected("Topic ID changed during observation: " + entry.getKey());
            }
        }
    }

    private static Map<String, Uuid> topicIds(Admin admin, List<String> topics, Duration wait)
            throws InterruptedException, Rejected, ExecutionException, TimeoutException {
        var futures = admin.describeTopics(topics).topicNameValues();
        var result = new LinkedHashMap<String, Uuid>();
        long start = System.nanoTime();
        for (String topic : topics) {
            try {
                var description = futures.get(topic).get(remaining(start, wait).toNanos(), TimeUnit.NANOSECONDS);
                if (description.partitions().size() != 1 || description.partitions().getFirst().partition() != 0) {
                    throw new Rejected("Expected one partition on topic: " + topic);
                }
                if (Uuid.ZERO_UUID.equals(description.topicId())) {
                    throw new Rejected("Broker did not supply a topic ID: " + topic);
                }
                result.put(topic, description.topicId());
            } catch (ExecutionException failed) {
                if (failed.getCause() instanceof UnknownTopicOrPartitionException) {
                    throw new Rejected("Required topic does not exist: " + topic, failed);
                }
                throw failed;
            }
        }
        return Map.copyOf(result);
    }

    private static Map<TopicPartition, Long> ends(Admin admin, List<String> topics, Duration wait)
            throws ExecutionException, InterruptedException, TimeoutException {
        var query = new LinkedHashMap<TopicPartition, OffsetSpec>();
        topics.forEach(topic -> query.put(partition(topic), OffsetSpec.latest()));
        var response = admin.listOffsets(query, new ListOffsetsOptions(IsolationLevel.READ_UNCOMMITTED))
                .all().get(wait.toNanos(), TimeUnit.NANOSECONDS);
        var result = new LinkedHashMap<TopicPartition, Long>();
        response.forEach((partition, offset) -> result.put(partition, offset.offset()));
        return Map.copyOf(result);
    }

    private static void requireFreshGroup(Admin admin, String group)
            throws InterruptedException, TimeoutException, ExecutionException, Rejected {
        try {
            var description = admin.describeConsumerGroups(List.of(group)).all().get(IO.toNanos(), TimeUnit.NANOSECONDS);
            if (!description.get(group).members().isEmpty()) {
                throw new Rejected("Consumer group has active members: " + group);
            }
        } catch (ExecutionException failed) {
            if (!(failed.getCause() instanceof GroupIdNotFoundException)) {
                throw failed;
            }
        }
        try {
            var committed = admin.listConsumerGroupOffsets(group).partitionsToOffsetAndMetadata()
                    .get(IO.toNanos(), TimeUnit.NANOSECONDS);
            if (committed.values().stream().anyMatch(offset -> offset != null)) {
                throw new Rejected("Consumer group has committed offsets: " + group);
            }
        } catch (ExecutionException failed) {
            if (!(failed.getCause() instanceof GroupIdNotFoundException)) {
                throw failed;
            }
        }
    }

    private static Duration remaining(long start, Duration wait) throws TimeoutException {
        long nanos = wait.toNanos() - (System.nanoTime() - start);
        if (nanos <= 0) {
            throw new TimeoutException("Timed out reading topic metadata");
        }
        return Duration.ofNanos(nanos);
    }

    private static TopicPartition partition(String topic) {
        return new TopicPartition(topic, 0);
    }

    record Baseline(Map<String, Uuid> topicIds, Map<TopicPartition, Long> destinationEnds) {
    }

    @FunctionalInterface
    interface ConfigLookup {
        Map<ConfigResource, Config> read(List<ConfigResource> resources)
                throws InterruptedException, ExecutionException, TimeoutException;
    }

    static final class Rejected extends Exception {
        private static final long serialVersionUID = 1L;

        Rejected(String message) {
            super(message);
        }

        Rejected(String message, Throwable cause) {
            super(message, cause);
        }
    }
}
