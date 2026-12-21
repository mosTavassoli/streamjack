package io.github.mostavassoli.streamjack.sharedlq;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.AlterConfigOp;
import org.apache.kafka.clients.admin.Config;
import org.apache.kafka.clients.admin.ConfigEntry;
import org.apache.kafka.clients.admin.DescribeFeaturesOptions;
import org.apache.kafka.clients.admin.FeatureMetadata;
import org.apache.kafka.clients.admin.FeatureUpdate;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.common.errors.UnknownTopicOrPartitionException;
import org.apache.kafka.common.utils.internals.AppInfoParser;
import org.testcontainers.DockerClientFactory;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.utility.DockerImageName;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

final class ShareDlqFixture {
    private static final String IMAGE_REPOSITORY = "apache/kafka";
    private static final String IMAGE_DIGEST = "sha256:833b867a9585a141da455dc2b57431c65cbccb27f11c91f694444cca9f777e0f";
    static final String IMAGE = IMAGE_REPOSITORY + ":4.4.0@" + IMAGE_DIGEST;
    static final String SCHEMA = "streamjack.dev/share-dlq-settings/v1alpha1";
    static final String SHARE_VERSION = "share.version";
    static final short REQUIRED_SHARE_VERSION = 2;
    static final String DLQ_AUTO_CREATE = "errors.deadletterqueue.auto.create.topics.enable";
    static final String DLQ_PREFIX = "errors.deadletterqueue.topic.name.prefix";
    static final String DLQ_NAME = "errors.deadletterqueue.topic.name";
    static final String DLQ_COPY = "errors.deadletterqueue.copy.record.enable";
    static final String DLQ_OPT_IN = "errors.deadletterqueue.group.enable";
    static final String MAX_BYTES = "max.message.bytes";
    private static final ConfigResource CLUSTER_DEFAULTS = new ConfigResource(ConfigResource.Type.BROKER, "");
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final Duration CONFIG_VISIBLE_TIMEOUT = Duration.ofSeconds(15);

    enum Arm {
        C1a(false, false, 1_048_576),
        C1b(false, true, 1_048_576),
        L1(false, false, null),
        L1c(true, false, null),
        L2(false, true, 8192),
        L2c(false, false, 8192),
        L2d(false, true, 1_048_576),
        L2e(false, false, 100);

        final boolean autoCreate;
        final boolean copy;
        final Integer dlqMaxBytes;

        Arm(boolean autoCreate, boolean copy, Integer dlqMaxBytes) {
            this.autoCreate = autoCreate;
            this.copy = copy;
            this.dlqMaxBytes = dlqMaxBytes;
        }
    }

    private ShareDlqFixture() {
    }

    static KafkaContainer newBroker() {
        // Testcontainers treats the part before '@' as the repository, so omit the tag when launching.
        return new KafkaContainer(DockerImageName.parse(IMAGE_REPOSITORY + "@" + IMAGE_DIGEST))
                .withEnv("CLUSTER_ID", Uuid.randomUuid().toString())
                .withEnv("KAFKA_AUTO_CREATE_TOPICS_ENABLE", "false")
                .withEnv("KAFKA_SHARE_COORDINATOR_STATE_TOPIC_REPLICATION_FACTOR", "1")
                .withEnv("KAFKA_SHARE_COORDINATOR_STATE_TOPIC_MIN_ISR", "1")
                .withEnv("KAFKA_NUM_PARTITIONS", "1")
                .withEnv("KAFKA_DEFAULT_REPLICATION_FACTOR", "1")
                .withEnv("KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR", "1")
                .withStartupTimeout(Duration.ofMinutes(2));
    }

    static Admin admin(KafkaContainer broker) {
        return Admin.create(Map.of(
                AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, broker.getBootstrapServers(),
                AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, "20000",
                AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG, "5000"));
    }

    static void configureCluster(Admin admin, boolean autoCreate) throws Exception {
        FeatureMetadata metadata = features(admin);
        var supported = metadata.supportedFeatures().get(SHARE_VERSION);
        if (supported == null || supported.minVersion() > REQUIRED_SHARE_VERSION
                || supported.maxVersion() < REQUIRED_SHARE_VERSION) {
            throw new IllegalStateException("Broker does not support share.version=2: " + supported);
        }
        short current = finalizedShareVersion(metadata);
        if (current < REQUIRED_SHARE_VERSION) {
            await(admin.updateFeatures(Map.of(SHARE_VERSION,
                    new FeatureUpdate(REQUIRED_SHARE_VERSION, FeatureUpdate.UpgradeType.UPGRADE))).all());
        }
        if (finalizedShareVersion(features(admin)) != REQUIRED_SHARE_VERSION) {
            throw new IllegalStateException("Expected finalized share.version=2");
        }
        alter(admin, CLUSTER_DEFAULTS, Map.of(DLQ_PREFIX, "dlq.", DLQ_AUTO_CREATE, Boolean.toString(autoCreate)));
    }

    static Snapshot provision(Admin admin, KafkaContainer broker, Arm arm) throws Exception {
        String id = "share-" + arm.name().toLowerCase(Locale.ROOT) + "-" + UUID.randomUUID();
        String source = "input-" + id;
        String dlq = "dlq." + id;
        Map<String, String> sourceConfigs = Map.of("cleanup.policy", "delete");
        if (arm.dlqMaxBytes == null) {
            await(admin.createTopics(List.of(topic(source, sourceConfigs))).all());
        } else {
            await(admin.createTopics(List.of(topic(source, sourceConfigs), topic(dlq, Map.of(
                    "cleanup.policy", "delete", DLQ_OPT_IN, "true", MAX_BYTES, arm.dlqMaxBytes.toString())))).all());
        }
        ConfigResource group = new ConfigResource(ConfigResource.Type.GROUP, id);
        alter(admin, group, Map.of(DLQ_NAME, dlq, DLQ_COPY, Boolean.toString(arm.copy),
                "share.auto.offset.reset", "earliest", "share.delivery.count.limit", "5",
                "share.record.lock.duration.ms", "30000"));

        var nodes = await(admin.describeCluster().nodes());
        if (nodes.size() != 1) {
            throw new IllegalStateException("Expected exactly one broker, got " + nodes);
        }
        int brokerId = nodes.iterator().next().id();
        var brokerConfig = new ConfigResource(ConfigResource.Type.BROKER, Integer.toString(brokerId));
        var image = DockerClientFactory.instance().client()
                .inspectImageCmd(broker.getContainerInfo().getImageId()).exec();
        var metadata = features(admin);
        return new Snapshot(SCHEMA, arm.name(), IMAGE, image.getOs() + "/" + image.getArch(),
                AppInfoParser.getVersion(), await(admin.describeCluster().clusterId()), brokerId, id,
                featureSnapshot(metadata), readSettings(admin, brokerConfig, List.of(
                        "process.roles", "auto.create.topics.enable", DLQ_PREFIX, DLQ_AUTO_CREATE,
                        "share.coordinator.state.topic.replication.factor", "share.coordinator.state.topic.min.isr",
                        "num.partitions", "default.replication.factor", "offsets.topic.replication.factor")),
                readSettings(admin, CLUSTER_DEFAULTS, List.of(DLQ_PREFIX, DLQ_AUTO_CREATE)),
                readSettings(admin, group, List.of(DLQ_NAME, DLQ_COPY, "share.auto.offset.reset",
                        "share.delivery.count.limit", "share.record.lock.duration.ms", "share.renew.acknowledge.enable")),
                readTopic(admin, source), readTopic(admin, dlq),
                Map.of("share.acknowledgement.mode", "explicit", "compression.type", "none"));
    }

    private static TopicSettings readTopic(Admin admin, String topic) throws Exception {
        try {
            var description = await(admin.describeTopics(List.of(topic)).topicNameValues().get(topic));
            var partitions = description.partitions().stream().map(p -> new PartitionSettings(p.partition(),
                    p.leader().id(), p.replicas().stream().map(Node::id).toList(),
                    p.isr().stream().map(Node::id).toList())).toList();
            return new TopicSettings(topic, true, description.topicId().toString(), partitions, readSettings(admin,
                    new ConfigResource(ConfigResource.Type.TOPIC, topic), List.of("cleanup.policy", DLQ_OPT_IN, MAX_BYTES)));
        } catch (ExecutionException e) {
            if (e.getCause() instanceof UnknownTopicOrPartitionException) {
                return new TopicSettings(topic, false, null, List.of(), Map.of());
            }
            throw e;
        }
    }

    private static NewTopic topic(String name, Map<String, String> configs) {
        return new NewTopic(name, 1, (short) 1).configs(configs);
    }

    private static void alter(Admin admin, ConfigResource resource, Map<String, String> values) throws Exception {
        var ops = values.entrySet().stream()
                .map(e -> new AlterConfigOp(new ConfigEntry(e.getKey(), e.getValue()), AlterConfigOp.OpType.SET))
                .toList();
        await(admin.incrementalAlterConfigs(Map.of(resource, ops)).all());
        awaitVisible(admin, resource, values);
    }

    /**
     * An accepted change can reach {@code describeConfigs} a moment later: one local build read a new share group's
     * settings back as broker defaults right after setting them. Wait until every value is visible and not a default,
     * so a snapshot never records settings the broker has not applied yet.
     */
    private static void awaitVisible(Admin admin, ConfigResource resource, Map<String, String> values)
            throws Exception {
        long deadline = System.nanoTime() + CONFIG_VISIBLE_TIMEOUT.toNanos();
        while (true) {
            Config config = await(admin.describeConfigs(List.of(resource)).values().get(resource));
            Map<String, String> pending = new TreeMap<>();
            values.forEach((key, expected) -> {
                ConfigEntry entry = config.get(key);
                if (entry == null || !expected.equals(entry.value())
                        || entry.source() == ConfigEntry.ConfigSource.DEFAULT_CONFIG) {
                    pending.put(key, entry == null ? "missing" : entry.value() + " (" + entry.source() + ")");
                }
            });
            if (pending.isEmpty()) {
                return;
            }
            if (System.nanoTime() - deadline >= 0) {
                throw new IllegalStateException("Settings for " + resource + " not visible after "
                        + CONFIG_VISIBLE_TIMEOUT.toSeconds() + " s: " + pending);
            }
            Thread.sleep(100);
        }
    }

    private static Map<String, Setting> readSettings(Admin admin, ConfigResource resource, List<String> keys)
            throws Exception {
        Config config = await(admin.describeConfigs(List.of(resource)).values().get(resource));
        Map<String, Setting> settings = new TreeMap<>();
        for (String key : keys) {
            ConfigEntry entry = config.get(key);
            if (entry == null || entry.value() == null || entry.isSensitive()) {
                throw new IllegalStateException("No readable setting " + key + " for " + resource);
            }
            settings.put(key, new Setting(entry.value(), entry.source().name()));
        }
        return settings;
    }

    private static FeatureMetadata features(Admin admin) throws Exception {
        return await(admin.describeFeatures(new DescribeFeaturesOptions().timeoutMs(20_000)).featureMetadata());
    }

    private static short finalizedShareVersion(FeatureMetadata metadata) {
        var finalized = metadata.finalizedFeatures().get(SHARE_VERSION);
        if (finalized == null) {
            return 0;
        }
        if (finalized.minVersionLevel() != finalized.maxVersionLevel()) {
            throw new IllegalStateException("Unexpected finalized share.version range: " + finalized);
        }
        return finalized.maxVersionLevel();
    }

    private static Features featureSnapshot(FeatureMetadata metadata) {
        Map<String, VersionRange> finalized = new TreeMap<>();
        metadata.finalizedFeatures().forEach((name, version) ->
                finalized.put(name, new VersionRange(version.minVersionLevel(), version.maxVersionLevel())));
        Map<String, VersionRange> supported = new TreeMap<>();
        metadata.supportedFeatures().forEach((name, version) ->
                supported.put(name, new VersionRange(version.minVersion(), version.maxVersion())));
        return new Features(metadata.finalizedFeaturesEpoch().orElse(null), finalized, supported);
    }

    private static <T> T await(KafkaFuture<T> result)
            throws InterruptedException, ExecutionException, TimeoutException {
        return result.get(25, TimeUnit.SECONDS);
    }

    static Path writeSnapshot(Path directory, Snapshot snapshot) throws IOException {
        Files.createDirectories(directory);
        Path output = directory.resolve(snapshot.arm() + "-effective-settings.json");
        JSON.writerWithDefaultPrettyPrinter().writeValue(output.toFile(), snapshot);
        return output;
    }

    record Snapshot(String schemaVersion, String arm, String image, String imagePlatform, String kafkaClient,
                    String clusterId, int brokerId, String groupId, Features features,
                    Map<String, Setting> brokerConfigs, Map<String, Setting> clusterConfigs,
                    Map<String, Setting> groupConfigs, TopicSettings source, TopicSettings dlq,
                    Map<String, String> plannedClientConfigs) {
    }

    record Features(Long finalizedEpoch, Map<String, VersionRange> finalized, Map<String, VersionRange> supported) {
    }

    record VersionRange(short min, short max) {
    }

    record Setting(String value, String source) {
    }

    record TopicSettings(String name, boolean exists, String topicId, List<PartitionSettings> partitions,
                         Map<String, Setting> configs) {
    }

    record PartitionSettings(int index, int leader, List<Integer> replicas, List<Integer> isr) {
    }
}
