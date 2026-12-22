package io.github.mostavassoli.streamjack.sharedlq;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;

import java.nio.file.Path;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ShareDlqProvisioningIT {
    @Test
    void provisionsEachArmAndWritesItsEffectiveSettings() throws Exception {
        Path output = Path.of(System.getProperty("share.dlq.snapshot.dir", "target/share-dlq-fixture"));
        var json = new ObjectMapper();
        Set<String> clusters = new HashSet<>();
        Set<String> groups = new HashSet<>();
        Set<String> topics = new HashSet<>();
        Set<String> arms = new HashSet<>();
        for (boolean autoCreate : List.of(false, true)) {
            try (var broker = ShareDlqFixture.newBroker()) {
                broker.start();
                try (var admin = ShareDlqFixture.admin(broker)) {
                    ShareDlqFixture.configureCluster(admin, autoCreate);
                    assertTrue(clusters.add(admin.describeCluster().clusterId().get(25, TimeUnit.SECONDS)));
                    for (var arm : ShareDlqFixture.Arm.values()) {
                        if (arm.autoCreate != autoCreate) {
                            continue;
                        }
                        var snapshot = ShareDlqFixture.provision(admin, broker, arm);
                        var path = ShareDlqFixture.writeSnapshot(output, snapshot);
                        assertEquals(snapshot, json.readValue(path.toFile(), ShareDlqFixture.Snapshot.class));
                        assertPlan(snapshot);
                        assertTrue(groups.add(snapshot.groupId()), arm.name());
                        assertTrue(topics.add(snapshot.source().name()), arm.name());
                        assertTrue(topics.add(snapshot.dlq().name()), arm.name());
                        assertTrue(arms.add(snapshot.arm()), arm.name());
                    }
                }
            }
        }
        assertEquals(Set.of("C1a", "C1b", "L1", "L1c", "L2", "L2c", "L2d", "L2e"), arms);
    }

    private static void assertPlan(ShareDlqFixture.Snapshot snapshot) {
        String arm = snapshot.arm();
        assertEquals("streamjack.dev/share-dlq-settings/v1alpha1", snapshot.schemaVersion());
        assertEquals("4.4.0", snapshot.kafkaClient());
        assertEquals("apache/kafka:4.4.0@sha256:833b867a9585a141da455dc2b57431c65cbccb27f11c91f694444cca9f777e0f",
                snapshot.image());
        assertTrue(Set.of("linux/amd64", "linux/arm64").contains(snapshot.imagePlatform()), snapshot.imagePlatform());
        assertNotNull(snapshot.features().finalizedEpoch());
        assertEquals(new ShareDlqFixture.VersionRange((short) 2, (short) 2),
                snapshot.features().finalized().get("share.version"));
        var supported = snapshot.features().supported().get("share.version");
        assertNotNull(supported);
        assertTrue(supported.min() <= 2 && supported.max() >= 2);

        assertEquals(Set.of("broker", "controller"),
                Set.of(value(snapshot.brokerConfigs(), "process.roles").split(",\\s*")));
        String autoCreate = Boolean.toString(arm.equals("L1c"));
        assertSettings(arm, snapshot.brokerConfigs(), Map.of(
                "auto.create.topics.enable", "false",
                "errors.deadletterqueue.auto.create.topics.enable", autoCreate,
                "errors.deadletterqueue.topic.name.prefix", "dlq.",
                "share.coordinator.state.topic.replication.factor", "1",
                "share.coordinator.state.topic.min.isr", "1",
                "num.partitions", "1", "default.replication.factor", "1",
                "offsets.topic.replication.factor", "1"));
        assertSettings(arm, snapshot.clusterConfigs(), Map.of(
                "errors.deadletterqueue.auto.create.topics.enable", autoCreate,
                "errors.deadletterqueue.topic.name.prefix", "dlq."));
        assertTrue(snapshot.dlq().name().startsWith("dlq."));
        assertSettings(arm, snapshot.groupConfigs(), Map.of(
                "errors.deadletterqueue.topic.name", snapshot.dlq().name(),
                "errors.deadletterqueue.copy.record.enable", Boolean.toString(Set.of("C1b", "L2", "L2d").contains(arm)),
                "share.auto.offset.reset", "earliest",
                "share.delivery.count.limit", "5",
                "share.record.lock.duration.ms", "30000",
                "share.renew.acknowledge.enable", "true"));
        assertEquals(Map.of("share.acknowledgement.mode", "explicit", "compression.type", "none"),
                snapshot.plannedClientConfigs());

        assertTopic(snapshot.source(), snapshot.brokerId());
        assertEquals("false", value(snapshot.source().configs(), "errors.deadletterqueue.group.enable"));
        if (Set.of("L1", "L1c").contains(arm)) {
            assertFalse(snapshot.dlq().exists(), arm);
            assertTrue(snapshot.dlq().configs().isEmpty(), arm);
            assertTrue(snapshot.dlq().partitions().isEmpty(), arm);
        } else {
            assertTopic(snapshot.dlq(), snapshot.brokerId());
            String maxBytes = switch (arm) {
                case "L2", "L2c" -> "8192";
                case "L2e" -> "100";
                default -> "1048576";
            };
            assertSettings(arm, snapshot.dlq().configs(), Map.of(
                    "errors.deadletterqueue.group.enable", "true", "max.message.bytes", maxBytes));
        }
    }

    private static void assertTopic(ShareDlqFixture.TopicSettings topic, int brokerId) {
        assertTrue(topic.exists(), topic.name());
        assertNotNull(topic.topicId(), topic.name());
        assertEquals("delete", value(topic.configs(), "cleanup.policy"), topic.name());
        assertEquals(List.of(new ShareDlqFixture.PartitionSettings(0, brokerId, List.of(brokerId), List.of(brokerId))),
                topic.partitions(), topic.name());
    }

    private static void assertSettings(String arm, Map<String, ShareDlqFixture.Setting> actual,
                                       Map<String, String> expected) {
        expected.forEach((key, expectedValue) -> assertEquals(expectedValue, value(actual, key), arm + ": " + key));
    }

    private static String value(Map<String, ShareDlqFixture.Setting> configs, String key) {
        assertTrue(configs.containsKey(key), key);
        return configs.get(key).value();
    }
}
