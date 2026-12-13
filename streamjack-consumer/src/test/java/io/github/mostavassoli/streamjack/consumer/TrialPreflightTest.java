package io.github.mostavassoli.streamjack.consumer;

import static org.junit.jupiter.api.Assertions.*;

import java.util.List;
import java.util.Map;
import org.apache.kafka.clients.admin.Config;
import org.apache.kafka.clients.admin.ConfigEntry;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.common.config.TopicConfig;
import org.junit.jupiter.api.Test;

class TrialPreflightTest {
    @Test
    void checksBothDestinationPoliciesAndRejectsCompactionAmongMultiplePolicies() throws Exception {
        var output = new ConfigResource(ConfigResource.Type.TOPIC, "output");
        var dlq = new ConfigResource(ConfigResource.Type.TOPIC, "dlq");
        TrialPreflight.requireUncompacted(List.of("output", "dlq"), resources -> {
            assertEquals(List.of(output, dlq), resources);
            return Map.of(output, config("delete"), dlq, config("delete"));
        });
        var failure = assertThrows(TrialPreflight.Rejected.class,
                () -> TrialPreflight.requireUncompacted(List.of("output", "dlq"),
                        resources -> Map.of(output, config("delete"), dlq, config("delete, compact"))));
        assertEquals("Destination topic cleanup.policy contains compact: dlq", failure.getMessage());
    }

    @Test
    void unavailablePolicyCannotProveDestinationIsUncompacted() {
        var failure = assertThrows(TrialPreflight.Rejected.class,
                () -> TrialPreflight.requireUncompacted(List.of("output"), resources -> Map.of()));
        assertEquals("Could not read cleanup.policy for destination topic: output", failure.getMessage());
    }

    private static Config config(String value) {
        return new Config(List.of(new ConfigEntry(TopicConfig.CLEANUP_POLICY_CONFIG, value)));
    }
}
