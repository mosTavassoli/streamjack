package io.github.mostavassoli.streamjack.orderedkey;

import static org.assertj.core.api.Assertions.assertThat;

import io.smallrye.reactive.messaging.kafka.KafkaConnectorIncomingConfiguration;
import org.junit.jupiter.api.Test;

/**
 * The plan's version gate, without Docker: the classpath must carry the registered stack, and the connector must know
 * the {@code ordered} attribute (SmallRye ignores unknown attributes, so an unrecognized one would silently turn
 * ordered processing off and make a same-key overlap look like a connector bug).
 */
class VersionGateTest {

    @Test
    void resolvesTheRegisteredStack() {
        assertThat(Versions.resolved())
                .containsEntry("quarkus-core", Versions.EXPECTED_QUARKUS)
                .containsEntry("smallrye-reactive-messaging-kafka", Versions.EXPECTED_SMALLRYE_KAFKA);
    }

    @Test
    void connectorRecognizesTheOrderedAttributes() throws NoSuchMethodException {
        assertThat(KafkaConnectorIncomingConfiguration.class.getMethod("getOrdered")).isNotNull();
        assertThat(KafkaConnectorIncomingConfiguration.class.getMethod("getOrderedMaxConcurrency")).isNotNull();
    }
}
