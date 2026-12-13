package io.github.mostavassoli.streamjack.sharedlq;

import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Step 3: the external consumer acquires the study record once, rejects it, and captures the commit result. */
class ShareRejectorIT {
    @Test
    void rejectsTheFirstAcquisitionAndCapturesThePartitionResult() throws Exception {
        try (var broker = ShareDlqFixture.newBroker()) {
            broker.start();
            try (var admin = ShareDlqFixture.admin(broker)) {
                ShareDlqFixture.configureCluster(admin, false);
                var snapshot = ShareDlqFixture.provision(admin, broker, ShareDlqFixture.Arm.C1a);
                String trial = UUID.randomUUID().toString();
                var source = ShareRejector.produce(broker.getBootstrapServers(), snapshot.source().name(), trial,
                        ShareRejector.payload(256));
                assertEquals(0, source.offset());
                assertEquals(256, source.valueBytes());

                var rejection = ShareRejector.rejectFirst(broker.getBootstrapServers(), snapshot.groupId(), source,
                        Duration.ofSeconds(60));

                assertTrue(rejection.acquired(), "study record acquired: " + rejection);
                assertEquals(1, rejection.deliveries().size(), "exactly one delivery: " + rejection);
                var delivery = rejection.deliveries().getFirst();
                assertTrue(delivery.target());
                assertEquals(1, delivery.deliveryCount(), "first acquisition");
                assertFalse(rejection.commitResults().isEmpty(), "commit reported a partition result");
                rejection.commitResults().values().forEach(result -> assertEquals("OK", result, rejection.toString()));
            }
        }
    }
}
