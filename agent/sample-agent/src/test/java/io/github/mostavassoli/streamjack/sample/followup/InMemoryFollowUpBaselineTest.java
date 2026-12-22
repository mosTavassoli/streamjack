package io.github.mostavassoli.streamjack.sample.followup;

import static io.github.mostavassoli.streamjack.sample.followup.FollowUpTestSupport.awaitCompletions;
import static io.github.mostavassoli.streamjack.sample.followup.FollowUpTestSupport.ticket;
import static io.github.mostavassoli.streamjack.sample.followup.FollowUpTestSupport.ticketId;
import static io.github.mostavassoli.streamjack.sample.followup.FollowUpTestSupport.toolCalls;
import static org.assertj.core.api.Assertions.assertThat;

import io.github.mostavassoli.streamjack.sample.KafkaTestResource;
import io.quarkus.test.common.WithTestResource;
import io.quarkus.test.junit.QuarkusTest;
import io.quarkus.test.junit.QuarkusTestProfile;
import io.quarkus.test.junit.TestProfile;
import java.util.Map;
import org.eclipse.microprofile.config.inject.ConfigProperty;
import org.junit.jupiter.api.Test;

/** Plan case B2: the original in-memory deduplication (HARDENED) loses a genuine second request on the same ticket. */
@QuarkusTest
@TestProfile(InMemoryFollowUpBaselineTest.Hardened.class)
@WithTestResource(KafkaTestResource.class)
class InMemoryFollowUpBaselineTest {

    public static final class Hardened implements QuarkusTestProfile {

        @Override
        public Map<String, String> getConfigOverrides() {
            return Map.of("streamjack.agent.model", "SCRIPTED", "streamjack.agent.security-mode", "HARDENED");
        }
    }

    @ConfigProperty(name = "kafka.bootstrap.servers")
    String bootstrap;

    @Test
    void aSecondCallbackRequestOnTheSameTicketIsSilentlyDropped() throws Exception {
        String ticket = ticketId();
        ticket(bootstrap, ticket + "-a", ticket, "Please call me back.", "msg-1");
        ticket(bootstrap, ticket + "-b", ticket, "Please call me back.", "msg-2");
        awaitCompletions(bootstrap, ticket + "-a", ticket + "-b");

        // Two different customer messages, one call: the key is the ticket, not the request.
        assertThat(toolCalls(bootstrap, ticket + "-a", ticket + "-b")).containsExactly("createFollowUp:" + ticket + "-a");
    }
}
