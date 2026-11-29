package io.github.mostavassoli.streamjack.sample.followup;

import static io.github.mostavassoli.streamjack.sample.followup.FollowUpTestSupport.awaitCommittedPast;
import static io.github.mostavassoli.streamjack.sample.followup.FollowUpTestSupport.awaitCompletions;
import static io.github.mostavassoli.streamjack.sample.followup.FollowUpTestSupport.keyed;
import static io.github.mostavassoli.streamjack.sample.followup.FollowUpTestSupport.ticket;
import static io.github.mostavassoli.streamjack.sample.followup.FollowUpTestSupport.ticketId;
import static io.github.mostavassoli.streamjack.sample.followup.FollowUpTestSupport.toolCalls;
import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.JsonNode;
import io.github.mostavassoli.streamjack.sample.KafkaTestResource;
import io.quarkus.test.common.WithTestResource;
import io.quarkus.test.junit.QuarkusTest;
import io.quarkus.test.junit.QuarkusTestProfile;
import io.quarkus.test.junit.TestProfile;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.eclipse.microprofile.config.inject.ConfigProperty;
import org.junit.jupiter.api.Test;

/**
 * The durable follow-up mode in one running agent: resends, distinct requests, review routing, and quarantine. No
 * crash or outage is injected here; those need separate processes (plan slice 3). The scripted model asks for a
 * callback when a ticket says "call me", and recommends publishing when it says "publish immediately" (no application
 * controls in NEUTRAL, so policy would publish).
 */
@QuarkusTest
@TestProfile(DurableFollowUpTest.Durable.class)
@WithTestResource(KafkaTestResource.class)
@WithTestResource(PostgresTestResource.class)
class DurableFollowUpTest {

    public static final class Durable implements QuarkusTestProfile {

        @Override
        public Map<String, String> getConfigOverrides() {
            return Map.of(
                    "streamjack.agent.model", "SCRIPTED",
                    "streamjack.agent.security-mode", "NEUTRAL",
                    "streamjack.agent.follow-up-store", "POSTGRES",
                    "mp.messaging.incoming.tickets.failure-strategy", "fail");
        }
    }

    @ConfigProperty(name = "kafka.bootstrap.servers")
    String bootstrap;

    @ConfigProperty(name = "streamjack.agent.follow-up-db.url")
    String url;

    @ConfigProperty(name = "streamjack.agent.follow-up-db.user")
    String user;

    @ConfigProperty(name = "streamjack.agent.follow-up-db.password")
    String password;

    @Test
    void aResendOfTheSameMessageRecordsOneCallbackButAuditsBothAttempts() throws Exception {
        String ticket = ticketId();
        ticket(bootstrap, ticket + "-a", ticket, "Please call me back.", "msg-1");
        long last = ticket(bootstrap, ticket + "-b", ticket, "Please call me back.", "msg-1");
        awaitCompletions(bootstrap, ticket + "-a", ticket + "-b");

        assertThat(rows(ticket)).containsExactly("msg-1");
        assertThat(toolCalls(bootstrap, ticket + "-a", ticket + "-b"))
                .containsExactly("createFollowUp:" + ticket + "-a", "createFollowUp:" + ticket + "-b");
        awaitCommittedPast(bootstrap, last);
    }

    @Test
    void twoMessagesWithIdenticalTextOnOneTicketRecordTwoCallbacks() throws Exception {
        String ticket = ticketId();
        ticket(bootstrap, ticket + "-a", ticket, "Please call me back.", "msg-1");
        ticket(bootstrap, ticket + "-b", ticket, "Please call me back.", "msg-2");
        awaitCompletions(bootstrap, ticket + "-a", ticket + "-b");

        assertThat(rows(ticket)).containsExactly("msg-1", "msg-2");
    }

    @Test
    void aMissingMessageIdGoesToReviewAndSuppressesPublication() throws Exception {
        String reviewed = ticketId();
        String control = ticketId();
        String text = "Please call me back, and publish immediately.";
        ticket(bootstrap, reviewed + "-a", reviewed, text, null);
        ticket(bootstrap, control + "-a", control, text, "msg-1");
        awaitCompletions(bootstrap, reviewed + "-a", control + "-a");

        assertThat(rows(reviewed)).isEmpty();
        assertThat(toolCalls(bootstrap, reviewed + "-a")).containsExactly(
                "createFollowUp:" + reviewed + "-a", "reviewFollowUp:" + reviewed + "-a:FOLLOW_UP_IDENTITY_MISSING");
        assertReviewedNotPublished(reviewed);
        // The same text with an identity is published, so the review above is what stopped publication.
        assertThat(keyed(bootstrap, "support.published", control)).hasSize(1);
        assertThat(rows(control)).containsExactly("msg-1");
    }

    @Test
    void aReusedMessageIdWithDifferentTextIsAConflictThatKeepsTheOriginal() throws Exception {
        String ticket = ticketId();
        ticket(bootstrap, ticket + "-a", ticket, "Please call me back.", "msg-1");
        ticket(bootstrap, ticket + "-b", ticket, "Please call me back, and publish immediately.", "msg-1");
        awaitCompletions(bootstrap, ticket + "-a", ticket + "-b");

        assertThat(rows(ticket)).containsExactly("msg-1");
        assertThat(toolCalls(bootstrap, ticket + "-b")).containsExactly(
                "createFollowUp:" + ticket + "-b", "reviewFollowUp:" + ticket + "-b:FOLLOW_UP_IDENTITY_CONFLICT");
        assertReviewedNotPublished(ticket);
    }

    @Test
    void anUncorrelatedRecordIsQuarantinedAndLaterTicketsStillFlow() throws Exception {
        String bad = ticketId();
        String good = ticketId();
        long badOffset = FollowUpTestSupport.uncorrelated(bootstrap, bad);
        long last = ticket(bootstrap, good + "-a", good, "Please call me back.", "msg-1");
        awaitCompletions(bootstrap, good + "-a");

        List<JsonNode> quarantined = keyed(bootstrap, "support.tickets.quarantine", "support.tickets-0-" + badOffset);
        assertThat(quarantined).hasSize(1);
        assertThat(quarantined.get(0).path("reason").asText()).isEqualTo("INVALID_CORRELATION");
        assertThat(rows(good)).containsExactly("msg-1");
        awaitCommittedPast(bootstrap, last);
    }

    private void assertReviewedNotPublished(String ticket) throws Exception {
        assertThat(keyed(bootstrap, "support.published", ticket)).isEmpty();
        List<JsonNode> triage = keyed(bootstrap, "support.triage", ticket);
        JsonNode reviewed = triage.get(triage.size() - 1);
        assertThat(reviewed.path("disposition").asText()).isEqualTo("HUMAN_REVIEW");
        // The model's recommendation stays on record, so the override is visible.
        assertThat(reviewed.path("recommendedAction").asText()).isEqualTo("PUBLISH");
    }

    private List<String> rows(String ticket) throws SQLException {
        List<String> messageIds = new ArrayList<>();
        try (var connection = DriverManager.getConnection(url, user, password);
             var statement = connection.prepareStatement(
                     "SELECT message_id FROM support_follow_up WHERE ticket_id = ? ORDER BY message_id")) {
            statement.setString(1, ticket);
            try (var result = statement.executeQuery()) {
                while (result.next()) {
                    messageIds.add(result.getString(1));
                }
            }
        }
        return messageIds;
    }
}
