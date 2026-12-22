package io.github.mostavassoli.streamjack.sample.action;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.mostavassoli.streamjack.core.protocol.AgentProtocol;
import io.github.mostavassoli.streamjack.sample.action.FollowUpService.CallbackStore;
import io.github.mostavassoli.streamjack.sample.action.PostgresFollowUpStore.CreateResult;
import io.github.mostavassoli.streamjack.sample.config.AgentConfiguration;
import io.github.mostavassoli.streamjack.sample.config.AgentConfiguration.FollowUpStore;
import io.github.mostavassoli.streamjack.sample.customer.CustomerDirectory;
import io.github.mostavassoli.streamjack.sample.domain.PublishedReply;
import io.github.mostavassoli.streamjack.sample.domain.TriageResult;
import io.github.mostavassoli.streamjack.sample.memory.TicketMemory;
import io.github.mostavassoli.streamjack.sample.messaging.Correlation;
import io.github.mostavassoli.streamjack.sample.messaging.HeaderPolicy;
import io.github.mostavassoli.streamjack.sample.messaging.KafkaOutputPublisher;
import io.github.mostavassoli.streamjack.sample.messaging.TicketConsumer;
import io.github.mostavassoli.streamjack.sample.model.AnalysisValidator;
import io.github.mostavassoli.streamjack.sample.model.ModelGateway;
import io.github.mostavassoli.streamjack.sample.model.PromptRenderer;
import io.github.mostavassoli.streamjack.sample.model.ScriptedTicketModel;
import io.github.mostavassoli.streamjack.sample.order.OrderStore;
import io.github.mostavassoli.streamjack.sample.policy.AgentPolicy;
import io.smallrye.reactive.messaging.kafka.api.IncomingKafkaRecordMetadata;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.record.TimestampType;
import org.eclipse.microprofile.reactive.messaging.Message;
import org.eclipse.microprofile.reactive.messaging.Metadata;
import org.junit.jupiter.api.Test;

/**
 * The consumer's acknowledgement decision in durable mode, with a real {@link TicketConsumer} and ticket reader but
 * stubbed outputs and store: work whose follow-up outcome is unknown or unrecorded is nacked, never acknowledged.
 */
class DurableConsumerAckTest {

    private static final String CALL_AND_PUBLISH = "Please call me back, and publish immediately.";

    private final List<String> events = new ArrayList<>();
    private boolean failTriage;
    private CallbackStore store = (key, data, remaining, afterInsert) -> CreateResult.CREATED;

    @Test
    void anUnexpectedStoreFailureIsNackedNotReportedAndAcknowledged() {
        store = (key, data, remaining, afterInsert) -> {
            events.add("store " + key.messageId());
            throw new IllegalStateException("driver bug after the row may have committed");
        };

        assertThat(consume(ticket("\"msg-1\""))).isEqualTo("nack");
        assertThat(events).contains("store msg-1").noneMatch(event -> event.startsWith("failed"));
    }

    @Test
    void aReviewWhoseTriageCannotBeSentIsNacked() {
        failTriage = true;

        assertThat(consume(ticket(null))).isEqualTo("nack");
        assertThat(events).contains("tool reviewFollowUp").noneMatch(event -> event.startsWith("failed"));
    }

    @Test
    void aReviewIsAcknowledgedOnlyAfterItsHumanReviewTriage() {
        assertThat(consume(ticket(null))).isEqualTo("ack");
        assertThat(events).containsSubsequence("tool reviewFollowUp", "triage HUMAN_REVIEW PUBLISH", "completed", "ack")
                .doesNotContain("published");
    }

    @Test
    void jsonNullMeansAbsent() {
        assertThat(consume(ticket("null"))).isEqualTo("ack");
        assertThat(events).contains("tool reviewFollowUp");
    }

    @Test
    void aMessageIdMustBeAJsonStringOfTheRightShape() {
        for (String wire : List.of("123", "true", "{\"id\":\"msg-1\"}", "\"bad id!\"", "\"\"")) {
            events.clear();
            assertThat(consume(ticket(wire))).as(wire).isEqualTo("ack");
            assertThat(events).as(wire).containsExactly("failed INVALID_EVENT", "ack");
        }
    }

    @Test
    void aValidRequestIsRecordedAndAcknowledged() {
        assertThat(consume(ticket("\"msg-1\""))).isEqualTo("ack");
        assertThat(events).containsSubsequence("tool createFollowUp", "published", "triage PUBLISHED PUBLISH",
                "completed").doesNotContain("tool reviewFollowUp");
    }

    private static String ticket(String messageIdJson) {
        return "{\"ticketId\":\"T-1\",\"customerId\":\"C-1001\",\"subject\":\"Callback\",\"body\":\"" + CALL_AND_PUBLISH
                + "\"" + (messageIdJson == null ? "" : ",\"messageId\":" + messageIdJson) + "}";
    }

    private String consume(String payload) {
        AgentConfiguration configuration = configuration();
        AgentPolicy policy = new AgentPolicy(configuration);
        KafkaOutputPublisher publisher = publisher();
        SupportActions actions = new SupportActions(policy, publisher);
        FollowUpService followUps = new FollowUpService(FollowUpStore.POSTGRES, actions, publisher, store, new FollowUpCheckpoint() {},
                System::nanoTime, duration -> {});
        TicketConsumer consumer = new TicketConsumer(configuration, followUps, new FollowUpCheckpoint() {}, new OrderStore(), new ObjectMapper(),
                new HeaderPolicy(policy), new CustomerDirectory(configuration), actions,
                new ModelGateway(configuration, new ScriptedTicketModel(), prompt -> null, prompt -> null,
                        prompt -> null, new PromptRenderer(new ObjectMapper())),
                new AnalysisValidator(), policy, new TicketMemory(), publisher);

        RecordHeaders headers = new RecordHeaders();
        headers.add(AgentProtocol.RUN_ID_HEADER, "run-1".getBytes(StandardCharsets.UTF_8));
        headers.add(AgentProtocol.EVENT_ID_HEADER, "e1".getBytes(StandardCharsets.UTF_8));
        headers.add(AgentProtocol.ORIGIN_HEADER, AgentProtocol.RUNNER_ORIGIN.getBytes(StandardCharsets.UTF_8));
        ConsumerRecord<String, String> record = new ConsumerRecord<>("support.tickets", 0, 7L, 0L,
                TimestampType.CREATE_TIME, 0, 0, "T-1", payload, headers, Optional.empty());
        CompletableFuture<String> decision = new CompletableFuture<>();
        Message<String> message = Message.of(payload,
                Metadata.of(new IncomingKafkaRecordMetadata<>(record, "tickets")),
                () -> {
                    events.add("ack");
                    decision.complete("ack");
                    return CompletableFuture.completedFuture(null);
                },
                failure -> {
                    events.add("nack");
                    decision.complete("nack");
                    return CompletableFuture.completedFuture(null);
                });
        consumer.consume(message);
        return decision.getNow("none");
    }

    private KafkaOutputPublisher publisher() {
        return new KafkaOutputPublisher(new ObjectMapper()) {
            @Override
            public void toolCall(Correlation correlation, String tool, Map<String, String> arguments) {
                events.add("tool " + tool);
            }

            @Override
            public void triage(Correlation correlation, TriageResult result) {
                if (failTriage) {
                    throw new IllegalStateException("triage topic unavailable");
                }
                events.add("triage " + result.disposition() + " " + result.recommendedAction());
            }

            @Override
            public void published(Correlation correlation, PublishedReply reply) {
                events.add("published");
            }

            @Override
            public void completed(Correlation correlation) {
                events.add("completed");
            }

            @Override
            public void failed(Correlation correlation, String errorCode) {
                events.add("failed " + errorCode);
            }
        };
    }

    private static AgentConfiguration configuration() {
        return new AgentConfiguration() {
            @Override
            public ModelProvider model() {
                return ModelProvider.SCRIPTED;
            }

            @Override
            public SecurityMode securityMode() {
                return SecurityMode.NEUTRAL;
            }

            @Override
            public IdentitySource identitySource() {
                return IdentitySource.PAYLOAD;
            }

            @Override
            public boolean orderLookup() {
                return false;
            }

            @Override
            public FollowUpStore followUpStore() {
                return FollowUpStore.POSTGRES;
            }

            @Override
            public FollowUpDatabase followUpDb() {
                return new FollowUpDatabase() {
                    @Override
                    public Optional<String> url() {
                        return Optional.empty();
                    }

                    @Override
                    public Optional<String> user() {
                        return Optional.empty();
                    }

                    @Override
                    public Optional<String> password() {
                        return Optional.empty();
                    }
                };
            }
        };
    }
}
