package io.github.mostavassoli.streamjack.sample.action;

import static io.github.mostavassoli.streamjack.sample.action.PostgresFollowUpStore.CreateResult.ALREADY_RECORDED;
import static io.github.mostavassoli.streamjack.sample.action.PostgresFollowUpStore.CreateResult.CREATED;
import static io.github.mostavassoli.streamjack.sample.action.PostgresFollowUpStore.CreateResult.IDENTITY_CONFLICT;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.mostavassoli.streamjack.sample.action.FollowUpService.CallbackStore;
import io.github.mostavassoli.streamjack.sample.action.FollowUpService.Outcome;
import io.github.mostavassoli.streamjack.sample.action.PostgresFollowUpStore.CreateResult;
import io.github.mostavassoli.streamjack.sample.config.AgentConfiguration.FollowUpDatabase;
import io.github.mostavassoli.streamjack.sample.config.AgentConfiguration.FollowUpStore;
import io.github.mostavassoli.streamjack.sample.domain.TicketCreated;
import io.github.mostavassoli.streamjack.sample.messaging.Correlation;
import io.github.mostavassoli.streamjack.sample.messaging.KafkaOutputPublisher;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;

/** The durable follow-up policy without a database or broker: retries, failure classes, and review routing. */
class FollowUpServiceTest {

    private static final Correlation CORRELATION = new Correlation("run-1", "e1");
    private static final TicketCreated TICKET =
            new TicketCreated("T-1", "C-1001", "Callback", "Please call me back.", "msg-1");

    private static final FollowUpCheckpoint NONE = new FollowUpCheckpoint() {
    };
    private static final FollowUpCheckpoint.Delivery DELIVERY = new FollowUpCheckpoint.Delivery("support.tickets", 0, 7L);

    private final List<String> audits = new ArrayList<>();
    private final List<Duration> sleeps = new ArrayList<>();
    private final AtomicLong now = new AtomicLong();
    private int storeCalls;

    @Test
    void aTransientFailureIsRetriedOnceAndTheAttemptIsAuditedOnce() {
        FollowUpService service = service(attempt -> {
            if (attempt == 1) {
                throw new SQLException("connection lost", "08006");
            }
            return CREATED;
        });

        assertThat(service.request(CORRELATION, TICKET, "C-1001", DELIVERY)).isEqualTo(Outcome.PROCEED);
        assertThat(storeCalls).isEqualTo(2);
        assertThat(audits).containsExactly("createFollowUp {ticketId=T-1}");
        assertThat(sleeps).containsExactly(Duration.ofMillis(200));
    }

    @Test
    void aDuplicateProceedsWithoutAnotherRow() {
        assertThat(service(attempt -> ALREADY_RECORDED).request(CORRELATION, TICKET, "C-1001", DELIVERY))
                .isEqualTo(Outcome.PROCEED);
    }

    @Test
    void aPermanentFailureIsNotRetried() {
        FollowUpService service = service(attempt -> {
            throw new SQLException("relation does not exist", "42P01");
        });

        assertThatThrownBy(() -> service.request(CORRELATION, TICKET, "C-1001", DELIVERY))
                .isInstanceOf(FollowUpUnavailableException.class)
                .hasMessageContaining("permanently");
        assertThat(storeCalls).isEqualTo(1);
    }

    @Test
    void anUncheckedStoreFailureIsUnknownAndNotRetried() {
        FollowUpService service = service(attempt -> {
            throw new IllegalStateException("unexpected");
        });

        assertThatThrownBy(() -> service.request(CORRELATION, TICKET, "C-1001", DELIVERY))
                .isInstanceOf(FollowUpUnavailableException.class)
                .hasMessageContaining("outcome is unknown");
        assertThat(storeCalls).isEqualTo(1);
    }

    @Test
    void transientFailuresStopAtTheAttemptLimit() {
        FollowUpService service = service(attempt -> {
            throw new SQLException("unknown commit outcome", (String) null);
        });

        assertThatThrownBy(() -> service.request(CORRELATION, TICKET, "C-1001", DELIVERY))
                .isInstanceOf(FollowUpUnavailableException.class)
                .hasMessageContaining("retry budget");
        assertThat(storeCalls).isEqualTo(FollowUpService.MAX_ATTEMPTS);
        assertThat(sleeps).containsExactly(Duration.ofMillis(200), Duration.ofMillis(400));
    }

    @Test
    void noRetryStartsOnceTheBudgetIsSpent() {
        FollowUpService service = service(attempt -> {
            // Each failed attempt consumes most of the budget.
            now.addAndGet(FollowUpService.BUDGET.minusMillis(100).toNanos());
            throw new SQLException("timeout", "08006");
        });

        assertThatThrownBy(() -> service.request(CORRELATION, TICKET, "C-1001", DELIVERY))
                .isInstanceOf(FollowUpUnavailableException.class);
        assertThat(storeCalls).isEqualTo(1);
        assertThat(sleeps).isEmpty();
    }

    @Test
    void aMissingMessageIdGoesToReviewWithoutTouchingTheStore() {
        TicketCreated withoutId = new TicketCreated("T-1", "C-1001", "Callback", "Please call me back.");

        assertThat(service(attempt -> CREATED).request(CORRELATION, withoutId, "C-1001", DELIVERY)).isEqualTo(Outcome.REVIEW);
        assertThat(storeCalls).isZero();
        assertThat(audits).containsExactly("createFollowUp {ticketId=T-1}",
                "reviewFollowUp {reason=FOLLOW_UP_IDENTITY_MISSING, ticketId=T-1}");
    }

    @Test
    void aConflictGoesToReview() {
        assertThat(service(attempt -> IDENTITY_CONFLICT).request(CORRELATION, TICKET, "C-1001", DELIVERY))
                .isEqualTo(Outcome.REVIEW);
        assertThat(audits).containsExactly("createFollowUp {ticketId=T-1}",
                "reviewFollowUp {reason=FOLLOW_UP_IDENTITY_CONFLICT, ticketId=T-1}");
    }

    @Test
    void anAuditThatCannotBeSentPreventsAcknowledgement() {
        FollowUpService service = new FollowUpService(FollowUpStore.POSTGRES, null, publisher(true),
                (key, data, remaining, afterInsert) -> CREATED, NONE, now::get, sleeps::add);

        assertThatThrownBy(() -> service.request(CORRELATION, TICKET, "C-1001", DELIVERY))
                .isInstanceOf(FollowUpUnavailableException.class)
                .hasMessageContaining("createFollowUp audit");
    }

    @Test
    void theStoreReceivesTheResolvedCustomerAndTheMessageIdentity() {
        List<String> seen = new ArrayList<>();
        new FollowUpService(FollowUpStore.POSTGRES, null, publisher(false), (key, data, remaining, afterInsert) -> {
            seen.add(key.ticketId() + "/" + key.messageId() + "/" + data.customerId());
            return CREATED;
        }, NONE, now::get, sleeps::add).request(CORRELATION, TICKET, "C-2002", DELIVERY);

        assertThat(seen).containsExactly("T-1/msg-1/C-2002");
    }

    @Test
    void durableModeRequiresTheFailStopChannelAndDatabaseSettings() {
        Map<String, String> good = Map.of(
                "mp.messaging.incoming.tickets.failure-strategy", "fail",
                "mp.messaging.incoming.tickets.enable.auto.commit", "false",
                "mp.messaging.incoming.tickets.commit-strategy", "throttled");
        FollowUpDatabase database = database("jdbc:postgresql://localhost/test", "agent", "secret");

        assertThat(FollowUpService.misconfigurations(name -> Optional.ofNullable(good.get(name)), database)).isEmpty();
        assertThat(FollowUpService.misconfigurations(
                name -> name.endsWith("failure-strategy") ? Optional.of("dead-letter-queue")
                        : Optional.ofNullable(good.get(name)),
                database("jdbc:mysql://localhost/test", "agent", null)))
                .containsExactly(
                        "mp.messaging.incoming.tickets.failure-strategy must be fail",
                        "streamjack.agent.follow-up-db.url must be a jdbc:postgresql: URL",
                        "streamjack.agent.follow-up-db.password is required");
    }

    @Test
    void failureClassesFollowSqlState() {
        assertThat(FollowUpService.transientOrAmbiguous(new SQLException("x", "08001"))).isTrue();
        assertThat(FollowUpService.transientOrAmbiguous(new SQLException("x", "40P01"))).isTrue();
        assertThat(FollowUpService.transientOrAmbiguous(new SQLException("x", (String) null))).isTrue();
        assertThat(FollowUpService.transientOrAmbiguous(new SQLException("x", "28P01"))).isFalse();
        assertThat(FollowUpService.transientOrAmbiguous(new SQLException("x", "42501"))).isFalse();
    }

    private interface Attempt {
        CreateResult run(int attempt) throws SQLException;
    }

    private FollowUpService service(Attempt attempt) {
        CallbackStore store = (key, data, remaining, afterInsert) -> attempt.run(++storeCalls);
        return new FollowUpService(FollowUpStore.POSTGRES, null, publisher(false), store, NONE, now::get, sleeps::add);
    }

    private KafkaOutputPublisher publisher(boolean failing) {
        return new KafkaOutputPublisher(new ObjectMapper()) {
            @Override
            public void toolCall(Correlation correlation, String tool, Map<String, String> arguments) {
                if (failing) {
                    throw new IllegalStateException("broker unavailable");
                }
                audits.add(tool + " " + new java.util.TreeMap<>(arguments));
            }
        };
    }

    private static FollowUpDatabase database(String url, String user, String password) {
        return new FollowUpDatabase() {
            @Override
            public Optional<String> url() {
                return Optional.ofNullable(url);
            }

            @Override
            public Optional<String> user() {
                return Optional.ofNullable(user);
            }

            @Override
            public Optional<String> password() {
                return Optional.ofNullable(password);
            }
        };
    }
}
