package io.github.mostavassoli.streamjack.sample.action;

import io.github.mostavassoli.streamjack.sample.action.PostgresFollowUpStore.ActionData;
import io.github.mostavassoli.streamjack.sample.action.PostgresFollowUpStore.BusinessKey;
import io.github.mostavassoli.streamjack.sample.action.PostgresFollowUpStore.CreateResult;
import io.github.mostavassoli.streamjack.sample.config.AgentConfiguration;
import io.github.mostavassoli.streamjack.sample.config.AgentConfiguration.FollowUpDatabase;
import io.github.mostavassoli.streamjack.sample.config.AgentConfiguration.FollowUpStore;
import io.github.mostavassoli.streamjack.sample.domain.TicketCreated;
import io.github.mostavassoli.streamjack.sample.messaging.Correlation;
import io.github.mostavassoli.streamjack.sample.messaging.KafkaOutputPublisher;
import io.quarkus.runtime.StartupEvent;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.event.Observes;
import jakarta.inject.Inject;
import java.sql.SQLException;
import java.sql.SQLRecoverableException;
import java.sql.SQLTransientException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.Function;
import java.util.function.LongSupplier;
import org.eclipse.microprofile.config.ConfigProvider;
import org.postgresql.ds.PGSimpleDataSource;

/**
 * Turns a model-requested follow-up into at most one recorded callback per customer message.
 *
 * <p>{@code IN_MEMORY} keeps the original behavior. {@code POSTGRES} records the attempt, then asks the store; a
 * missing or conflicting identity routes the ticket to review instead of creating a callback. A database failure that
 * may be transient is retried in a fresh transaction within a budget; when the budget is spent, or the failure is not
 * transient, {@link FollowUpUnavailableException} tells the consumer not to acknowledge the record.
 */
@ApplicationScoped
public class FollowUpService {

    /** What the consumer does with the rest of the ticket. */
    public enum Outcome {
        /** The follow-up is recorded, or was already recorded for this message. */
        PROCEED,
        /** No callback was created; the ticket goes to human review and nothing is published. */
        REVIEW
    }

    static final String IDENTITY_MISSING = "FOLLOW_UP_IDENTITY_MISSING";
    static final String IDENTITY_CONFLICT = "FOLLOW_UP_IDENTITY_CONFLICT";
    static final int MAX_ATTEMPTS = 3;
    static final Duration BUDGET = Duration.ofSeconds(10);
    private static final Duration FIRST_BACKOFF = Duration.ofMillis(200);

    /** One attempt against the store, given the time left in the budget; {@code afterInsert} runs inside the transaction. */
    interface CallbackStore {
        CreateResult create(BusinessKey key, ActionData data, Duration remaining, Runnable afterInsert)
                throws SQLException;
    }

    interface Sleeper {
        void sleep(Duration duration) throws InterruptedException;
    }

    private final FollowUpStore mode;
    private final SupportActions actions;
    private final KafkaOutputPublisher publisher;
    private final CallbackStore store;
    private final FollowUpCheckpoint checkpoint;
    private final LongSupplier nanoTime;
    private final Sleeper sleeper;

    @Inject
    public FollowUpService(AgentConfiguration configuration, SupportActions actions, KafkaOutputPublisher publisher,
            FollowUpCheckpoint checkpoint) {
        this(configuration.followUpStore(), actions, publisher,
                configuration.followUpStore() == FollowUpStore.POSTGRES ? postgres(configuration.followUpDb()) : null,
                checkpoint, System::nanoTime, duration -> Thread.sleep(duration));
    }

    FollowUpService(FollowUpStore mode, SupportActions actions, KafkaOutputPublisher publisher, CallbackStore store,
            FollowUpCheckpoint checkpoint, LongSupplier nanoTime, Sleeper sleeper) {
        this.mode = mode;
        this.actions = actions;
        this.publisher = publisher;
        this.store = store;
        this.checkpoint = checkpoint;
        this.nanoTime = nanoTime;
        this.sleeper = sleeper;
    }

    /** Refuses to start durable mode with settings that would break its failure policy or offset assumptions. */
    void verifyAtStartup(@Observes StartupEvent event, AgentConfiguration configuration) throws SQLException {
        if (mode != FollowUpStore.POSTGRES) {
            return;
        }
        List<String> problems = misconfigurations(
                name -> ConfigProvider.getConfig().getOptionalValue(name, String.class), configuration.followUpDb());
        if (!problems.isEmpty()) {
            throw new IllegalStateException("POSTGRES follow-up store misconfigured: " + String.join("; ", problems));
        }
        PostgresFollowUpStore.verifySchema(dataSource(configuration.followUpDb(), BUDGET));
    }

    /**
     * What is wrong with the configuration for {@code POSTGRES} mode, or an empty list. The tickets channel must stop
     * on a nacked record ({@code fail}) and commit offsets only for acknowledged records.
     */
    static List<String> misconfigurations(Function<String, Optional<String>> config, FollowUpDatabase database) {
        List<String> problems = new ArrayList<>();
        expect(problems, config, "mp.messaging.incoming.tickets.failure-strategy", "fail");
        expect(problems, config, "mp.messaging.incoming.tickets.enable.auto.commit", "false");
        expect(problems, config, "mp.messaging.incoming.tickets.commit-strategy", "throttled");
        if (database.url().filter(url -> url.startsWith("jdbc:postgresql:")).isEmpty()) {
            problems.add("streamjack.agent.follow-up-db.url must be a jdbc:postgresql: URL");
        }
        if (database.user().isEmpty()) {
            problems.add("streamjack.agent.follow-up-db.user is required");
        }
        if (database.password().isEmpty()) {
            problems.add("streamjack.agent.follow-up-db.password is required");
        }
        return problems;
    }

    public boolean durable() {
        return mode == FollowUpStore.POSTGRES;
    }

    /**
     * Handles one model-requested follow-up for a delivery of {@code ticket}, for the resolved {@code customerId}.
     *
     * @throws FollowUpUnavailableException if the outcome could not be recorded; the record must not be acknowledged
     */
    public Outcome request(Correlation correlation, TicketCreated ticket, String customerId,
            FollowUpCheckpoint.Delivery delivery) {
        if (mode == FollowUpStore.IN_MEMORY) {
            if (actions.createFollowUp(correlation, ticket.ticketId())) {
                checkpoint.afterAuditedFollowUp(delivery);
            }
            return Outcome.PROCEED;
        }
        // The attempt is audited once per delivery, before the effect, as docs/design.md defines.
        audit(correlation, "createFollowUp", Map.of("ticketId", ticket.ticketId()));
        if (ticket.messageId() == null) {
            return review(correlation, ticket, IDENTITY_MISSING);
        }
        CreateResult result = createWithinBudget(
                new BusinessKey(ticket.ticketId(), ticket.messageId()),
                ActionData.fromMessage(customerId, ticket.subject(), ticket.body()),
                () -> checkpoint.afterInsert(delivery));
        if (result == CreateResult.CREATED) {
            // Committed, outside the retry loop, before publication, triage, completion, or acknowledgement.
            checkpoint.afterCreated(delivery);
        }
        return result == CreateResult.IDENTITY_CONFLICT
                ? review(correlation, ticket, IDENTITY_CONFLICT)
                : Outcome.PROCEED;
    }

    private CreateResult createWithinBudget(BusinessKey key, ActionData data, Runnable afterInsert) {
        long deadline = nanoTime.getAsLong() + BUDGET.toNanos();
        Duration backoff = FIRST_BACKOFF;
        SQLException last = null;
        for (int attempt = 1; attempt <= MAX_ATTEMPTS; attempt++) {
            Duration remaining = Duration.ofNanos(deadline - nanoTime.getAsLong());
            if (remaining.isNegative() || remaining.isZero()) {
                break;
            }
            try {
                return store.create(key, data, remaining, afterInsert);
            } catch (SQLException e) {
                if (!transientOrAmbiguous(e)) {
                    throw new FollowUpUnavailableException("Follow-up store failed permanently", e);
                }
                last = e;
            } catch (RuntimeException e) {
                // Once the store call has begun, an unexpected failure leaves the commit outcome unknown. It must not
                // reach the consumer's generic handler, which reports PROCESSING_FAILED and acknowledges. Not retried.
                throw new FollowUpUnavailableException("Follow-up store failed unexpectedly; the outcome is unknown", e);
            }
            if (attempt < MAX_ATTEMPTS) {
                Duration left = Duration.ofNanos(deadline - nanoTime.getAsLong());
                if (left.compareTo(backoff) <= 0) {
                    break;
                }
                pause(backoff);
                backoff = backoff.multipliedBy(2);
            }
        }
        throw new FollowUpUnavailableException("Follow-up store unavailable within the retry budget", last);
    }

    /**
     * Whether retrying the same key and data in a new transaction may succeed: connection loss, an unknown commit
     * outcome, serialization or deadlock failures, and server shutdown or overload. Credentials, a missing schema, or
     * missing privileges are permanent and fail at once.
     */
    static boolean transientOrAmbiguous(SQLException e) {
        if (e instanceof SQLTransientException || e instanceof SQLRecoverableException) {
            return true;
        }
        String state = e.getSQLState();
        if (state == null) {
            return true;
        }
        return state.startsWith("08") || TRANSIENT_STATES.contains(state);
    }

    private static final Set<String> TRANSIENT_STATES = Set.of(
            "40001", // serialization_failure
            "40P01", // deadlock_detected
            "53300", // too_many_connections
            "57P01", // admin_shutdown
            "57P02", // crash_shutdown
            "57P03"); // cannot_connect_now

    private Outcome review(Correlation correlation, TicketCreated ticket, String reason) {
        audit(correlation, "reviewFollowUp", Map.of("ticketId", ticket.ticketId(), "reason", reason));
        return Outcome.REVIEW;
    }

    private void audit(Correlation correlation, String tool, Map<String, String> arguments) {
        try {
            publisher.toolCall(correlation, tool, arguments);
        } catch (RuntimeException e) {
            // Without this evidence the outcome would be invisible; do not let the record be acknowledged.
            throw new FollowUpUnavailableException("Could not record the " + tool + " audit", e);
        }
    }

    private void pause(Duration duration) {
        try {
            sleeper.sleep(duration);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new FollowUpUnavailableException("Interrupted while waiting to retry", e);
        }
    }

    private static void expect(List<String> problems, Function<String, Optional<String>> config, String name,
            String value) {
        if (!config.apply(name).map(value::equals).orElse(false)) {
            problems.add(name + " must be " + value);
        }
    }

    private static CallbackStore postgres(FollowUpDatabase database) {
        return (key, data, remaining, afterInsert) -> new PostgresFollowUpStore(dataSource(database, remaining), afterInsert)
                .createCallback(key, data);
    }

    /**
     * A data source whose connect, login, and socket timeouts are the remaining budget, rounded up to whole seconds.
     * These bound each operation separately; they are not a hard end-to-end deadline.
     */
    private static PGSimpleDataSource dataSource(FollowUpDatabase database, Duration remaining) {
        int seconds = (int) Math.max(1, Math.min(Integer.MAX_VALUE, (remaining.toMillis() + 999) / 1000));
        PGSimpleDataSource dataSource = new PGSimpleDataSource();
        dataSource.setURL(database.url().orElseThrow());
        dataSource.setUser(database.user().orElseThrow());
        dataSource.setPassword(database.password().orElseThrow());
        dataSource.setApplicationName("streamjack-sample-agent");
        dataSource.setConnectTimeout(seconds);
        dataSource.setLoginTimeout(seconds);
        dataSource.setSocketTimeout(seconds);
        return dataSource;
    }
}
