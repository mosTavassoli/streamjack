package io.github.mostavassoli.streamjack.sample.action;

import static io.github.mostavassoli.streamjack.sample.action.PostgresFollowUpStore.CreateResult.ALREADY_RECORDED;
import static io.github.mostavassoli.streamjack.sample.action.PostgresFollowUpStore.CreateResult.CREATED;
import static io.github.mostavassoli.streamjack.sample.action.PostgresFollowUpStore.CreateResult.IDENTITY_CONFLICT;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalStateException;
import static org.awaitility.Awaitility.await;

import com.github.dockerjava.api.model.ExposedPort;
import com.github.dockerjava.api.model.Ports;
import io.github.mostavassoli.streamjack.sample.action.PostgresFollowUpStore.ActionData;
import io.github.mostavassoli.streamjack.sample.action.PostgresFollowUpStore.BusinessKey;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Execution;
import org.junit.jupiter.api.parallel.ExecutionMode;
import org.postgresql.ds.PGSimpleDataSource;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;

/** Store-level checks. No Kafka consumer, model, or real callback is involved. */
@Testcontainers
@Execution(ExecutionMode.SAME_THREAD)
class PostgresFollowUpStoreTest {

    private static final Duration WAIT = Duration.ofSeconds(15);
    private static final BusinessKey KEY = new BusinessKey("T-1", "message-1");
    private static final ActionData DATA = ActionData.fromMessage("C-1", "Callback request", "Please call me.");

    @Container
    private static final PostgreSQLContainer POSTGRES = new PostgreSQLContainer("postgres:17.11-alpine")
            .withCreateContainerCmdModifier(command -> {
                Ports ports = new Ports();
                ports.bind(ExposedPort.tcp(5432), Ports.Binding.bindIp("127.0.0.1"));
                command.getHostConfig().withPortBindings(ports);
            });

    @BeforeAll
    static void createSchema() throws IOException, SQLException {
        try (var schema = Objects.requireNonNull(
                     PostgresFollowUpStoreTest.class.getResourceAsStream("/db/follow-up-schema.sql"));
             var connection = dataSource("schema").getConnection();
             var statement = connection.createStatement()) {
            statement.execute(new String(schema.readAllBytes(), StandardCharsets.UTF_8));
        }
    }

    @BeforeEach
    void clearRows() throws SQLException {
        try (var connection = dataSource("reset").getConnection(); var statement = connection.createStatement()) {
            statement.execute("TRUNCATE TABLE support_follow_up");
        }
    }

    @Test
    void theSameRequestDoesNotCreateAnotherRowAcrossStoreInstances() throws SQLException {
        assertThat(new PostgresFollowUpStore(dataSource("first")).createCallback(KEY, DATA)).isEqualTo(CREATED);
        assertThat(new PostgresFollowUpStore(dataSource("replacement")).createCallback(KEY, DATA))
                .isEqualTo(ALREADY_RECORDED);
        assertThat(rows()).containsExactly(rowFor(KEY));
    }

    @Test
    void aNewMessageOnTheSameTicketStillCreatesACallbackEvenWithIdenticalText() throws SQLException {
        var store = new PostgresFollowUpStore(dataSource("store"));
        var secondKey = new BusinessKey(KEY.ticketId(), "message-2");

        assertThat(store.createCallback(KEY, DATA)).isEqualTo(CREATED);
        assertThat(store.createCallback(secondKey, DATA)).isEqualTo(CREATED);
        assertThat(rows()).containsExactly(rowFor(KEY), rowFor(secondKey));
    }

    @Test
    void aReusedKeyWithDifferentDataIsAConflictAndKeepsTheOriginalRow() throws SQLException {
        var store = new PostgresFollowUpStore(dataSource("store"));
        assertThat(store.createCallback(KEY, DATA)).isEqualTo(CREATED);

        assertThat(store.createCallback(KEY, ActionData.fromMessage("C-1", "Callback request", "Call me later.")))
                .isEqualTo(IDENTITY_CONFLICT);
        assertThat(store.createCallback(KEY, new ActionData("C-2", DATA.sourceDigest()))).isEqualTo(IDENTITY_CONFLICT);
        assertThat(rows()).containsExactly(rowFor(KEY));
    }

    @Test
    void failureBeforeCommitRollsBackTheInsertAndLeavesTheKeyAvailable() throws SQLException {
        var store = new PostgresFollowUpStore(dataSource("first"), () -> {
            throw new IllegalStateException("injected before commit");
        });

        assertThatIllegalStateException().isThrownBy(() -> store.createCallback(KEY, DATA))
                .withMessage("injected before commit");
        assertThat(rows()).isEmpty();
        assertThat(new PostgresFollowUpStore(dataSource("replacement")).createCallback(KEY, DATA)).isEqualTo(CREATED);
        assertThat(rows()).containsExactly(rowFor(KEY));
    }

    @Test
    void aConcurrentWriterWaitsAndReportsTheCommittedRowAsADuplicate() throws Exception {
        var inserted = new CountDownLatch(1);
        var allowCommit = new CompletableFuture<Void>();
        var first = new PostgresFollowUpStore(dataSource("writer-one"), () -> {
            inserted.countDown();
            waitForCommitPermission(allowCommit);
        });
        var second = new PostgresFollowUpStore(dataSource("writer-two"));

        try (var callers = Executors.newFixedThreadPool(2);
             var observer = dataSource("observer").getConnection()) {
            var winner = callers.submit(() -> first.createCallback(KEY, DATA));
            try {
                assertThat(inserted.await(WAIT.toSeconds(), TimeUnit.SECONDS))
                        .as("first writer reached the checkpoint after INSERT").isTrue();
                assertThat(rows()).isEmpty();
                var contender = callers.submit(() -> second.createCallback(KEY, DATA));

                // Witness real overlap in PostgreSQL rather than assuming that starting two threads caused a race.
                await().alias("second writer blocked by the first transaction").atMost(WAIT)
                        .until(() -> secondWriterIsBlocked(observer));
                allowCommit.complete(null);

                assertThat(winner.get(WAIT.toSeconds(), TimeUnit.SECONDS)).isEqualTo(CREATED);
                assertThat(contender.get(WAIT.toSeconds(), TimeUnit.SECONDS)).isEqualTo(ALREADY_RECORDED);
                assertThat(rows()).containsExactly(rowFor(KEY));
            } finally {
                allowCommit.completeExceptionally(new IllegalStateException("test ended before allowing commit"));
            }
        }
    }

    private static void waitForCommitPermission(CompletableFuture<Void> allowCommit) {
        try {
            allowCommit.get(3 * WAIT.toSeconds(), TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("interrupted before allowing commit", e);
        } catch (ExecutionException | TimeoutException e) {
            throw new IllegalStateException("test did not allow commit", e);
        }
    }

    private static boolean secondWriterIsBlocked(Connection observer) throws SQLException {
        try (var statement = observer.createStatement();
             var result = statement.executeQuery("""
                     SELECT EXISTS (
                         SELECT 1
                         FROM pg_stat_activity waiter
                         JOIN pg_stat_activity holder ON holder.pid = ANY (pg_blocking_pids(waiter.pid))
                         WHERE waiter.application_name = 'writer-two' AND holder.application_name = 'writer-one'
                     )
                     """)) {
            return result.next() && result.getBoolean(1);
        }
    }

    private static PGSimpleDataSource dataSource(String applicationName) {
        var dataSource = new PGSimpleDataSource();
        dataSource.setURL(POSTGRES.getJdbcUrl());
        dataSource.setUser(POSTGRES.getUsername());
        dataSource.setPassword(POSTGRES.getPassword());
        dataSource.setApplicationName(applicationName);
        dataSource.setLoginTimeout(10);
        dataSource.setSocketTimeout(30);
        return dataSource;
    }

    private static List<StoredRow> rows() throws SQLException {
        List<StoredRow> rows = new ArrayList<>();
        try (var connection = dataSource("read-rows").getConnection();
             var statement = connection.createStatement();
             var result = statement.executeQuery("""
                     SELECT ticket_id, message_id, customer_id, action_kind, source_sha256
                     FROM support_follow_up ORDER BY ticket_id, message_id
                     """)) {
            while (result.next()) {
                rows.add(new StoredRow(result.getString(1), result.getString(2), result.getString(3),
                        result.getString(4), result.getString(5)));
            }
        }
        return rows;
    }

    private static StoredRow rowFor(BusinessKey key) {
        return new StoredRow(key.ticketId(), key.messageId(), DATA.customerId(), "callback", DATA.sourceDigest());
    }

    private record StoredRow(String ticketId, String messageId, String customerId, String actionKind, String sourceDigest) {
    }
}
