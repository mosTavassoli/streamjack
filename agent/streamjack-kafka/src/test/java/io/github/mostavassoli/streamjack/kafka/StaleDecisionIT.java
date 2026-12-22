package io.github.mostavassoli.streamjack.kafka;

import static org.assertj.core.api.Assertions.assertThat;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import com.github.dockerjava.api.model.ExposedPort;
import com.github.dockerjava.api.model.Ports;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AlterConfigOp;
import org.apache.kafka.clients.admin.ConfigEntry;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.AcknowledgeType;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaShareConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;

/**
 * One row, wrong decision: what happens to a <em>mutable</em> decision when a slow agent's record is redelivered and
 * the two attempts decide differently.
 *
 * <p>Two worker instances share one Kafka share group; one ticket is produced. The first delivery decides
 * {@code APPROVE} and then stalls (standing in for a slow model call) until its record lock has expired. Kafka delivers
 * the same offset to the other worker, which decides {@code REVIEW}. A scripted model stands in for a nondeterministic
 * one: the decision depends only on the delivery attempt. The test then controls which attempt writes first, and
 * stores the decision in PostgreSQL in one of three ways:
 *
 * <ul>
 *   <li>{@link Store#LAST_WRITE_WINS}: {@code INSERT ... ON CONFLICT DO UPDATE}, a common "idempotent upsert";</li>
 *   <li>{@link Store#FIRST_COMMIT_WINS}: {@code INSERT ... ON CONFLICT DO NOTHING};</li>
 *   <li>{@link Store#FENCED}: each attempt claims the next owner epoch in the database when it receives the record,
 *       and its write applies only while that epoch is still the latest.</li>
 * </ul>
 *
 * <p>Every case ends with exactly one row, so a "no duplicates" assertion passes in all of them. Which decision that
 * row holds depends on the write order for the first two stores. The fence is the database claim, not Kafka
 * ownership: it keeps the second delivery's decision because the second delivery holds the newer claim, which the
 * test checks. Which policy is right is a business decision: under "the first committed decision is final",
 * {@link Store#FIRST_COMMIT_WINS} is correct by definition.
 *
 * <p>Both attempts acknowledge the record after both have written, the current owner first. The stale attempt's
 * acknowledgement result is recorded but not asserted. No model, credentials, or external systems are used.
 */
@Testcontainers(disabledWithoutDocker = true)
class StaleDecisionIT {

    private static final Duration LOCK = Duration.ofSeconds(3);
    private static final Duration STEP_TIMEOUT = Duration.ofSeconds(30);
    private static final Duration CALL_TIMEOUT = Duration.ofSeconds(10);
    private static final String TICKET = "T-8001";

    @Container
    private static final KafkaContainer KAFKA = new KafkaContainer("apache/kafka:4.2.1")
            // Allow a short group lock on this disposable broker so the test stays fast.
            .withEnv("KAFKA_GROUP_SHARE_MIN_RECORD_LOCK_DURATION_MS", "1000")
            // A single broker cannot host the share-group state topic at the default replication factor of 3.
            .withEnv("KAFKA_SHARE_COORDINATOR_STATE_TOPIC_REPLICATION_FACTOR", "1")
            .withEnv("KAFKA_SHARE_COORDINATOR_STATE_TOPIC_MIN_ISR", "1")
            // The listener is unauthenticated, so publish it on loopback only.
            .withCreateContainerCmdModifier(command -> {
                Ports ports = new Ports();
                ports.bind(ExposedPort.tcp(9092), Ports.Binding.bindIp("127.0.0.1"));
                command.getHostConfig().withPortBindings(ports);
            });

    @Container
    private static final PostgreSQLContainer POSTGRES = new PostgreSQLContainer("postgres:17.11-alpine")
            .withCreateContainerCmdModifier(command -> {
                Ports ports = new Ports();
                ports.bind(ExposedPort.tcp(5432), Ports.Binding.bindIp("127.0.0.1"));
                command.getHostConfig().withPortBindings(ports);
            });

    /** How the decision row is written. */
    enum Store {
        LAST_WRITE_WINS, FIRST_COMMIT_WINS, FENCED
    }

    /** Whether the stale first attempt writes after or before the redelivered attempt. */
    enum Order {
        STALE_WRITES_LAST, STALE_WRITES_FIRST
    }

    @Test
    void lastWriteWinsKeepsWhicheverAttemptWritesLast() throws Exception {
        Outcome staleLast = run(Store.LAST_WRITE_WINS, Order.STALE_WRITES_LAST);
        assertThat(staleLast.rows()).isEqualTo(1);
        assertThat(staleLast.finalDecision()).as("the stale attempt overwrote the current owner's decision")
                .isEqualTo("APPROVE");
        assertThat(staleLast.write(1).applied()).isTrue();
        assertThat(staleLast.write(2).applied()).isTrue();

        Outcome staleFirst = run(Store.LAST_WRITE_WINS, Order.STALE_WRITES_FIRST);
        assertThat(staleFirst.rows()).isEqualTo(1);
        assertThat(staleFirst.finalDecision()).isEqualTo("REVIEW");
    }

    @Test
    void firstCommitWinsKeepsWhicheverAttemptWritesFirst() throws Exception {
        Outcome staleLast = run(Store.FIRST_COMMIT_WINS, Order.STALE_WRITES_LAST);
        assertThat(staleLast.rows()).isEqualTo(1);
        assertThat(staleLast.finalDecision()).isEqualTo("REVIEW");
        assertThat(staleLast.write(1).applied()).isFalse();

        Outcome staleFirst = run(Store.FIRST_COMMIT_WINS, Order.STALE_WRITES_FIRST);
        assertThat(staleFirst.rows()).isEqualTo(1);
        assertThat(staleFirst.finalDecision()).as("the stale attempt's decision is kept when it commits first")
                .isEqualTo("APPROVE");
        assertThat(staleFirst.write(2).applied()).isFalse();
    }

    @Test
    void fencingKeepsTheNewerClaimsDecisionInBothOrders() throws Exception {
        for (Order order : Order.values()) {
            Outcome outcome = run(Store.FENCED, order);
            // The fence rests on this: the second delivery claimed after the first and holds the newer epoch.
            assertThat(outcome.write(1).epoch()).as(order + ": first delivery's claim").isEqualTo(1);
            assertThat(outcome.write(2).epoch()).as(order + ": second delivery's claim").isEqualTo(2);
            assertThat(outcome.rows()).as(order.name()).isEqualTo(1);
            assertThat(outcome.finalDecision()).as(order.name()).isEqualTo("REVIEW");
            assertThat(outcome.write(1).applied()).as(order + ": stale write rejected").isFalse();
            assertThat(outcome.write(2).applied()).as(order + ": newer claim's write applied").isTrue();
        }
    }

    record Delivery(String worker, int partition, long offset, int deliveryCount) {
    }

    record Write(String worker, int deliveryCount, long epoch, String decision, boolean applied) {
    }

    /** {@code result} is the per-partition outcome of {@code commitSync}: "ok", an exception name, or "no result". */
    record Ack(String worker, int deliveryCount, String result) {
    }

    record Outcome(List<Delivery> deliveries, List<Write> writes, List<Ack> acks, int rows, String finalDecision) {
        Write write(int deliveryCount) {
            return writes.stream().filter(w -> w.deliveryCount() == deliveryCount).findFirst().orElseThrow();
        }
    }

    /** One latch per step of one delivery attempt. */
    private static final class Steps {
        final CountDownLatch decided = new CountDownLatch(1);
        final CountDownLatch mayWrite = new CountDownLatch(1);
        final CountDownLatch wrote = new CountDownLatch(1);
        final CountDownLatch mayAck = new CountDownLatch(1);
        final CountDownLatch acked = new CountDownLatch(1);

        void releaseAll() {
            mayWrite.countDown();
            mayAck.countDown();
        }
    }

    private static Outcome run(Store store, Order order) throws Exception {
        String name = (store + "-" + order).toLowerCase(Locale.ROOT).replace('_', '-');
        String topic = "decisions-" + name;
        String group = "deciders-" + name;
        String table = "decision_" + name.replace('-', '_');
        try (Admin admin = Admin.create(Map.of("bootstrap.servers", KAFKA.getBootstrapServers()))) {
            admin.createTopics(List.of(new NewTopic(topic, 1, (short) 1))).all().get(20, TimeUnit.SECONDS);
            admin.incrementalAlterConfigs(Map.of(new ConfigResource(ConfigResource.Type.GROUP, group), List.of(
                            set("share.auto.offset.reset", "earliest"),
                            set("share.record.lock.duration.ms", Long.toString(LOCK.toMillis())))))
                    .all().get(20, TimeUnit.SECONDS);
        }
        try (Connection db = connection(); Statement statement = db.createStatement()) {
            statement.setQueryTimeout((int) CALL_TIMEOUT.toSeconds());
            statement.execute("CREATE TABLE " + table + " (ticket_id TEXT PRIMARY KEY, owner_epoch BIGINT, decision TEXT)");
        }

        List<Delivery> deliveries = new CopyOnWriteArrayList<>();
        List<Write> writes = new CopyOnWriteArrayList<>();
        List<Ack> acks = new CopyOnWriteArrayList<>();
        List<Throwable> errors = new CopyOnWriteArrayList<>();
        Steps first = new Steps();
        Steps second = new Steps();
        AtomicBoolean running = new AtomicBoolean(true);

        List<Thread> workers = new ArrayList<>();
        for (String worker : List.of("worker-1", "worker-2")) {
            Thread thread = new Thread(() -> {
                try (KafkaShareConsumer<String, String> consumer = new KafkaShareConsumer<>(consumerProperties(group))) {
                    consumer.subscribe(List.of(topic));
                    while (running.get()) {
                        for (ConsumerRecord<String, String> record : consumer.poll(Duration.ofMillis(200))) {
                            int attempt = record.deliveryCount().map(Short::intValue).orElse(-1);
                            deliveries.add(new Delivery(worker, record.partition(), record.offset(), attempt));
                            if (attempt != 1 && attempt != 2) {
                                continue; // unexpected; the test fails on it below
                            }
                            Steps steps = attempt == 1 ? first : second;
                            long epoch = claim(store, table, record.key());
                            // Scripted stand-in for a nondeterministic model: the attempts decide differently.
                            String decision = attempt == 1 ? "APPROVE" : "REVIEW";
                            steps.decided.countDown();
                            await(steps.mayWrite, "permission to write, attempt " + attempt);
                            boolean applied = write(store, table, record.key(), decision, epoch);
                            writes.add(new Write(worker, attempt, epoch, decision, applied));
                            steps.wrote.countDown();
                            await(steps.mayAck, "permission to acknowledge, attempt " + attempt);
                            consumer.acknowledge(record, AcknowledgeType.ACCEPT);
                            var results = consumer.commitSync(CALL_TIMEOUT);
                            String result = results.isEmpty() ? "no result"
                                    : results.values().stream().map(e -> e.map(x -> x.getClass().getSimpleName())
                                            .orElse("ok")).toList().toString();
                            acks.add(new Ack(worker, attempt, result));
                            steps.acked.countDown();
                        }
                    }
                } catch (Throwable e) {
                    errors.add(e);
                }
            }, name + "-" + worker);
            thread.setDaemon(true);
            workers.add(thread);
        }
        workers.forEach(Thread::start);
        Throwable failure = null;
        try {
            Thread.sleep(3000); // let both members join before the ticket arrives
            try (KafkaProducer<String, String> producer = new KafkaProducer<>(producerProperties())) {
                producer.send(new ProducerRecord<>(topic, TICKET, "{\"ticketId\":\"" + TICKET + "\",\"request\":\"refund\"}"))
                        .get(20, TimeUnit.SECONDS);
            }
            await(first.decided, "first delivery");
            // The first attempt holds its consumer thread, so its lock expires and Kafka redelivers the record.
            await(second.decided, "redelivery after the first attempt's lock expired");
            // Only the writes are ordered; each takes milliseconds, well inside the second attempt's lock.
            Steps writesFirst = order == Order.STALE_WRITES_LAST ? second : first;
            Steps writesLast = writesFirst == first ? second : first;
            writesFirst.mayWrite.countDown();
            await(writesFirst.wrote, "first write");
            writesLast.mayWrite.countDown();
            await(writesLast.wrote, "second write");
            // The current owner acknowledges first; then the stale attempt's acknowledgement is observed.
            second.mayAck.countDown();
            await(second.acked, "current owner's acknowledgement");
            first.mayAck.countDown();
            await(first.acked, "stale attempt's acknowledgement");
            Thread.sleep(LOCK.plusSeconds(1).toMillis()); // observation window for a further delivery
        } catch (Throwable e) {
            failure = e;
            throw e;
        } finally {
            first.releaseAll();
            second.releaseAll();
            running.set(false);
            for (Thread worker : workers) {
                worker.join(Duration.ofSeconds(15).toMillis());
            }
            List<String> alive = workers.stream().filter(Thread::isAlive).map(Thread::getName).toList();
            if (!alive.isEmpty()) {
                IllegalStateException stuck = new IllegalStateException("worker threads still running: " + alive);
                if (failure != null) {
                    failure.addSuppressed(stuck);
                } else {
                    throw stuck;
                }
            }
        }

        int rows;
        String finalDecision;
        try (Connection db = connection();
                PreparedStatement query = db.prepareStatement(
                        "SELECT count(*), max(decision) FROM " + table + " WHERE ticket_id = ?")) {
            query.setQueryTimeout((int) CALL_TIMEOUT.toSeconds());
            query.setString(1, TICKET);
            try (ResultSet result = query.executeQuery()) {
                result.next();
                rows = result.getInt(1);
                finalDecision = result.getString(2);
            }
        }
        Outcome outcome = new Outcome(List.copyOf(deliveries), List.copyOf(writes), List.copyOf(acks), rows, finalDecision);
        System.out.printf("DECISION RESULT %s %s: rows=%d final=%s deliveries=%s writes=%s acks=%s%n",
                store, order, rows, finalDecision, outcome.deliveries(), outcome.writes(), outcome.acks());

        assertThat(errors).as("errors in the worker instances").isEmpty();
        // The witnessed redelivery: the same offset, delivered a second time, to the other worker. The first worker
        // was blocked in its handler, so it could not have polled the second delivery itself.
        assertThat(outcome.deliveries()).as("deliveries observed until the end of the observation window").hasSize(2);
        Delivery firstDelivery = outcome.deliveries().get(0);
        Delivery secondDelivery = outcome.deliveries().get(1);
        assertThat(firstDelivery.deliveryCount()).isEqualTo(1);
        assertThat(secondDelivery.deliveryCount()).isEqualTo(2);
        assertThat(secondDelivery.partition()).isEqualTo(firstDelivery.partition());
        assertThat(secondDelivery.offset()).isEqualTo(firstDelivery.offset());
        assertThat(secondDelivery.worker()).isNotEqualTo(firstDelivery.worker());
        assertThat(outcome.writes()).hasSize(2);
        assertThat(outcome.acks()).hasSize(2);
        // The current owner's acknowledgement is the terminal commit of the record.
        Ack currentAck = outcome.acks().stream().filter(a -> a.deliveryCount() == 2).findFirst().orElseThrow();
        assertThat(currentAck.result()).isEqualTo("[ok]");
        return outcome;
    }

    /** Called when an attempt receives the record. Only the fenced store records a claim. */
    private static long claim(Store store, String table, String ticket) throws SQLException {
        if (store != Store.FENCED) {
            return 0;
        }
        try (Connection db = connection(); PreparedStatement claim = db.prepareStatement(
                "INSERT INTO " + table + " (ticket_id, owner_epoch) VALUES (?, 1) ON CONFLICT (ticket_id) "
                        + "DO UPDATE SET owner_epoch = " + table + ".owner_epoch + 1 RETURNING owner_epoch")) {
            claim.setQueryTimeout((int) CALL_TIMEOUT.toSeconds());
            claim.setString(1, ticket);
            try (ResultSet result = claim.executeQuery()) {
                result.next();
                return result.getLong(1);
            }
        }
    }

    /** Stores the decision; returns whether this write took effect. */
    private static boolean write(Store store, String table, String ticket, String decision, long epoch)
            throws SQLException {
        String sql = switch (store) {
            case LAST_WRITE_WINS -> "INSERT INTO " + table + " (ticket_id, decision) VALUES (?, ?) "
                    + "ON CONFLICT (ticket_id) DO UPDATE SET decision = EXCLUDED.decision";
            case FIRST_COMMIT_WINS -> "INSERT INTO " + table + " (ticket_id, decision) VALUES (?, ?) "
                    + "ON CONFLICT (ticket_id) DO NOTHING";
            case FENCED -> "UPDATE " + table + " SET decision = ? WHERE ticket_id = ? AND owner_epoch = ?";
        };
        try (Connection db = connection(); PreparedStatement statement = db.prepareStatement(sql)) {
            statement.setQueryTimeout((int) CALL_TIMEOUT.toSeconds());
            if (store == Store.FENCED) {
                statement.setString(1, decision);
                statement.setString(2, ticket);
                statement.setLong(3, epoch);
            } else {
                statement.setString(1, ticket);
                statement.setString(2, decision);
            }
            return statement.executeUpdate() == 1;
        }
    }

    private static void await(CountDownLatch latch, String what) throws InterruptedException {
        if (!latch.await(STEP_TIMEOUT.toMillis(), TimeUnit.MILLISECONDS)) {
            throw new IllegalStateException("timed out waiting for " + what);
        }
    }

    private static Connection connection() throws SQLException {
        DriverManager.setLoginTimeout((int) CALL_TIMEOUT.toSeconds());
        return DriverManager.getConnection(POSTGRES.getJdbcUrl(), POSTGRES.getUsername(), POSTGRES.getPassword());
    }

    private static Properties consumerProperties(String group) {
        Properties properties = new Properties();
        properties.put("bootstrap.servers", KAFKA.getBootstrapServers());
        properties.put("group.id", group);
        properties.put("key.deserializer", StringDeserializer.class.getName());
        properties.put("value.deserializer", StringDeserializer.class.getName());
        properties.put("share.acknowledgement.mode", "explicit");
        return properties;
    }

    private static Properties producerProperties() {
        Properties properties = new Properties();
        properties.put("bootstrap.servers", KAFKA.getBootstrapServers());
        properties.put("key.serializer", StringSerializer.class.getName());
        properties.put("value.serializer", StringSerializer.class.getName());
        return properties;
    }

    private static AlterConfigOp set(String name, String value) {
        return new AlterConfigOp(new ConfigEntry(name, value), AlterConfigOp.OpType.SET);
    }
}
