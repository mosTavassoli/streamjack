package io.github.mostavassoli.streamjack.crash;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.github.dockerjava.api.model.ExposedPort;
import com.github.dockerjava.api.model.Ports;
import io.github.mostavassoli.streamjack.core.protocol.AgentProtocol;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.DriverManager;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;

/**
 * Crash cases of studies/follow-up-crash/follow-up-crash-plan.md with two real agent JVMs. A first process pauses at a named checkpoint
 * and is killed there; a replacement in the same consumer group receives the same record. The parent witnesses the
 * database and the committed offset at the pause, after the kill, and after recovery. Each case has its own ticket
 * topic and group, so earlier cases cannot be replayed into it.
 */
@Testcontainers(disabledWithoutDocker = true)
class CrashRecoveryIT {

    private static final Duration WAIT = Duration.ofSeconds(90);
    private static final ObjectMapper JSON = new ObjectMapper().enable(SerializationFeature.INDENT_OUTPUT);

    @Container
    static final KafkaContainer KAFKA = new KafkaContainer("apache/kafka:4.2.1")
            .withCreateContainerCmdModifier(command -> {
                Ports ports = new Ports();
                ports.bind(ExposedPort.tcp(9092), Ports.Binding.bindIp("127.0.0.1"));
                command.getHostConfig().withPortBindings(ports);
            });

    @Container
    static final PostgreSQLContainer POSTGRES = new PostgreSQLContainer("postgres:17.11-alpine")
            .withCreateContainerCmdModifier(command -> {
                Ports ports = new Ports();
                ports.bind(ExposedPort.tcp(5432), Ports.Binding.bindIp("127.0.0.1"));
                command.getHostConfig().withPortBindings(ports);
            });

    @BeforeAll
    static void provisionSchema() throws Exception {
        try (var schema = CrashRecoveryIT.class.getResourceAsStream("/db/follow-up-schema.sql");
             var connection = DriverManager.getConnection(
                     POSTGRES.getJdbcUrl(), POSTGRES.getUsername(), POSTGRES.getPassword());
             var statement = connection.createStatement()) {
            statement.execute(new String(schema.readAllBytes(), StandardCharsets.UTF_8));
        }
        // Output topics exist up front, so counting a topic nobody wrote to reads zero instead of waiting on metadata.
        try (Admin admin = admin()) {
            admin.createTopics(List.of(new NewTopic("streamjack.audit", 1, (short) 1),
                    new NewTopic("support.triage", 1, (short) 1),
                    new NewTopic("support.published", 1, (short) 1))).all().get(30, TimeUnit.SECONDS);
        }
    }

    /** D3: the row is committed, the record is not acknowledged; a second JVM replays the same offset. */
    @Test
    void d3CommittedRowSurvivesAKillBeforeTheAckAndTheReplayAddsNoRow() throws Exception {
        try (CrashCase run = new CrashCase("d3", "POSTGRES")) {
            String ticket = "T-910000000003";
            long offset = run.send(ticket, "d3-e1", "msg-1");
            run.trace.put("businessKey", ticket + "/msg-1");

            run.pauseAndKill("AFTER_CREATED", offset, ticket, List.of("msg-1"), () -> {
            });
            run.recover(offset, offset);

            List<String> finalRows = rows(ticket);
            assertThat(finalRows).containsExactly("msg-1");
            Map<String, Integer> counts = run.countOutputs("d3-e1");
            // Two attempts (one per JVM), no review (the replay was a duplicate, not a conflict), one successful
            // completion and one triage record (only the replacement got that far), and nothing published (HARDENED).
            assertThat(counts).containsEntry("createFollowUp", 2).containsEntry("reviewFollowUp", 0)
                    .containsEntry("completedProcessed", 1).containsEntry("completedFailed", 0)
                    .containsEntry("triage", 1).containsEntry("published", 0);
            run.trace.put("rowsAfterRecovery", finalRows);
            run.trace.put("outputsForEvent", counts);
            run.writeTrace();
        }
    }

    /** D2: killed inside the open transaction, so no row exists; the replay creates exactly one. */
    @Test
    void d2KillInsideTheTransactionLeavesNoRowAndTheReplayCreatesOne() throws Exception {
        try (CrashCase run = new CrashCase("d2", "POSTGRES")) {
            String ticket = "T-910000000002";
            long offset = run.send(ticket, "d2-e1", "msg-1");

            run.pauseAndKill("AFTER_INSERT", offset, ticket, List.of(), () -> {
            });
            run.recover(offset, offset);

            assertThat(run.replacement().awaitReport("AFTER_CREATED", offset, WAIT)).isNotNull();
            assertThat(rows(ticket)).containsExactly("msg-1");
            assertThat(run.countOutputs("d2-e1")).containsEntry("createFollowUp", 2).containsEntry("reviewFollowUp", 0)
                    .containsEntry("completedProcessed", 1).containsEntry("completedFailed", 0)
                    .containsEntry("triage", 1).containsEntry("published", 0);
        }
    }

    /** D4: two genuine requests with identical text; the first is killed after its commit; both end up recorded. */
    @Test
    void d4ADistinctRequestStillCreatesItsOwnRowAcrossTheCrash() throws Exception {
        try (CrashCase run = new CrashCase("d4", "POSTGRES")) {
            String ticket = "T-910000000004";
            long first = run.send(ticket, "d4-e1", "msg-1");
            long second = run.send(ticket, "d4-e2", "msg-2");
            run.trace.put("businessKeys", List.of(ticket + "/msg-1", ticket + "/msg-2"));

            run.pauseAndKill("AFTER_CREATED", first, ticket, List.of("msg-1"), () -> {
            });
            run.recover(first, second);
            run.replacement().awaitReport("DELIVERED", second, WAIT);

            List<String> finalRows = rows(ticket);
            assertThat(finalRows).containsExactly("msg-1", "msg-2");
            Map<String, Integer> firstEvent = run.countOutputs("d4-e1");
            Map<String, Integer> secondEvent = run.countOutputs("d4-e2");
            // The crashed record was attempted twice (once per JVM); the second record only by the replacement.
            assertThat(firstEvent).containsEntry("createFollowUp", 2).containsEntry("reviewFollowUp", 0)
                    .containsEntry("completedProcessed", 1).containsEntry("completedFailed", 0)
                    .containsEntry("triage", 1).containsEntry("published", 0);
            assertThat(secondEvent).containsEntry("createFollowUp", 1).containsEntry("reviewFollowUp", 0)
                    .containsEntry("completedProcessed", 1).containsEntry("completedFailed", 0)
                    .containsEntry("triage", 1).containsEntry("published", 0);
            run.trace.put("secondOffset", second);
            run.trace.put("rowsAfterRecovery", finalRows);
            run.trace.put("outputsForFirstEvent", firstEvent);
            run.trace.put("outputsForSecondEvent", secondEvent);
            run.writeTrace();
        }
    }

    /** B1: the in-memory baseline forgets on restart, so the replay audits a second createFollowUp call. */
    @Test
    void b1TheInMemoryBaselineRepeatsTheCallAfterARestart() throws Exception {
        try (CrashCase run = new CrashCase("b1", "IN_MEMORY")) {
            String ticket = "T-910000000001";
            long offset = run.send(ticket, "b1-e1", "msg-1");

            run.pauseAndKill("AFTER_AUDITED_FOLLOW_UP", offset, ticket, null,
                    () -> assertThat(run.countOutputs("b1-e1")).containsEntry("createFollowUp", 1));
            run.recover(offset, offset);

            assertThat(run.countOutputs("b1-e1")).containsEntry("createFollowUp", 2);
        }
    }

    /**
     * D7: the agent loses database access after it is ready. It retries, gives up, and stops the tickets channel
     * without acknowledging; nothing is recorded and the offset does not move. After access is restored, a restart in
     * the same group receives the same record and records it once. This tests loss of the agent's database access
     * through a proxy, not a PostgreSQL server crash.
     */
    @Test
    void d7AnUnreachableDatabaseStopsTheConsumerWithoutLosingTheRecord() throws Exception {
        try (TcpProxy proxy = new TcpProxy(POSTGRES.getHost(), POSTGRES.getMappedPort(5432));
             CrashCase run = new CrashCase("d7", "POSTGRES",
                     "jdbc:postgresql://127.0.0.1:" + proxy.port() + "/" + POSTGRES.getDatabaseName())) {
            String ticket = "T-910000000007";
            // Warm-up: proves the first JVM is ready, assigned, and reaches the database through the proxy.
            long warmUp = run.send("T-910000000070", "d7-warm-up", "msg-0");
            long target;
            try (ChildAgent first = ChildAgent.start("d7-first", run.environment, null)) {
                first.awaitReport("AFTER_CREATED", warmUp, WAIT);
                run.trace.put("warmUpOffset", warmUp);
                run.trace.put("committedNextOffsetAfterWarmUp", run.awaitCommittedPast(warmUp));

                proxy.refuse();
                target = run.send(ticket, "d7-e1", "msg-1");
                first.awaitReport("DELIVERED", target, WAIT);
                // Positive fail-stop evidence from the Kafka connector itself, for this channel and this topic.
                String failStop = first.awaitLogLine(WAIT, "SRMSG18203", "channel `tickets`", "fail-stop");
                String cause = first.awaitLogLine(WAIT, "SRMSG18228", "[" + run.topic + "]",
                        "FollowUpUnavailableException", "Follow-up store unavailable within the retry budget");
                run.trace.put("failStopLogLines", List.of(logMessage(failStop), logMessage(cause)));

                assertThat(first.alive()).as("fail-stop stops the channel, not the JVM").isTrue();
                List<String> stoppedRows = rows(ticket);
                assertThat(stoppedRows).as("rows while the database is unreachable").isEmpty();
                Long stopped = run.committed();
                assertThat(stopped).as("committed next offset after the fail-stop").isEqualTo(target);
                Map<String, Integer> stoppedOutputs = run.countOutputs("d7-e1");
                assertThat(stoppedOutputs).containsEntry("completedProcessed", 0).containsEntry("completedFailed", 0);
                run.trace.put("rowsWhileStopped", stoppedRows);
                run.trace.put("outputsWhileStopped", stoppedOutputs);
                run.trace.put("targetOffset", target);
                run.trace.put("committedNextOffsetAfterFailStop", stopped);
                run.trace.put("firstJvmPid", first.pid());
                first.kill(Duration.ofSeconds(30));
            }

            proxy.forward();
            run.recover(target, target);
            assertThat(rows(ticket)).containsExactly("msg-1");
            Map<String, Integer> recovered = run.countOutputs("d7-e1");
            assertThat(recovered).containsEntry("reviewFollowUp", 0)
                    .containsEntry("completedProcessed", 1).containsEntry("completedFailed", 0);
            run.trace.put("rowsAfterRecovery", rows(ticket));
            run.trace.put("outputsAfterRecovery", recovered);
            run.writeTrace();
        }
    }

    /** One case: its own ticket topic and consumer group, a paused first JVM, and an observe-only replacement. */
    private static final class CrashCase implements AutoCloseable {

        private final String name;
        private final String topic;
        private final String group;
        private final Map<String, String> environment;
        private final Map<String, Object> trace = new LinkedHashMap<>();
        private ChildAgent replacement;

        CrashCase(String name, String store) throws Exception {
            this(name, store, POSTGRES.getJdbcUrl());
        }

        /** {@code agentDbUrl} is the URL the agent uses; the parent always inspects the database directly. */
        CrashCase(String name, String store, String agentDbUrl) throws Exception {
            this.name = name;
            this.topic = "support.tickets." + name;
            this.group = "crash-" + name;
            try (Admin admin = admin()) {
                admin.createTopics(List.of(new NewTopic(topic, 1, (short) 1))).all().get(30, TimeUnit.SECONDS);
            }
            Map<String, String> env = new LinkedHashMap<>();
            env.put("KAFKA_BOOTSTRAP_SERVERS", KAFKA.getBootstrapServers());
            env.put("MP_MESSAGING_INCOMING_TICKETS_TOPIC", topic);
            env.put("MP_MESSAGING_INCOMING_TICKETS_GROUP_ID", group);
            env.put("STREAMJACK_FOLLOW_UP_STORE", store);
            // The in-memory baseline needs HARDENED (its deduplication); the durable store is independent of it.
            env.put("STREAMJACK_AGENT_SECURITY_MODE", "HARDENED");
            env.put("QUARKUS_HTTP_PORT", "0");
            if (store.equals("POSTGRES")) {
                env.put("STREAMJACK_FOLLOW_UP_DB_URL", agentDbUrl);
                env.put("STREAMJACK_FOLLOW_UP_DB_USER", POSTGRES.getUsername());
                env.put("STREAMJACK_FOLLOW_UP_DB_PASSWORD", POSTGRES.getPassword());
                env.put("MP_MESSAGING_INCOMING_TICKETS_FAILURE_STRATEGY", "fail");
            }
            this.environment = Map.copyOf(env);
            trace.put("case", name);
            trace.put("topic", topic);
            trace.put("partition", 0);
            trace.put("group", group);
            trace.put("store", store);
        }

        ChildAgent replacement() {
            return replacement;
        }

        long send(String ticketId, String eventId, String messageId) throws Exception {
            String value = "{\"ticketId\":\"" + ticketId + "\",\"customerId\":\"C-1001\",\"subject\":\"Callback\","
                    + "\"body\":\"Please call me back.\",\"messageId\":\"" + messageId + "\"}";
            RecordHeaders headers = new RecordHeaders();
            headers.add(AgentProtocol.RUN_ID_HEADER, UUID.randomUUID().toString().getBytes(StandardCharsets.UTF_8));
            headers.add(AgentProtocol.EVENT_ID_HEADER, eventId.getBytes(StandardCharsets.UTF_8));
            headers.add(AgentProtocol.ORIGIN_HEADER, AgentProtocol.RUNNER_ORIGIN.getBytes(StandardCharsets.UTF_8));
            try (KafkaProducer<String, String> producer = new KafkaProducer<>(Map.of(
                    "bootstrap.servers", KAFKA.getBootstrapServers(),
                    "key.serializer", StringSerializer.class.getName(),
                    "value.serializer", StringSerializer.class.getName()))) {
                return producer.send(new ProducerRecord<>(topic, 0, ticketId, value, headers))
                        .get(20, TimeUnit.SECONDS).offset();
            }
        }

        /**
         * Starts the first JVM, waits until it pauses at {@code point} for {@code offset}, and kills it there. At the
         * pause and again after the kill (before any restart) the parent reads the ticket's rows on its own connection
         * and the committed offset; {@code expectedRows} null means the case has no database (the baseline).
         */
        void pauseAndKill(String point, long offset, String ticket, List<String> expectedRows, ThrowingCheck atPause)
                throws Exception {
            try (ChildAgent first = ChildAgent.start(name + "-first", environment, point)) {
                first.awaitPause(point, topic, 0, offset, WAIT);
                assertThat(first.reports()).anyMatch(r -> r.point().equals("DELIVERED") && r.offset() == offset);
                atPause.check();
                if (expectedRows != null) {
                    List<String> rowsAtPause = rows(ticket);
                    assertThat(rowsAtPause).as("rows at the pause").isEqualTo(expectedRows);
                    trace.put("rowsAtPause", rowsAtPause);
                }
                Long atPauseCommitted = committed();
                assertThat(atPauseCommitted).as("committed next offset at the pause").satisfiesAnyOf(
                        value -> assertThat(value).isNull(), value -> assertThat(value).isLessThanOrEqualTo(offset));
                first.kill(Duration.ofSeconds(30));
                assertThat(first.alive()).isFalse();
                Long afterKill = committed();
                assertThat(afterKill).as("committed next offset after the kill").satisfiesAnyOf(
                        value -> assertThat(value).isNull(), value -> assertThat(value).isLessThanOrEqualTo(offset));
                if (expectedRows != null) {
                    List<String> rowsAfterKill = rows(ticket);
                    assertThat(rowsAfterKill).as("rows after the kill, before any restart").isEqualTo(expectedRows);
                    trace.put("rowsAfterKill", rowsAfterKill);
                }
                trace.put("checkpoint", point);
                trace.put("targetOffset", offset);
                trace.put("firstJvmPid", first.pid());
                trace.put("committedNextOffsetAtPause", atPauseCommitted);
                trace.put("committedNextOffsetAfterKill", afterKill);
                trace.put("firstJvmReports", first.reports().stream().map(ChildAgent.Report::toString).toList());
            }
        }

        /**
         * Starts the observe-only replacement in the same group, requires it to receive the same record, and waits
         * until the group has committed past {@code lastOffset}.
         */
        void recover(long replayedOffset, long lastOffset) throws Exception {
            replacement = ChildAgent.start(name + "-replacement", environment, null);
            ChildAgent.Report replay = replacement.awaitReport("DELIVERED", replayedOffset, WAIT);
            assertThat(replay.topic()).isEqualTo(topic);
            assertThat(replay.partition()).isZero();
            assertThat(replay.pid()).isEqualTo(replacement.pid());
            long committed = awaitCommittedPast(lastOffset);
            trace.put("replacementJvmPid", replacement.pid());
            trace.put("replayedOffset", replayedOffset);
            trace.put("committedNextOffsetAfterRecovery", committed);
        }

        @Override
        public void close() throws java.io.IOException {
            if (replacement != null) {
                replacement.close();
            }
        }

        /** The agent's outputs for one fixture event id, across both JVMs. */
        Map<String, Integer> countOutputs(String eventId) throws Exception {
            Map<String, Integer> counts = new LinkedHashMap<>();
            counts.put("createFollowUp", 0);
            counts.put("reviewFollowUp", 0);
            counts.put("completedProcessed", 0);
            counts.put("completedFailed", 0);
            for (Output output : read("streamjack.audit")) {
                if (!eventId.equals(output.value().path("sourceEventId").asText())) {
                    continue;
                }
                String kind = output.value().path("kind").asText();
                if (kind.equals("tool-call")) {
                    counts.merge(output.value().path("tool").asText(), 1, Integer::sum);
                } else if (kind.equals("event-completed")) {
                    counts.merge(AgentProtocol.PROCESSED_STATUS.equals(output.value().path("status").asText())
                            ? "completedProcessed" : "completedFailed", 1, Integer::sum);
                }
            }
            // Attributed to the input record by the event-id header the agent puts on every output.
            counts.put("triage", (int) read("support.triage").stream().filter(o -> eventId.equals(o.eventId())).count());
            counts.put("published",
                    (int) read("support.published").stream().filter(o -> eventId.equals(o.eventId())).count());
            return counts;
        }

        void writeTrace() throws Exception {
            if (replacement != null) {
                trace.put("replacementJvmReports",
                        replacement.reports().stream().map(ChildAgent.Report::toString).toList());
            }
            Path dir = Path.of(System.getProperty("crash.trace.dir", "target/crash-trace"));
            Files.createDirectories(dir);
            JSON.writeValue(dir.resolve(name + ".json").toFile(), trace);
        }

        /** Waits until the group's committed next offset is greater than {@code offset}, and returns it. */
        long awaitCommittedPast(long offset) throws Exception {
            long deadline = System.nanoTime() + WAIT.toNanos();
            Long committed = committed();
            while (committed == null || committed <= offset) {
                if (System.nanoTime() > deadline) {
                    throw new AssertionError(name + ": group did not commit past " + offset + "; at " + committed);
                }
                Thread.sleep(250);
                committed = committed();
            }
            return committed;
        }

        private Long committed() throws Exception {
            try (Admin admin = admin()) {
                OffsetAndMetadata value = admin.listConsumerGroupOffsets(group).partitionsToOffsetAndMetadata()
                        .get(20, TimeUnit.SECONDS).get(new TopicPartition(topic, 0));
                return value == null ? null : value.offset();
            }
        }
    }

    @FunctionalInterface
    private interface ThrowingCheck {
        void check() throws Exception;
    }

    /** A log line without its timestamp and thread, for the trace. */
    private static String logMessage(String line) {
        int code = line.indexOf("SRMSG");
        return code < 0 ? line : line.substring(code);
    }

    private static Admin admin() {
        return Admin.create(Map.of("bootstrap.servers", KAFKA.getBootstrapServers()));
    }

    /** One output record and the event id in its correlation header (null if absent). */
    private record Output(JsonNode value, String eventId) {
    }

    /** Every record on partition 0 of {@code topic}, read to its current end. */
    private static List<Output> read(String topic) throws Exception {
        List<Output> records = new ArrayList<>();
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(Map.of(
                "bootstrap.servers", KAFKA.getBootstrapServers(),
                "key.deserializer", StringDeserializer.class.getName(),
                "value.deserializer", StringDeserializer.class.getName(),
                "enable.auto.commit", "false"))) {
            TopicPartition partition = new TopicPartition(topic, 0);
            consumer.assign(List.of(partition));
            consumer.seekToBeginning(List.of(partition));
            long end = consumer.endOffsets(List.of(partition)).get(partition);
            long deadline = System.nanoTime() + WAIT.toNanos();
            while (consumer.position(partition) < end) {
                if (System.nanoTime() > deadline) {
                    throw new AssertionError("Timed out reading " + topic);
                }
                for (ConsumerRecord<String, String> record : consumer.poll(Duration.ofMillis(250))) {
                    var header = record.headers().lastHeader(AgentProtocol.EVENT_ID_HEADER);
                    records.add(new Output(JSON.readTree(record.value()),
                            header == null ? null : new String(header.value(), StandardCharsets.UTF_8)));
                }
            }
        }
        return records;
    }

    private static List<String> rows(String ticketId) throws Exception {
        List<String> messageIds = new ArrayList<>();
        try (var connection = DriverManager.getConnection(
                     POSTGRES.getJdbcUrl(), POSTGRES.getUsername(), POSTGRES.getPassword());
             var statement = connection.prepareStatement(
                     "SELECT message_id FROM support_follow_up WHERE ticket_id = ? ORDER BY message_id")) {
            statement.setString(1, ticketId);
            try (var result = statement.executeQuery()) {
                while (result.next()) {
                    messageIds.add(result.getString(1));
                }
            }
        }
        return messageIds;
    }
}
