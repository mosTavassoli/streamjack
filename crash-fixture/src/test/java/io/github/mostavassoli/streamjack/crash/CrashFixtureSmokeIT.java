package io.github.mostavassoli.streamjack.crash;

import static org.assertj.core.api.Assertions.assertThat;

import com.github.dockerjava.api.model.ExposedPort;
import com.github.dockerjava.api.model.Ports;
import io.github.mostavassoli.streamjack.core.protocol.AgentProtocol;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.DriverManager;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.jar.JarFile;
import java.util.stream.Stream;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;

/**
 * Slice 3, step 1: proves the packaging. The fixture boots as a separate JVM with the agent's beans and configuration,
 * replaces the no-op checkpoint, and reports a durable follow-up; the production artifact does not contain it.
 */
@Testcontainers(disabledWithoutDocker = true)
class CrashFixtureSmokeIT {

    private static final Duration WAIT = Duration.ofSeconds(90);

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
        try (var schema = CrashFixtureSmokeIT.class.getResourceAsStream("/db/follow-up-schema.sql");
             var connection = DriverManager.getConnection(
                     POSTGRES.getJdbcUrl(), POSTGRES.getUsername(), POSTGRES.getPassword());
             var statement = connection.createStatement()) {
            statement.execute(new String(schema.readAllBytes(), StandardCharsets.UTF_8));
        }
    }

    @Test
    void theFixtureRunsTheAgentAndReportsTheDurableFollowUp() throws Exception {
        Map<String, String> environment = Map.of(
                "KAFKA_BOOTSTRAP_SERVERS", KAFKA.getBootstrapServers(),
                "STREAMJACK_FOLLOW_UP_STORE", "POSTGRES",
                "STREAMJACK_FOLLOW_UP_DB_URL", POSTGRES.getJdbcUrl(),
                "STREAMJACK_FOLLOW_UP_DB_USER", POSTGRES.getUsername(),
                "STREAMJACK_FOLLOW_UP_DB_PASSWORD", POSTGRES.getPassword(),
                "MP_MESSAGING_INCOMING_TICKETS_FAILURE_STRATEGY", "fail",
                "QUARKUS_HTTP_PORT", "0",
                "STREAMJACK_AGENT_SECURITY_MODE", "HARDENED");
        try (ChildAgent child = ChildAgent.start("smoke", environment, null)) {
            long offset = send("T-900000000001", "smoke-e1", "msg-1");

            assertThat(child.awaitReport("DELIVERED", offset, WAIT).pid()).isEqualTo(child.pid());
            child.awaitReport("AFTER_CREATED", offset, WAIT);
            assertThat(rows("T-900000000001")).isEqualTo(1);
        }
    }

    @Test
    void theProductionArtifactDoesNotContainTheFixtureCheckpoint() throws Exception {
        String fixtureClass = BarrierCheckpoint.class.getName().replace('.', '/') + ".class";
        Path productionApp = Path.of(System.getProperty("crash.production.app"));
        List<Path> jars;
        try (Stream<Path> files = Files.walk(productionApp)) {
            jars = files.filter(path -> path.toString().endsWith(".jar")).toList();
        }
        assertThat(jars).isNotEmpty();
        for (Path jar : jars) {
            try (JarFile file = new JarFile(jar.toFile())) {
                assertThat(file.getEntry(fixtureClass)).as(jar.toString()).isNull();
            }
        }
    }

    private static long send(String ticketId, String eventId, String messageId) throws Exception {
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
            return producer.send(new ProducerRecord<>("support.tickets", 0, ticketId, value, headers))
                    .get(20, TimeUnit.SECONDS).offset();
        }
    }

    private static int rows(String ticketId) throws Exception {
        try (var connection = DriverManager.getConnection(
                     POSTGRES.getJdbcUrl(), POSTGRES.getUsername(), POSTGRES.getPassword());
             var statement = connection.prepareStatement("SELECT count(*) FROM support_follow_up WHERE ticket_id = ?")) {
            statement.setString(1, ticketId);
            try (var result = statement.executeQuery()) {
                result.next();
                return result.getInt(1);
            }
        }
    }
}
