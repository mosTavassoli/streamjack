package io.github.mostavassoli.streamjack.consumer;

import static org.junit.jupiter.api.Assertions.*;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class DisposableKafkaTest {
    private final List<String> calls = new ArrayList<>();
    private final ByteArrayOutputStream output = new ByteArrayOutputStream();
    private final PrintStream stream = new PrintStream(output, true, StandardCharsets.UTF_8);

    @ParameterizedTest
    @ValueSource(strings = {"kafka.example.com:9092", "10.0.0.5:9092", "0.0.0.0:9092", "localhost:9092", "[::1]:9092",
            "127.0.0.1", "127.0.0.1:0", "127.0.0.1:65536", "127.0.0.1:9092,127.0.0.1:9093", "127.0.0.1:9092,prod:9092"})
    void acceptsOnlyOneIpv4LoopbackAddress(String bootstrap, @TempDir Path temp) throws Exception {
        assertEquals(2, run("run", config(temp, bootstrap), "--disposable-kafka"));
        assertEquals(List.of(), calls);
        assertTrue(output.toString(StandardCharsets.UTF_8).contains("needs spec.bootstrap to be 127.0.0.1:<port>"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"27.5.1", "20.10.24", "5.4.0", "28.0.0", "28.2.2", "28.3.2", "", "unknown"})
    void refusesDockerVersionsThatMayExposeTheBroker(String version) {
        var rejected = assertThrows(TrialPreflight.Rejected.class, () -> DisposableKafka.requireSupported(version));
        assertTrue(rejected.getMessage().contains("Docker Engine 28.3.3 or later"), rejected.getMessage());
    }

    @ParameterizedTest
    @ValueSource(strings = {"28.3.3", "28.4.0", "28.10.0", "29.0.0", "29.5.2", "29.1.0-rc.1", "WARNING: something\n29.0.1"})
    void acceptsDockerVersionsWithTheFix(String version) {
        assertDoesNotThrow(() -> DisposableKafka.requireSupported(version));
    }

    @Test
    void refusesAPortThatIsAlreadyInUse() throws Exception {
        try (var other = new ServerSocket(0, 1, InetAddress.getByName("127.0.0.1"))) {
            var address = new DisposableKafka.Address(other.getLocalPort());
            var rejected = assertThrows(TrialPreflight.Rejected.class, () -> DisposableKafka.requireFreePort(address));
            assertTrue(rejected.getMessage().contains("already in use"), rejected.getMessage());
        }
    }

    @Test
    void publishesAndAdvertisesIpv4LoopbackAndKeepsTheControllerInsideTheContainer() {
        var arguments = DisposableKafka.createArguments("name", "cluster",
                new DisposableKafka.Address(9093));
        assertTrue(arguments.contains("127.0.0.1:9093:9093"), arguments::toString);
        assertTrue(arguments.contains("CLUSTER_ID=cluster"), arguments::toString);
        assertTrue(arguments.contains("KAFKA_LISTENERS=PLAINTEXT://:9093,CONTROLLER://localhost:9094"),
                arguments::toString);
        assertTrue(arguments.contains("KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://127.0.0.1:9093"), arguments::toString);
        assertEquals(DisposableKafka.IMAGE, arguments.getLast());
    }

    @Test
    void startsKafkaBeforeTheTrialAndRemovesItWhenTheTrialFails(@TempDir Path temp) throws Exception {
        assertEquals(3, run("run", config(temp, "127.0.0.1:9092"), temp.resolve("artifacts").toString(),
                "--disposable-kafka"));
        assertEquals(List.of("start", "trial", "close"), calls);
    }

    @Test
    void doesNotStartKafkaWithoutTheFlag(@TempDir Path temp) throws Exception {
        assertEquals(3, run("run", config(temp, "kafka.example.com:9092"), temp.resolve("artifacts").toString()));
        assertEquals(List.of("trial"), calls);
    }

    @Test
    void rejectsAnUnknownFlagInsteadOfUsingItAsTheOutputFolder(@TempDir Path temp) throws Exception {
        assertEquals(2, run("run", config(temp, "localhost:9092"), "--disposable-kafak"));
        assertEquals(List.of(), calls);
    }

    private int run(String... arguments) {
        return ConsumerTestCli.execute(arguments, stream, stream, (settings, log) -> {
            calls.add("trial");
            throw new IllegalStateException("trial failed");
        }, (settings, out, err) -> {
            calls.add("start");
            return new ConsumerTestCli.Kafka() {
                @Override
                public String description() {
                    return "fake";
                }

                @Override
                public void close() {
                    calls.add("close");
                }
            };
        });
    }

    private static String config(Path temp, String bootstrap) throws Exception {
        return Files.writeString(temp.resolve("config.yaml"), """
                apiVersion: streamjack.dev/v1alpha1
                kind: ConsumerTest
                spec:
                  bootstrap: "%s"
                  topics: {input: in, output: out, dlq: dlq}
                  group: {type: classic, id: group}
                  commands: {start: ["app"]}
                  records: [{key: a, value: a}]
                """.formatted(bootstrap)).toString();
    }
}
