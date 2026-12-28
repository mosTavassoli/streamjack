package io.github.mostavassoli.streamjack.consumer;

import static org.junit.jupiter.api.Assertions.*;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class OutageRelayTest {
    private static final InetAddress LOOPBACK = InetAddress.getLoopbackAddress();
    private static final MonotonicClock CLOCK = MonotonicClock.SYSTEM;

    /** Answers every byte with the same byte, and keeps what it got on each connection. */
    private final List<ByteArrayOutputStream> received = new CopyOnWriteArrayList<>();
    private ServerSocket database;
    private OutageRelay relay;
    private int port;

    @BeforeEach
    void start() throws Exception {
        database = new ServerSocket(0, 50, LOOPBACK);
        Thread.ofVirtual().start(() -> {
            while (true) {
                try {
                    var connection = database.accept();
                    var bytes = new ByteArrayOutputStream();
                    received.add(bytes);
                    Thread.ofVirtual().start(() -> echo(connection, bytes));
                } catch (IOException closed) {
                    return;
                }
            }
        });
        port = freePort();
        relay = OutageRelay.open(settings(port, database.getLocalPort()), CLOCK);
    }

    @AfterEach
    void stop() throws Exception {
        relay.close();
        database.close();
    }

    @Test
    void passesEverythingBeforeTheText() throws Exception {
        try (var app = connect()) {
            assertEquals("hello", exchange(app, "hello"));
            assertNull(relay.awaitStart(CLOCK.now(), () -> true));
            assertFalse(relay.started());
            assertEquals(0, relay.droppedBytes());
        }
    }

    @Test
    void nothingArrivesFromTheTextOn() throws Exception {
        try (var app = connect(); var other = connect()) {
            exchange(app, "one ");
            exchange(other, "two ");
            send(app, "with order-25 inside");
            assertNotNull(awaitStart());
            // Another connection, a new one, and more on the same one.
            send(other, "lost");
            try (var late = connect()) {
                send(late, "lost");
                send(app, "lost");
                eventually(() -> relay.droppedBytes() == "with order-25 inside".length() + 3 * 4);
            }
            // The relay opens connections in parallel, so their order is not fixed.
            assertEquals(List.of("one ", "two "), arrived().stream().sorted().toList());
        }
    }

    @Test
    void findsATextThatIsSplit() throws Exception {
        try (var app = connect()) {
            assertEquals("an ord", exchange(app, "an ord"));
            assertEquals("er-2", exchange(app, "er-2"));
            assertFalse(relay.started());
            send(app, "5 and more");
            assertNotNull(awaitStart());
            assertEquals(List.of("an order-2"), arrived());
        }
    }

    @Test
    void aTextOnTwoConnectionsIsNotTheText() throws Exception {
        try (var app = connect(); var other = connect()) {
            exchange(app, "order-");
            exchange(other, "25");
            assertFalse(relay.started());
        }
    }

    @Test
    void theRestartedAppReachesTheDatabaseAndNothingArrivesLate() throws Exception {
        var dead = connect();
        exchange(dead, "before ");
        send(dead, "order-25");
        assertNotNull(awaitStart());
        send(dead, "more");
        // Dies with data on the way, and with connections that were never answered.
        for (int i = 0; i < 20; i++) {
            var pending = connect();
            send(pending, "pending");
            pending.close();
        }
        dead.close();
        relay.end();
        try (var restarted = connect()) {
            // The same text again does not start another outage.
            assertEquals("order-25", exchange(restarted, "order-25"));
        }
        assertEquals(List.of("before ", "order-25"), arrived());
        assertEquals(List.of(), relay.problems());
    }

    @Test
    void theDatabaseDoesNotNoticeThatTheAppIsGoneUntilTheEnd() throws Exception {
        // The check before the trial.
        eventually(() -> closedConnections == 1);
        var app = connect();
        send(app, "order-25");
        assertNotNull(awaitStart());
        app.close();
        Thread.sleep(200);
        assertEquals(1, closedConnections);
        relay.end();
        eventually(() -> closedConnections == 2);
    }

    @Test
    void noOutageStartsAfterTheEnd() throws Exception {
        relay.end();
        try (var app = connect()) {
            assertEquals("order-25", exchange(app, "order-25"));
        }
        assertFalse(relay.started());
    }

    @Test
    void endsAlsoWhenTheDatabaseDoesNotRead() throws Exception {
        try (var silent = new ServerSocket(0, 50, LOOPBACK)) {
            int listen = freePort();
            try (var stuck = OutageRelay.open(settings(listen, silent.getLocalPort()), CLOCK);
                 var app = new Socket(LOOPBACK, listen)) {
                Thread.ofVirtual().start(() -> {
                    try {
                        app.getOutputStream().write(new byte[64 * 1024 * 1024]);
                    } catch (IOException expected) {
                        // The relay closes the connection.
                    }
                });
                Thread.sleep(300);
                assertTimeoutPreemptively(Duration.ofSeconds(10), stuck::end);
            }
        }
    }

    @Test
    void stopsWaitingWhenTheAppIsGone() throws Exception {
        assertNull(relay.awaitStart(CLOCK.now() + Duration.ofHours(1).toNanos(), () -> false));
    }

    @Test
    void reportsADatabaseThatIsReallyGone() throws Exception {
        database.close();
        try (var app = connect()) {
            assertEquals(-1, app.getInputStream().read());
        } catch (IOException reset) {
            // Also a closed connection.
        }
        eventually(() -> relay.problems().equals(List.of("The outage relay could not reach the database")));
    }

    @Test
    void rejectsAddressesThatCannotBeUsed() throws Exception {
        var busy = assertThrows(TrialPreflight.Rejected.class,
                () -> OutageRelay.open(settings(port, database.getLocalPort()), CLOCK));
        assertTrue(busy.getMessage().contains("is not free"), busy.getMessage());
        int nobody = freePort();
        var refused = assertThrows(TrialPreflight.Rejected.class, () -> OutageRelay.open(settings(freePort(), nobody), CLOCK));
        assertTrue(refused.getMessage().contains("Nothing answers at spec.outage.target"), refused.getMessage());
        assertNull(OutageRelay.open(null, CLOCK));
    }

    private volatile int closedConnections;

    private void echo(Socket connection, ByteArrayOutputStream bytes) {
        try (connection) {
            var buffer = new byte[8192];
            for (int length = connection.getInputStream().read(buffer); length >= 0;
                 length = connection.getInputStream().read(buffer)) {
                bytes.write(buffer, 0, length);
                connection.getOutputStream().write(buffer, 0, length);
            }
        } catch (IOException ended) {
            // The relay is gone.
        }
        synchronized (this) {
            closedConnections++;
        }
    }

    private Socket connect() throws IOException {
        return new Socket(LOOPBACK, port);
    }

    private static void send(Socket app, String text) throws IOException {
        app.getOutputStream().write(text.getBytes(StandardCharsets.UTF_8));
    }

    private static String exchange(Socket app, String text) throws IOException {
        send(app, text);
        return new String(app.getInputStream().readNBytes(text.length()), StandardCharsets.UTF_8);
    }

    private Long awaitStart() throws InterruptedException {
        return relay.awaitStart(CLOCK.now() + Duration.ofSeconds(10).toNanos(), () -> true);
    }

    /** The probe of the relay and its first check also connect, but send nothing. */
    private List<String> arrived() {
        return received.stream().map(bytes -> bytes.toString(StandardCharsets.UTF_8)).filter(text -> !text.isEmpty()).toList();
    }

    private static void eventually(BooleanSupplier condition) throws InterruptedException {
        for (int i = 0; i < 400 && !condition.getAsBoolean(); i++) {
            Thread.sleep(25);
        }
        assertTrue(condition.getAsBoolean());
    }

    private static int freePort() throws IOException {
        try (var socket = new ServerSocket(0, 1, LOOPBACK)) {
            return socket.getLocalPort();
        }
    }

    private static ConsumerConfig.Outage settings(int listen, int target) {
        return new ConsumerConfig.Outage(listen, target, "order-25", 1000);
    }
}
