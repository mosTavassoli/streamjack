package io.github.mostavassoli.streamjack.consumer;

import static org.junit.jupiter.api.Assertions.*;

import io.github.mostavassoli.streamjack.testkit.Histories;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(value = 60, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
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
        // The check before the trial, the dead app and the restarted one. After that nothing can arrive anymore.
        eventually(() -> closedConnections == 3);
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
                fill(app);
                stuck.end();
                // Otherwise it had closed for good.
                assertEquals(List.of(), stuck.problems());
            }
        }
    }

    @Test
    void aBlockedWriteDoesNotDelayTheOutageButMakesItUnreliable() throws Exception {
        try (var silent = new ServerSocket(0, 50, LOOPBACK)) {
            int listen = freePort();
            try (var stuck = OutageRelay.open(settings(listen, silent.getLocalPort()), CLOCK);
                 var app = new Socket(LOOPBACK, listen); var other = new Socket(LOOPBACK, listen)) {
                fill(app);
                long sent = CLOCK.now();
                send(other, "order-25");
                eventually(() -> stuck.problems().equals(List.of(OutageRelay.BLOCKED)));
                long noticed = CLOCK.now();
                Long startedAt = stuck.awaitStart(noticed, () -> true);
                // Taken before the relay waited for the blocked write, which takes 250 ms.
                assertTrue(startedAt >= sent && noticed - startedAt >= Duration.ofMillis(200).toNanos());
            }
        }
    }

    @Test
    void aTextAfterTheDeadlineIsTooLate() throws Exception {
        long before = CLOCK.now();
        try (var app = connect()) {
            send(app, "order-25");
            assertNotNull(awaitStart());
            assertNull(relay.awaitStart(before, () -> true));
        }
    }

    @Test
    void theTextDoesNothingOnceNobodyWaitsForIt() throws Exception {
        try (var app = connect()) {
            assertNull(relay.awaitStart(CLOCK.now(), () -> true));
            assertEquals("order-25", exchange(app, "order-25"));
            assertFalse(relay.started());
        }
    }

    @Test
    void aTextDuringTheLastSleepIsTooLate() throws Exception {
        int listen = freePort();
        var now = new AtomicLong();
        var app = new AtomicReference<Socket>();
        // The deadline passes while the relay sleeps, and only then the app sends the text.
        var clock = new MonotonicClock() {
            @Override
            public long now() {
                return now.get();
            }

            @Override
            public void sleep(long nanos) {
                now.addAndGet(nanos);
                assertEquals("order-25", assertDoesNotThrow(() -> exchange(app.get(), "order-25")));
            }
        };
        try (var late = OutageRelay.open(settings(listen, database.getLocalPort()), clock);
             var socket = new Socket(LOOPBACK, listen)) {
            socket.setSoTimeout(10_000);
            app.set(socket);
            assertNull(late.awaitStart(1, () -> true));
            assertFalse(late.started());
            assertEquals(0, late.droppedBytes());
        }
    }

    @Test
    void reportsAResetEvenAfterTheDatabaseEndedItsSide() throws Exception {
        try (var target = new ServerSocket(0, 50, LOOPBACK)) {
            int listen = freePort();
            try (var broken = OutageRelay.open(settings(listen, target.getLocalPort()), CLOCK);
                 var app = new Socket(LOOPBACK, listen)) {
                // The check before the trial.
                target.accept().close();
                var connection = target.accept();
                connection.shutdownOutput();
                assertEquals(-1, app.getInputStream().read());
                connection.setSoLinger(true, 0);
                connection.close();
                // The app goes on sending until the relay notices.
                eventually(() -> {
                    try {
                        send(app, "more");
                    } catch (IOException expected) {
                        // The relay has closed the connection.
                    }
                    return broken.problems().equals(List.of(OutageRelay.BROKEN));
                });
            }
        }
    }

    @Test
    void staysClosedWhenItCannotBeSureThatTheOldDataIsGone() throws Exception {
        try (var silent = new ServerSocket(0, 50, LOOPBACK); var app = connect()) {
            exchange(app, "before");
            // Our own connection never gets to the relay.
            relay.end(silent.getLocalSocketAddress());
            assertEquals(1, relay.problems().size());
            assertThrows(IOException.class, this::connect);
            eventually(() -> closedConnections == 2);
            assertEquals(List.of("before"), arrived());
        }
    }

    @Test
    void passesOnThatOnlyOneSideHasEnded() throws Exception {
        try (var target = new ServerSocket(0, 50, LOOPBACK)) {
            int listen = freePort();
            try (var half = OutageRelay.open(settings(listen, target.getLocalPort()), CLOCK);
                 var app = new Socket(LOOPBACK, listen)) {
                // The check before the trial.
                target.accept().close();
                try (var connection = target.accept()) {
                    connection.shutdownOutput();
                    assertEquals(-1, app.getInputStream().read());
                    send(app, "A");
                    assertEquals('A', connection.getInputStream().read());
                    app.shutdownOutput();
                    assertEquals(-1, connection.getInputStream().read());
                }
                assertEquals(List.of(), half.problems());
            }
        }
    }

    @Test
    void reportsAConnectionThatTheDatabaseBreaks() throws Exception {
        try (var breaking = new ServerSocket(0, 50, LOOPBACK)) {
            int listen = freePort();
            try (var broken = OutageRelay.open(settings(listen, breaking.getLocalPort()), CLOCK);
                 var app = new Socket(LOOPBACK, listen)) {
                // The check before the trial.
                breaking.accept().close();
                var connection = breaking.accept();
                send(app, "hello");
                assertEquals('h', connection.getInputStream().read());
                // Closes with a reset.
                connection.setSoLinger(true, 0);
                connection.close();
                eventually(() -> broken.problems().equals(List.of(OutageRelay.BROKEN)));
                var summary = TrialSummary.from(Histories.finish("test", List.of(), broken.problems()),
                        TimedStop.notStarted(ConsumerConfig.DEFAULT_SCHEDULE));
                assertEquals(TrialSummary.Status.MISSED_WINDOW, summary.status());
                assertTrue(summary.text().contains("Result: NOT VERIFIED."));
            }
        }
    }

    @Test
    void doesNotReportConnectionsThatEndNormally() throws Exception {
        for (int i = 0; i < 20; i++) {
            try (var app = connect()) {
                exchange(app, "hello");
            }
        }
        eventually(() -> closedConnections == 21);
        assertEquals(List.of(), relay.problems());
    }

    /** Sends until nobody takes more. */
    private static void fill(Socket app) throws InterruptedException {
        var written = new AtomicLong();
        Thread.ofVirtual().start(() -> {
            try {
                while (true) {
                    app.getOutputStream().write(new byte[8192]);
                    written.addAndGet(8192);
                }
            } catch (IOException expected) {
                // The relay closes the connection.
            }
        });
        long before = -1;
        for (int same = 0; same < 10; ) {
            Thread.sleep(50);
            long now = written.get();
            same = now > 0 && now == before ? same + 1 : 0;
            before = now;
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
        eventually(() -> relay.problems().equals(List.of(OutageRelay.UNREACHABLE)));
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
        var app = new Socket(LOOPBACK, port);
        app.setSoTimeout(10_000);
        return app;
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
