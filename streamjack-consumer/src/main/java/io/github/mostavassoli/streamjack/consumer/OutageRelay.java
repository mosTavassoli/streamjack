package io.github.mostavassoli.streamjack.consumer;

import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.function.BooleanSupplier;

/**
 * Passes TCP traffic of an app to its database. From the moment the app sends a chosen text, nothing more reaches the
 * database, until {@link #end()} is called after the app was killed. What the app sent in between is dropped and never
 * delivered late, because that could hide a lost record. There is at most one outage. The traffic is never stored.
 */
final class OutageRelay implements AutoCloseable {
    private static final String LOOPBACK = "127.0.0.1";
    private static final int CONNECT_MILLIS = 5000;
    private static final long CHECK_INTERVAL = Duration.ofMillis(25).toNanos();

    private enum State { BEFORE, OUTAGE, OVER }

    private final ServerSocket server;
    private final int targetPort;
    private final String text;
    private final MonotonicClock clock;
    private final Set<Socket> open = ConcurrentHashMap.newKeySet();
    private final List<String> problems = new ArrayList<>();
    private final AtomicLong droppedBytes = new AtomicLong();
    /** Data is passed on under the read side. The state changes under the write side, so nothing slips through. */
    private final ReentrantReadWriteLock traffic = new ReentrantReadWriteLock(true);
    private final CountDownLatch probed = new CountDownLatch(1);
    private volatile int probePort = -1;
    private volatile State state = State.BEFORE;
    private volatile Long startedAt;
    private volatile boolean closed;

    private OutageRelay(ServerSocket server, ConsumerConfig.Outage settings, MonotonicClock clock) {
        this.server = server;
        this.clock = clock;
        targetPort = settings.targetPort();
        text = bytesAsText(settings.startWhenSent().getBytes(StandardCharsets.UTF_8));
        Thread.ofVirtual().name("outage-relay").start(this::accept);
    }

    /** Returns null without settings. Rejects the trial if one of the two addresses cannot be used. */
    static OutageRelay open(ConsumerConfig.Outage settings, MonotonicClock clock) throws TrialPreflight.Rejected {
        if (settings == null) {
            return null;
        }
        try (var check = new Socket()) {
            check.connect(new InetSocketAddress(LOOPBACK, settings.targetPort()), CONNECT_MILLIS);
        } catch (IOException refused) {
            throw new TrialPreflight.Rejected("Nothing answers at spec.outage.target, port " + settings.targetPort());
        }
        try {
            return new OutageRelay(new ServerSocket(settings.listenPort(), 50, InetAddress.getByName(LOOPBACK)), settings,
                    clock);
        } catch (IOException busy) {
            throw new TrialPreflight.Rejected("spec.outage.listen, port " + settings.listenPort() + ", is not free");
        }
    }

    /** Returns when the outage started, or null if it did not before the deadline or before the app was gone. */
    Long awaitStart(long deadline, BooleanSupplier appAlive) throws InterruptedException {
        while (startedAt == null && appAlive.getAsBoolean() && deadline - clock.now() > 0) {
            clock.sleep(CHECK_INTERVAL);
        }
        return startedAt;
    }

    /**
     * Makes the database reachable again. Call it only when the app is dead. Everything of the dead app is cut off
     * first, and a restarted app gets new connections. If there was no outage yet, there will be none.
     */
    void end() throws InterruptedException {
        // Connections are accepted in order. So after our own one, none of the dead app is still waiting.
        try (var probe = new Socket()) {
            probe.bind(new InetSocketAddress(LOOPBACK, 0));
            probePort = probe.getLocalPort();
            probe.connect(server.getLocalSocketAddress(), CONNECT_MILLIS);
            if (!probed.await(CONNECT_MILLIS, TimeUnit.MILLISECONDS)) {
                problem("The outage relay did not answer");
            }
        } catch (IOException failed) {
            problem("The outage relay did not answer");
        }
        // Before taking the lock, because a write to a database that does not read could hold it.
        closeAll();
        traffic.writeLock().lock();
        try {
            state = State.OVER;
        } finally {
            traffic.writeLock().unlock();
        }
    }

    boolean started() {
        return startedAt != null;
    }

    /** What the app sent during the outage, including what arrived together with the text. */
    long droppedBytes() {
        return droppedBytes.get();
    }

    /** Anything that makes the trial unreliable. */
    List<String> problems() {
        synchronized (problems) {
            return List.copyOf(problems);
        }
    }

    private void problem(String problem) {
        synchronized (problems) {
            if (!closed && !problems.contains(problem)) {
                problems.add(problem);
            }
        }
    }

    private void accept() {
        while (!closed) {
            try {
                var app = server.accept();
                if (app.getPort() == probePort) {
                    app.close();
                    probed.countDown();
                    continue;
                }
                open.add(app);
                // Decided here and not in the new thread, which could run after the outage.
                boolean reachable = state != State.OUTAGE;
                Thread.ofVirtual().name("outage-relay-connection").start(() -> connect(app, reachable));
            } catch (IOException failed) {
                if (!closed) {
                    problem("The outage relay stopped accepting connections");
                }
                return;
            }
        }
    }

    private void connect(Socket app, boolean reachable) {
        var database = reachable ? new Socket() : null;
        try {
            app.setTcpNoDelay(true);
            if (database != null) {
                open.add(database);
                database.setTcpNoDelay(true);
                database.connect(new InetSocketAddress(LOOPBACK, targetPort), CONNECT_MILLIS);
                Thread.ofVirtual().name("outage-relay-answers").start(() -> answers(database, app));
            }
        } catch (IOException refused) {
            // Also happens when the app is killed while it connects. Then its socket is closed already.
            if (!app.isClosed()) {
                problem("The outage relay could not reach the database");
            }
            close(app);
            close(database);
            return;
        }
        try {
            requests(app, database);
        } catch (IOException ended) {
            // One side is gone. During an outage the database must not notice that.
            if (state != State.OUTAGE) {
                close(app);
                close(database);
            }
        }
    }

    private void requests(Socket app, Socket database) throws IOException {
        var in = app.getInputStream();
        var buffer = new byte[64 * 1024];
        String tail = "";
        for (int length = in.read(buffer); length >= 0; length = in.read(buffer)) {
            if (state == State.BEFORE) {
                String seen = tail + bytesAsText(buffer, length);
                if (seen.contains(text)) {
                    start();
                }
                // The text can be split between two reads.
                tail = seen.substring(Math.max(0, seen.length() - text.length() + 1));
            }
            pass(database, buffer, length);
        }
        pass(database, buffer, -1);
    }

    private void start() {
        traffic.writeLock().lock();
        try {
            if (state == State.BEFORE) {
                state = State.OUTAGE;
                startedAt = clock.now();
            }
        } finally {
            traffic.writeLock().unlock();
        }
    }

    /** A negative length means that the app sends no more. */
    private void pass(Socket database, byte[] data, int length) throws IOException {
        traffic.readLock().lock();
        try {
            if (state == State.OUTAGE || database == null) {
                droppedBytes.addAndGet(Math.max(0, length));
            } else if (length < 0) {
                database.shutdownOutput();
            } else {
                database.getOutputStream().write(data, 0, length);
            }
        } finally {
            traffic.readLock().unlock();
        }
    }

    private void answers(Socket database, Socket app) {
        try {
            database.getInputStream().transferTo(app.getOutputStream());
        } catch (IOException ended) {
            // One side is gone.
        }
        if (state != State.OUTAGE) {
            close(app);
            close(database);
        }
    }

    private void close(Socket socket) {
        if (socket != null) {
            open.remove(socket);
            try {
                socket.close();
            } catch (IOException ignored) {
                // Nothing left to do.
            }
        }
    }

    private void closeAll() {
        open.forEach(this::close);
    }

    @Override
    public void close() {
        closed = true;
        try {
            server.close();
        } catch (IOException ignored) {
            // Nothing left to do.
        }
        closeAll();
    }

    /** One character for each byte, so that any traffic can be searched. */
    private static String bytesAsText(byte[] bytes) {
        return bytesAsText(bytes, bytes.length);
    }

    private static String bytesAsText(byte[] bytes, int length) {
        return new String(bytes, 0, length, StandardCharsets.ISO_8859_1);
    }
}
