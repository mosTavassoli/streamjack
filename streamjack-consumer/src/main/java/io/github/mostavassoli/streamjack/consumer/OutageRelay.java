package io.github.mostavassoli.streamjack.consumer;

import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.function.BooleanSupplier;

/**
 * Passes TCP traffic of an app to its database. From the moment the app sends a chosen text, nothing new is passed on,
 * until {@link #end()} is called after the app was killed. What the app sent in between is dropped and never delivered
 * late, because that could hide a lost record. What was passed on before can still be in a buffer of the system and
 * arrive later. There is at most one outage. The traffic is never stored.
 */
final class OutageRelay implements AutoCloseable {
    static final String BLOCKED = TimedStop.MISSED_PREFIX
            + "A write to the database was still blocked when the outage started";
    static final String BROKEN = TimedStop.MISSED_PREFIX + "The database broke a connection outside the outage";
    static final String UNREACHABLE = TimedStop.MISSED_PREFIX + "The outage relay could not reach the database";
    private static final String LOOPBACK = "127.0.0.1";
    private static final int CONNECT_MILLIS = 5000;
    /** How long a write that began before the outage may still take. */
    private static final int LAST_WRITE_MILLIS = 250;
    private static final long CHECK_INTERVAL = Duration.ofMillis(25).toNanos();

    private enum State { BEFORE, OUTAGE, OVER }

    private final ServerSocket server;
    private final int targetPort;
    private final String text;
    private final MonotonicClock clock;
    private final Set<Socket> open = ConcurrentHashMap.newKeySet();
    private final List<String> problems = new ArrayList<>();
    private final AtomicLong droppedBytes = new AtomicLong();
    /** Data is passed on under the read side. Whoever gets the write side knows that no write is on its way. */
    private final ReentrantReadWriteLock traffic = new ReentrantReadWriteLock(true);
    private final CountDownLatch probed = new CountDownLatch(1);
    private volatile SocketAddress probe;
    private volatile State state = State.BEFORE;
    private volatile Long startedAt;
    private Long deadline;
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
        synchronized (this) {
            this.deadline = deadline;
        }
        while (startedAt == null && appAlive.getAsBoolean() && deadline - clock.now() > 0) {
            clock.sleep(CHECK_INTERVAL);
        }
        synchronized (this) {
            if (state == State.BEFORE) {
                // Too late from here on.
                state = State.OVER;
            }
            // It can have started before the deadline was known.
            return startedAt == null || startedAt - deadline > 0 ? null : startedAt;
        }
    }

    /**
     * Makes the database reachable again. Call it only when the app is dead. Everything of the dead app is cut off
     * first, and a restarted app gets new connections. If there was no outage yet, there will be none.
     */
    void end() throws InterruptedException {
        end(server.getLocalSocketAddress());
    }

    /** With another address, a test can show what happens if the relay does not answer. */
    void end(SocketAddress relay) throws InterruptedException {
        // Connections are accepted in order. So after our own one, none of the dead app is still waiting.
        boolean answered = false;
        try (var own = new Socket()) {
            own.bind(new InetSocketAddress(LOOPBACK, 0));
            probe = own.getLocalSocketAddress();
            own.connect(relay, CONNECT_MILLIS);
            answered = probed.await(CONNECT_MILLIS, TimeUnit.MILLISECONDS);
        } catch (IOException failed) {
            // Not answered.
        }
        if (!answered) {
            // Data of the dead app could still arrive, so nothing may pass anymore.
            problem(TimedStop.MISSED_PREFIX + "The outage relay did not answer, so the database stays out of reach");
            close();
            return;
        }
        // Before taking the lock, because a write to a database that does not read could hold it.
        closeAll();
        traffic.writeLock().lock();
        try {
            synchronized (this) {
                state = State.OVER;
            }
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

    /** Anything that kept the outage from happening as planned. Then the trial verified nothing. */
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
                if (app.getRemoteSocketAddress().equals(probe)) {
                    // Only once, because the app can get the same port later.
                    probe = null;
                    app.close();
                    probed.countDown();
                    continue;
                }
                register(app);
                // Decided here and not in the new thread, which could run after the outage.
                boolean reachable = state != State.OUTAGE;
                Thread.ofVirtual().name("outage-relay-connection").start(() -> connect(app, reachable));
            } catch (IOException failed) {
                if (!closed) {
                    problem(TimedStop.MISSED_PREFIX + "The outage relay stopped accepting connections");
                }
                return;
            }
        }
    }

    private void connect(Socket app, boolean reachable) {
        var database = reachable ? new Socket() : null;
        var appDone = new AtomicBoolean();
        var databaseDone = new AtomicBoolean();
        try {
            app.setTcpNoDelay(true);
            if (database != null) {
                register(database);
                database.setTcpNoDelay(true);
                database.connect(new InetSocketAddress(LOOPBACK, targetPort), CONNECT_MILLIS);
                Thread.ofVirtual().name("outage-relay-answers").start(() -> answers(database, app, appDone, databaseDone));
            }
        } catch (IOException refused) {
            // Also happens when the app is killed while it connects. Then its socket is closed already.
            if (!app.isClosed()) {
                problem(UNREACHABLE);
            }
            close(app);
            close(database);
            return;
        }
        try {
            requests(app, database, appDone);
            if (databaseDone.get()) {
                closeUnlessOutage(app, database);
            }
        } catch (IOException ended) {
            appDone.set(true);
            closeUnlessOutage(app, database);
        }
    }

    private void requests(Socket app, Socket database, AtomicBoolean appDone) throws IOException {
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
            pass(app, database, buffer, length);
        }
        appDone.set(true);
        pass(app, database, null, -1);
    }

    /** The time is taken at once. A blocked connection must not delay the outage, and with it the kill. */
    private void start() {
        synchronized (this) {
            if (state != State.BEFORE) {
                return;
            }
            long now = clock.now();
            if (deadline != null && now - deadline > 0) {
                state = State.OVER;
                return;
            }
            state = State.OUTAGE;
            startedAt = now;
        }
        // From here on nothing new is passed on, but a write that began earlier could still arrive much later.
        try {
            if (traffic.writeLock().tryLock(LAST_WRITE_MILLIS, TimeUnit.MILLISECONDS)) {
                traffic.writeLock().unlock();
            } else {
                problem(BLOCKED);
            }
        } catch (InterruptedException interrupted) {
            problem(BLOCKED);
            Thread.currentThread().interrupt();
        }
    }

    /** A negative length means that the app sends no more. */
    private void pass(Socket app, Socket database, byte[] data, int length) throws IOException {
        traffic.readLock().lock();
        try {
            if (state == State.OUTAGE || database == null) {
                droppedBytes.addAndGet(Math.max(0, length));
            } else if (app.isClosed()) {
                // Closed by the end of the outage. This is data of the dead app.
                throw new IOException("Connection is closed");
            } else if (length < 0) {
                database.shutdownOutput();
            } else {
                try {
                    database.getOutputStream().write(data, 0, length);
                } catch (IOException failed) {
                    reportBroken(database);
                    throw failed;
                }
            }
        } finally {
            traffic.readLock().unlock();
        }
    }

    private void answers(Socket database, Socket app, AtomicBoolean appDone, AtomicBoolean databaseDone) {
        var buffer = new byte[64 * 1024];
        while (true) {
            int length;
            try {
                length = database.getInputStream().read(buffer);
            } catch (IOException failed) {
                // Some databases reset a connection that the app has left. That is no problem.
                if (!appDone.get()) {
                    reportBroken(database);
                }
                break;
            }
            if (length < 0) {
                databaseDone.set(true);
                if (state != State.OUTAGE && !appDone.get() && endAnswers(app)) {
                    // The app can still send.
                    return;
                }
                break;
            }
            try {
                app.getOutputStream().write(buffer, 0, length);
            } catch (IOException appGone) {
                break;
            }
        }
        closeUnlessOutage(app, database);
    }

    private static boolean endAnswers(Socket app) {
        try {
            app.shutdownOutput();
            return true;
        } catch (IOException appGone) {
            return false;
        }
    }

    /** Not if the relay closed the connection itself. */
    private void reportBroken(Socket database) {
        if (!database.isClosed() && state != State.OUTAGE) {
            problem(BROKEN);
        }
    }

    /** During an outage, neither side must notice that the other one is gone. */
    private void closeUnlessOutage(Socket app, Socket database) {
        if (state != State.OUTAGE || app.isClosed()) {
            close(app);
            close(database);
        }
    }

    /** Checks after adding, so that a socket is closed here or by {@link #close()}, whichever comes last. */
    private void register(Socket socket) {
        open.add(socket);
        if (closed) {
            close(socket);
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
