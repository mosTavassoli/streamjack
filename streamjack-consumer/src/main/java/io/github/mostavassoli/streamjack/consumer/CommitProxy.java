package io.github.mostavassoli.streamjack.consumer;

import java.io.DataInputStream;
import java.io.EOFException;
import java.io.IOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.function.BooleanSupplier;
import org.apache.kafka.common.protocol.ApiKeys;
import org.apache.kafka.common.protocol.ByteBufferAccessor;
import org.apache.kafka.common.requests.InitProducerIdRequest;
import org.apache.kafka.common.requests.OffsetCommitRequest;
import org.apache.kafka.common.requests.OffsetCommitResponse;
import org.apache.kafka.common.requests.RequestHeader;
import org.apache.kafka.common.requests.ResponseHeader;

/**
 * Passes plaintext Kafka traffic of one app to one local broker. It notes the offsets that one group commits for one
 * partition, and can stop everything at one of these commits while the app is killed. One proxy serves one trial.
 */
final class CommitProxy implements AutoCloseable {
    private static final String LOOPBACK = "127.0.0.1";
    private static final int MAX_FRAME = 128 * 1024 * 1024;
    private static final long FREEZE_MILLIS = 2000;

    /** The first commit at or past {@code offset}, because apps that commit on a timer differ between trials. */
    record Target(boolean before, long offset) {
    }

    /** Runs while no Kafka traffic passes. The proxy goes on when it returns. */
    @FunctionalInterface
    interface OnHit {
        void kill(long offset);
    }

    private record Entry(String topic, int partition, long offset) {
    }

    private record Commit(short version, String group, List<Entry> entries) {
    }

    private final ServerSocket server;
    private final int brokerPort;
    private final String group;
    private final String topic;
    private final String topicId;
    private final OnHit onHit;
    private final List<Long> commits = new CopyOnWriteArrayList<>();
    private final List<String> problems = new ArrayList<>();
    private final Set<Socket> open = ConcurrentHashMap.newKeySet();
    /** Every message holds the read side while it is passed on. A kill holds the write side, so nothing passes. */
    private final ReentrantReadWriteLock traffic = new ReentrantReadWriteLock(true);
    /** Only one commit is on its way at a time. Otherwise later ones reach the broker before the app is dead. */
    private final Semaphore oneCommit = new Semaphore(1);
    private volatile boolean closed;
    private Target target;

    /** {@code target} may be null, to only watch. Newer clients name a topic by its ID. */
    CommitProxy(int port, int brokerPort, String group, String topic, String topicId, Target target, OnHit onHit)
            throws IOException {
        this.brokerPort = brokerPort;
        this.group = group;
        this.topic = topic;
        this.topicId = topicId;
        this.target = target;
        this.onHit = onHit;
        server = new ServerSocket(port, 50, InetAddress.getByName(LOOPBACK));
        daemon(this::accept);
    }

    /** Offsets that Kafka accepted for the watched partition, in order. Never waits for a blocked connection. */
    List<Long> commits() {
        return List.copyOf(commits);
    }

    /** Anything that makes the trial unreliable. */
    List<String> problems() {
        synchronized (problems) {
            return List.copyOf(problems);
        }
    }

    private void accept() {
        while (!closed) {
            try {
                var client = server.accept();
                open.add(client);
                daemon(() -> connect(client));
            } catch (IOException failed) {
                if (!closed) {
                    problem("Commit proxy stopped accepting connections");
                }
                return;
            }
        }
    }

    private void connect(Socket client) {
        try {
            var broker = new Socket(LOOPBACK, brokerPort);
            open.add(broker);
            if (closed) {
                close(client);
                close(broker);
                return;
            }
            client.setTcpNoDelay(true);
            broker.setTcpNoDelay(true);
            var pending = new ConcurrentHashMap<Integer, Commit>();
            BooleanSupplier gone = () -> client.isClosed() || broker.isClosed();
            daemon(() -> pump(client, broker, (frame, send) -> request(frame, pending, gone, send)));
            pump(broker, client, (frame, send) -> response(frame, pending, send));
            // This connection is gone, and with it the answer that the next commit would wait for.
            pending.keySet().forEach(id -> answered(pending, id));
        } catch (IOException refused) {
            problem("Commit proxy could not reach Kafka");
            close(client);
            open.remove(client);
        }
    }

    private interface Send {
        void run() throws IOException;
    }

    private interface Handler {
        void handle(ByteBuffer frame, Send send) throws IOException;
    }

    private void pump(Socket from, Socket to, Handler handler) {
        try (from; to) {
            var in = new DataInputStream(from.getInputStream());
            var out = to.getOutputStream();
            while (true) {
                int length = in.readInt();
                if (length < 4 || length > MAX_FRAME) {
                    problem("The app sent something that is not plaintext Kafka traffic");
                    return;
                }
                var message = new byte[4 + length];
                ByteBuffer.wrap(message).putInt(length);
                in.readFully(message, 4, length);
                handler.handle(ByteBuffer.wrap(message, 4, length).slice(), () -> {
                    // After a kill, whoever waited here meets a closed connection.
                    traffic.readLock().lock();
                    try {
                        out.write(message);
                        out.flush();
                    } finally {
                        traffic.readLock().unlock();
                    }
                });
            }
        } catch (EOFException ended) {
            // One side closed the connection.
        } catch (IOException ended) {
            // Normal when a process dies: connection reset or closed.
        } catch (RuntimeException | OutOfMemoryError failed) {
            problem("Commit proxy could not read a Kafka message: " + failed);
        } finally {
            open.remove(from);
            open.remove(to);
        }
    }

    private void request(ByteBuffer buffer, Map<Integer, Commit> pending, BooleanSupplier gone, Send send)
            throws IOException {
        int api = buffer.getShort(0);
        if (api == ApiKeys.TXN_OFFSET_COMMIT.id || api == ApiKeys.SASL_HANDSHAKE.id
                || api == ApiKeys.SHARE_ACKNOWLEDGE.id || api == ApiKeys.SHARE_FETCH.id) {
            problem("The app uses " + ApiKeys.forId(api).name + ", which explore does not support");
        }
        if (api != ApiKeys.OFFSET_COMMIT.id && api != ApiKeys.INIT_PRODUCER_ID.id) {
            send.run();
            return;
        }
        var header = RequestHeader.parse(buffer);
        if (api == ApiKeys.INIT_PRODUCER_ID.id) {
            // Every idempotent producer sends this, but only a transactional one gives itself a name.
            if (InitProducerIdRequest.parse(new ByteBufferAccessor(buffer), header.apiVersion()).data()
                    .transactionalId() != null) {
                problem("The app uses transactions, which explore does not support");
            }
            send.run();
            return;
        }
        var data = OffsetCommitRequest.parse(new ByteBufferAccessor(buffer), header.apiVersion()).data();
        var entries = new ArrayList<Entry>();
        data.topics().forEach(one -> one.partitions().forEach(partition -> entries.add(new Entry(
                name(one.name(), one.topicId().toString()), partition.partitionIndex(), partition.committedOffset()))));
        var commit = new Commit(header.apiVersion(), data.groupId(), entries);
        oneCommit.acquireUninterruptibly();
        pending.put(header.correlationId(), commit);
        try {
            synchronized (this) {
                if (gone.getAsBoolean()) {
                    // It waited for its turn on a connection that has ended, so it can never reach Kafka.
                    throw new IOException("the connection ended before this commit");
                }
                Long offset = watched(commit);
                if (offset != null && target != null && target.before() && offset >= target.offset()) {
                    hold(offset);
                    throw new IOException("the app was killed");
                }
                // Inside the lock, so that no commit can pass one that is being held.
                send.run();
            }
        } catch (IOException ended) {
            answered(pending, header.correlationId());
            throw ended;
        }
    }

    private void response(ByteBuffer buffer, Map<Integer, Commit> pending, Send send) throws IOException {
        int id = buffer.getInt(0);
        var asked = pending.get(id);
        if (asked == null) {
            send.run();
            return;
        }
        ResponseHeader.parse(buffer, ApiKeys.OFFSET_COMMIT.responseHeaderVersion(asked.version()));
        var errors = new HashMap<String, Short>();
        OffsetCommitResponse.parse(new ByteBufferAccessor(buffer), asked.version()).data().topics()
                .forEach(one -> one.partitions().forEach(partition -> errors.put(
                        name(one.name(), one.topicId().toString()) + "/" + partition.partitionIndex(),
                        partition.errorCode())));
        synchronized (this) {
            Long offset = watched(asked);
            if (offset != null && errors.getOrDefault(topic + "/0", (short) -1) == 0) {
                commits.add(offset);
                if (target != null && !target.before() && offset >= target.offset()) {
                    hold(offset);
                    answered(pending, id);
                    return;
                }
            }
        }
        answered(pending, id);
        send.run();
    }

    private Long watched(Commit commit) {
        return !commit.group().equals(group) ? null : commit.entries().stream()
                .filter(entry -> entry.topic().equals(topic) && entry.partition() == 0)
                .map(Entry::offset).findFirst().orElse(null);
    }

    private void answered(Map<Integer, Commit> pending, int id) {
        if (pending.remove(id) != null) {
            oneCommit.release();
        }
    }

    /** Called with the lock held. Keeps every connection silent until the app is dead, then drops them all. */
    private void hold(long offset) {
        target = null;
        boolean frozen = false;
        try {
            // Waits for messages that are already on their way, and lets no new one start.
            frozen = traffic.writeLock().tryLock(FREEZE_MILLIS, TimeUnit.MILLISECONDS);
            if (!frozen) {
                problem("Kafka traffic could not be stopped for the kill");
            }
            onHit.kill(offset);
        } catch (InterruptedException stopped) {
            Thread.currentThread().interrupt();
        } finally {
            open.forEach(CommitProxy::close);
            if (frozen) {
                traffic.writeLock().unlock();
            }
        }
    }

    private String name(String name, String id) {
        return name != null && !name.isEmpty() ? name : id.equals(topicId) ? topic : id;
    }

    private void problem(String text) {
        synchronized (problems) {
            if (!closed && !problems.contains(text)) {
                problems.add(text);
            }
        }
    }

    private static void daemon(Runnable work) {
        var thread = new Thread(work, "commit-proxy");
        thread.setDaemon(true);
        thread.start();
    }

    private static void close(Socket socket) {
        try {
            socket.close();
        } catch (IOException ignored) {
            // Already gone.
        }
    }

    @Override
    public void close() {
        closed = true;
        try {
            server.close();
        } catch (IOException ignored) {
            // Nothing more can be done, and the port is freed with the process.
        }
        open.forEach(CommitProxy::close);
    }
}
