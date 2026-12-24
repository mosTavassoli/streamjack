package io.github.mostavassoli.streamjack.commitpoint;

import java.io.Closeable;
import java.io.DataInputStream;
import java.io.IOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Function;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.protocol.ApiKeys;
import org.apache.kafka.common.protocol.ByteBufferAccessor;
import org.apache.kafka.common.protocol.Errors;
import org.apache.kafka.common.requests.OffsetCommitRequest;
import org.apache.kafka.common.requests.OffsetCommitResponse;
import org.apache.kafka.common.requests.RequestHeader;
import org.apache.kafka.common.requests.ResponseHeader;

/**
 * Passes a client's plaintext Kafka traffic to one broker unchanged. It reads only offset commits, and can run a kill
 * action just before a chosen commit is sent to the broker or just after the broker accepted it.
 */
final class CommitProxy implements AutoCloseable {
    enum When { BEFORE, AFTER }

    /** {@code offset} is the committed next offset. */
    record Commit(String group, String topic, int partition, long offset) {
    }

    private record Position(String group, String topic, int partition) {
    }

    private record Pending(short version, List<Commit> commits) {
    }

    private record Armed(Commit target, When when, Runnable kill) {
    }

    private final ServerSocket server;
    private final Function<Uuid, String> topicNames;
    private final Set<Closeable> open = ConcurrentHashMap.newKeySet();
    private final Map<Position, Long> accepted = new ConcurrentHashMap<>();
    private final List<Commit> advancing = new ArrayList<>();
    private final List<String> problems = new ArrayList<>();
    private volatile String targetHost;
    private volatile int targetPort;
    private Armed armed;
    private boolean fired;

    CommitProxy(Function<Uuid, String> topicNames) throws IOException {
        this.topicNames = topicNames;
        server = new ServerSocket(0, 50, InetAddress.getByName("127.0.0.1"));
        Thread.ofVirtual().name("commit-proxy-accept").start(this::acceptLoop);
    }

    String address() {
        return "127.0.0.1:" + server.getLocalPort();
    }

    void target(String host, int port) {
        targetHost = host;
        targetPort = port;
    }

    /** Arms one kill. A null target only observes. Clears what an earlier run left behind. */
    synchronized void arm(Commit target, When when, Runnable kill) {
        armed = target == null ? null : new Armed(target, when, kill);
        fired = false;
        advancing.clear();
        problems.clear();
    }

    synchronized boolean fired() {
        return fired;
    }

    /** Accepted commits that moved an offset forward, in the order the broker accepted them. */
    synchronized List<Commit> advancing() {
        return List.copyOf(advancing);
    }

    synchronized List<String> problems() {
        return List.copyOf(problems);
    }

    private void acceptLoop() {
        while (!server.isClosed()) {
            try {
                var client = server.accept();
                open.add(client);
                Thread.ofVirtual().start(() -> connect(client));
            } catch (IOException closed) {
                return;
            }
        }
    }

    private void connect(Socket client) {
        try {
            var broker = new Socket(targetHost, targetPort);
            open.add(broker);
            client.setTcpNoDelay(true);
            broker.setTcpNoDelay(true);
            var pending = new ConcurrentHashMap<Integer, Pending>();
            Thread.ofVirtual().start(() -> pump(client, broker, frame -> request(frame, pending)));
            pump(broker, client, frame -> response(frame, pending));
        } catch (IOException refused) {
            closeQuietly(client);
        }
    }

    /** Returns whether to pass the frame on. */
    private interface Inspect {
        boolean pass(byte[] frame);
    }

    private void pump(Socket from, Socket to, Inspect inspect) {
        try (from; to) {
            var in = new DataInputStream(from.getInputStream());
            var out = to.getOutputStream();
            while (true) {
                var frame = in.readNBytes(in.readInt());
                if (!inspect.pass(frame)) {
                    return;
                }
                var message = ByteBuffer.allocate(4 + frame.length).putInt(frame.length).put(frame);
                out.write(message.array());
                out.flush();
            }
        } catch (IOException ended) {
            // Either side closed the connection.
        } catch (RuntimeException failed) {
            // An inspection failure must not look like a clean run.
            synchronized (this) {
                problems.add(failed.toString());
            }
        } finally {
            open.remove(from);
            open.remove(to);
        }
    }

    private boolean request(byte[] frame, Map<Integer, Pending> pending) {
        var buffer = ByteBuffer.wrap(frame);
        if (buffer.getShort(0) != ApiKeys.OFFSET_COMMIT.id) {
            return true;
        }
        var header = RequestHeader.parse(buffer);
        var data = OffsetCommitRequest.parse(new ByteBufferAccessor(buffer), header.apiVersion()).data();
        var commits = new ArrayList<Commit>();
        for (var topic : data.topics()) {
            String name = topic.name() == null || topic.name().isEmpty() ? topicNames.apply(topic.topicId()) : topic.name();
            topic.partitions().forEach(partition -> commits.add(
                    new Commit(data.groupId(), name, partition.partitionIndex(), partition.committedOffset())));
        }
        if (fire(commits, When.BEFORE)) {
            return false;
        }
        pending.put(header.correlationId(), new Pending(header.apiVersion(), commits));
        return true;
    }

    private boolean response(byte[] frame, Map<Integer, Pending> pending) {
        var buffer = ByteBuffer.wrap(frame);
        var commit = pending.remove(buffer.getInt(0));
        if (commit == null) {
            return true;
        }
        ResponseHeader.parse(buffer, ApiKeys.OFFSET_COMMIT.responseHeaderVersion(commit.version()));
        var errors = OffsetCommitResponse.parse(new ByteBufferAccessor(buffer), commit.version()).errorCounts();
        if (!errors.keySet().equals(Set.of(Errors.NONE))) {
            return true;
        }
        boolean killed = fire(commit.commits(), When.AFTER);
        synchronized (this) {
            for (var one : commit.commits()) {
                var position = new Position(one.group(), one.topic(), one.partition());
                if (one.offset() > accepted.getOrDefault(position, 0L)) {
                    accepted.put(position, one.offset());
                    advancing.add(one);
                }
            }
        }
        return !killed;
    }

    /** Holds the lock while killing, so no other commit handled here can overtake the kill. */
    private synchronized boolean fire(List<Commit> commits, When when) {
        if (armed == null || fired || armed.when() != when || !commits.contains(armed.target())) {
            return false;
        }
        fired = true;
        armed.kill().run();
        return true;
    }

    @Override
    public void close() throws IOException {
        server.close();
        open.forEach(CommitProxy::closeQuietly);
    }

    private static void closeQuietly(Closeable closeable) {
        try {
            closeable.close();
        } catch (IOException ignored) {
            // Already gone.
        }
    }
}
