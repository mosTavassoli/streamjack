package io.github.mostavassoli.streamjack.outside;

import java.io.BufferedReader;
import java.io.DataInputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStreamReader;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Semaphore;
import org.apache.kafka.common.protocol.ApiKeys;
import org.apache.kafka.common.protocol.ByteBufferAccessor;
import org.apache.kafka.common.requests.OffsetCommitRequest;
import org.apache.kafka.common.requests.OffsetCommitResponse;
import org.apache.kafka.common.requests.RequestHeader;
import org.apache.kafka.common.requests.ResponseHeader;

/**
 * Passes plaintext Kafka traffic of one app to one broker, and stops everything at one chosen offset commit until the
 * driver has killed the app. One proxy serves one run.
 *
 * <p>It talks to the driver only through its own stdin and stdout, so the app has no way to reach that channel. Output
 * lines are tab-separated: {@code READY}, {@code COMMIT group (topic partition offset error)...},
 * {@code HIT group inFlight (topic partition offset error)...}, {@code UNSUPPORTED reason} and {@code PROBLEM reason}.
 * The only input line is {@code release}.
 *
 * <p>Arguments: listen port, target host, target port, comma-separated {@code topicId=name}, and optionally
 * {@code BEFORE|AFTER group topic partition offset}.
 */
public final class CommitProxy {
    private static final int MAX_FRAME = 128 * 1024 * 1024;

    private record Entry(String topic, int partition, long offset, short error) {
    }

    private record Commit(short version, String group, List<Entry> entries) {
    }

    private record Target(boolean before, String group, String topic, int partition, long offset) {
        /** Timer commits differ between runs, so the first commit at or past the offset counts. */
        boolean hit(Commit commit) {
            return commit.group().equals(group) && commit.entries().stream().anyMatch(entry -> entry.error() == 0
                    && entry.topic().equals(topic) && entry.partition() == partition && entry.offset() >= offset);
        }
    }

    private final String targetHost;
    private final int targetPort;
    private final Map<String, String> topicNames = new HashMap<>();
    private final Set<Socket> open = ConcurrentHashMap.newKeySet();
    private final CountDownLatch released = new CountDownLatch(1);
    private final CountDownLatch resumed = new CountDownLatch(1);
    /** Only one commit is on its way at a time. Otherwise later ones reach the broker before the app can be stopped. */
    private final Semaphore oneCommit = new Semaphore(1);
    private volatile boolean frozen;
    private Target target;
    private int inFlight;

    private CommitProxy(String[] args) {
        targetHost = args[1];
        targetPort = Integer.parseInt(args[2]);
        for (String pair : args[3].split(",")) {
            int split = pair.indexOf('=');
            topicNames.put(pair.substring(0, split), pair.substring(split + 1));
        }
        if (args.length > 4) {
            target = new Target(args[4].equals("BEFORE"), args[5], args[6], Integer.parseInt(args[7]),
                    Long.parseLong(args[8]));
        }
    }

    public static void main(String[] args) throws Exception {
        var proxy = new CommitProxy(args);
        daemon(proxy::listenToDriver);
        try (var server = new ServerSocket(Integer.parseInt(args[0]))) {
            say("READY");
            while (true) {
                var client = server.accept();
                proxy.open.add(client);
                daemon(() -> proxy.connect(client));
            }
        }
    }

    private void listenToDriver() {
        try (var in = new BufferedReader(new InputStreamReader(System.in))) {
            for (String line = in.readLine(); line != null; line = in.readLine()) {
                if (line.equals("release")) {
                    released.countDown();
                }
            }
        } catch (IOException lost) {
            // Treated like the end of input.
        }
        System.exit(0);
    }

    private void connect(Socket client) {
        try {
            var broker = new Socket(targetHost, targetPort);
            open.add(broker);
            client.setTcpNoDelay(true);
            broker.setTcpNoDelay(true);
            var pending = new ConcurrentHashMap<Integer, Commit>();
            daemon(() -> pump(client, broker, (frame, send) -> request(frame, pending, send)));
            pump(broker, client, (frame, send) -> response(frame, pending, send));
            // This connection is gone, and with it the answer that the next commit would wait for.
            pending.keySet().forEach(id -> answered(pending, id));
        } catch (IOException refused) {
            say("PROBLEM", "broker connection: " + refused);
            close(client);
        }
    }

    private interface Send {
        void run() throws IOException;
    }

    private interface Handler {
        void handle(byte[] frame, Send send) throws IOException;
    }

    private void pump(Socket from, Socket to, Handler handler) {
        try (from; to) {
            var in = new DataInputStream(from.getInputStream());
            var out = to.getOutputStream();
            while (true) {
                int length = in.readInt();
                if (length < 4 || length > MAX_FRAME) {
                    say("UNSUPPORTED", "not a plaintext Kafka frame, length " + length);
                    return;
                }
                var message = new byte[4 + length];
                ByteBuffer.wrap(message).putInt(length);
                in.readFully(message, 4, length);
                var frame = ByteBuffer.wrap(message, 4, length).slice();
                var copy = new byte[length];
                frame.get(copy);
                handler.handle(copy, () -> {
                    // A crash stops everything, so nothing else passes while the app is being killed.
                    if (frozen) {
                        await(resumed);
                    }
                    out.write(message);
                    out.flush();
                });
            }
        } catch (EOFException ended) {
            // One side closed the connection.
        } catch (IOException ended) {
            // Normal when a process dies: connection reset or closed.
        } catch (RuntimeException failed) {
            say("PROBLEM", failed.toString());
        } finally {
            open.remove(from);
            open.remove(to);
        }
    }

    private void request(byte[] frame, Map<Integer, Commit> pending, Send send) throws IOException {
        var buffer = ByteBuffer.wrap(frame);
        int api = buffer.getShort(0);
        if (api == ApiKeys.TXN_OFFSET_COMMIT.id || api == ApiKeys.SASL_HANDSHAKE.id
                || api == ApiKeys.SHARE_ACKNOWLEDGE.id || api == ApiKeys.SHARE_FETCH.id) {
            say("UNSUPPORTED", ApiKeys.forId(api).name);
        }
        if (api != ApiKeys.OFFSET_COMMIT.id) {
            send.run();
            return;
        }
        var header = RequestHeader.parse(buffer);
        var data = OffsetCommitRequest.parse(new ByteBufferAccessor(buffer), header.apiVersion()).data();
        var entries = new ArrayList<Entry>();
        data.topics().forEach(topic -> topic.partitions().forEach(partition -> entries.add(new Entry(
                name(topic.name(), topic.topicId().toString()), partition.partitionIndex(),
                partition.committedOffset(), (short) 0))));
        var commit = new Commit(header.apiVersion(), data.groupId(), entries);
        oneCommit.acquireUninterruptibly();
        pending.put(header.correlationId(), commit);
        try {
            synchronized (this) {
                if (target != null && target.before() && target.hit(commit)) {
                    hold(commit);
                    throw new IOException("the app was killed");
                }
                // Inside the lock, so that no commit can pass one that is being held.
                inFlight++;
                send.run();
            }
        } catch (IOException gone) {
            answered(pending, header.correlationId());
            throw gone;
        }
    }

    private void response(byte[] frame, Map<Integer, Commit> pending, Send send) throws IOException {
        var buffer = ByteBuffer.wrap(frame);
        int id = buffer.getInt(0);
        var asked = pending.get(id);
        if (asked == null) {
            send.run();
            return;
        }
        ResponseHeader.parse(buffer, ApiKeys.OFFSET_COMMIT.responseHeaderVersion(asked.version()));
        var errors = new HashMap<String, Short>();
        OffsetCommitResponse.parse(new ByteBufferAccessor(buffer), asked.version()).data().topics()
                .forEach(topic -> topic.partitions().forEach(partition -> errors.put(
                        name(topic.name(), topic.topicId().toString()) + "/" + partition.partitionIndex(),
                        partition.errorCode())));
        var answered = new Commit(asked.version(), asked.group(), asked.entries().stream().map(entry -> new Entry(
                entry.topic(), entry.partition(), entry.offset(),
                errors.getOrDefault(entry.topic() + "/" + entry.partition(), (short) -1))).toList());
        synchronized (this) {
            inFlight--;
            report("COMMIT", answered, null);
            if (target != null && !target.before() && target.hit(answered)) {
                hold(answered);
                answered(pending, id);
                return;
            }
        }
        answered(pending, id);
        send.run();
    }

    private void answered(Map<Integer, Commit> pending, int id) {
        if (pending.remove(id) != null) {
            oneCommit.release();
        }
    }

    /** Called with the lock held. Keeps every connection silent until the app is dead, then drops them all. */
    private void hold(Commit commit) {
        frozen = true;
        report("HIT", commit, inFlight);
        await(released);
        target = null;
        inFlight = 0;
        open.forEach(CommitProxy::close);
        open.clear();
        frozen = false;
        // Only now, so that waiting traffic of the dead app meets a closed connection.
        resumed.countDown();
    }

    private static void await(CountDownLatch latch) {
        try {
            latch.await();
        } catch (InterruptedException stopped) {
            Thread.currentThread().interrupt();
        }
    }

    private static void report(String kind, Commit commit, Integer inFlight) {
        var fields = new ArrayList<String>(List.of(kind, commit.group()));
        if (inFlight != null) {
            fields.add(inFlight.toString());
        }
        commit.entries().forEach(entry -> fields.addAll(List.of(entry.topic(), "" + entry.partition(),
                "" + entry.offset(), "" + entry.error())));
        say(fields.toArray(String[]::new));
    }

    private String name(String name, String id) {
        return name == null || name.isEmpty() ? topicNames.getOrDefault(id, id) : name;
    }

    private static synchronized void say(String... fields) {
        System.out.println(String.join("\t", fields));
        System.out.flush();
    }

    private static void daemon(Runnable work) {
        var thread = new Thread(work);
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
}
