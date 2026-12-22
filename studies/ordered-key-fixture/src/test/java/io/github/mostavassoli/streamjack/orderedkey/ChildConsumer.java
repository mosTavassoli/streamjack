package io.github.mostavassoli.streamjack.orderedkey;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketTimeoutException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.function.Predicate;

/**
 * One fixture consumer JVM and the parent's end of its barrier. A reader thread collects the child's numbered events
 * until end of stream; {@link #release(long)} opens one offset's gate. In auto-release mode every entered offset is
 * released as soon as it is reported. Every wait is bounded. {@link #close()} reaps the process, drains the reader, and
 * only then is the trace final.
 */
final class ChildConsumer implements AutoCloseable {

    /** Operating-system variables the child may inherit; everything else (Kafka, messaging, Quarkus, profiles) is dropped. */
    private static final Set<String> OS_ENVIRONMENT = Set.of(
            "SYSTEMROOT", "SYSTEMDRIVE", "WINDIR", "COMSPEC", "PATH", "PATHEXT", "TEMP", "TMP", "USERPROFILE",
            "LOCALAPPDATA", "APPDATA", "HOME", "USER", "LOGNAME", "TMPDIR", "LANG", "LC_ALL", "TZ");

    /** One event in the child's own order ({@code seq}); fields not used by a kind are empty or -1. */
    record Event(long seq, long pid, String kind, String topic, int partition, long offset, String key, String name,
            String value, long receivedNanos) {

        @Override
        public String toString() {
            return switch (kind) {
                case "VERSION" -> seq + " VERSION " + name + "=" + value;
                case "ASSIGNED", "REVOKED", "LOST" -> seq + " " + kind + " " + topic + "-" + partition;
                default -> seq + " " + kind + " " + topic + "-" + partition + "@" + offset + " key=" + key;
            };
        }
    }

    /** First time (parent's clock) each offset's gate was opened, across every JVM in an attempt. */
    static final class Releases {

        private final Map<Long, Long> first = new LinkedHashMap<>();

        /** Recorded before the release is sent, so a closed-gate violation is judged conservatively. */
        void record(long offset) {
            recordAt(offset, System.nanoTime());
        }

        synchronized void recordAt(long offset, long nanos) {
            first.putIfAbsent(offset, nanos);
        }

        synchronized Long firstNanos(long offset) {
            return first.get(offset);
        }

        synchronized Map<Long, Long> snapshot() {
            return Map.copyOf(first);
        }
    }

    private final String name;
    private final String token;
    private final ServerSocket barrier;
    private final Process process;
    private final Releases releases;
    private final boolean autoRelease;
    private final List<Event> events = new ArrayList<>();
    private final Thread reader;
    private Socket socket;
    private OutputStream out;
    private volatile boolean stopAccepting;
    private volatile boolean killedByParent;
    private volatile String protocolError;
    private Integer unexpectedExit;

    private ChildConsumer(String name, String token, ServerSocket barrier, Process process, Releases releases,
            boolean autoRelease) {
        this.name = name;
        this.token = token;
        this.barrier = barrier;
        this.process = process;
        this.releases = releases;
        this.autoRelease = autoRelease;
        this.reader = new Thread(this::readEvents, "barrier-" + name);
        this.reader.setDaemon(true);
    }

    /**
     * Starts the fixture app in a new, empty working directory (so no {@code .env} or {@code config/} applies), with
     * only operating-system variables inherited plus the broker, topic, group, and barrier.
     */
    static ChildConsumer start(String name, Path runDir, String bootstrapServers, String topic, String group,
            Releases releases, boolean autoRelease) throws IOException {
        Path workDir = runDir.resolve(name);
        if (Files.exists(workDir)) {
            throw new IOException(workDir + " already exists; each child needs a fresh working directory");
        }
        Files.createDirectories(workDir);
        ServerSocket barrier = new ServerSocket(0, 1, InetAddress.getLoopbackAddress());
        String token = UUID.randomUUID().toString();
        ProcessBuilder builder = new ProcessBuilder(
                Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "-jar",
                Path.of(System.getProperty("ordered.fixture.jar")).toAbsolutePath().toString())
                .directory(workDir.toFile())
                .redirectErrorStream(true)
                .redirectOutput(runDir.resolve(name + ".log").toFile());
        Map<String, String> env = builder.environment();
        env.keySet().removeIf(key -> !OS_ENVIRONMENT.contains(key.toUpperCase(Locale.ROOT)));
        env.put("KAFKA_BOOTSTRAP_SERVERS", bootstrapServers);
        env.put("FIXTURE_TOPIC", topic);
        env.put("FIXTURE_GROUP", group);
        env.put("FIXTURE_BARRIER_PORT", Integer.toString(barrier.getLocalPort()));
        env.put("FIXTURE_TOKEN", token);
        ChildConsumer child;
        try {
            child = new ChildConsumer(name, token, barrier, builder.start(), releases, autoRelease);
        } catch (IOException e) {
            barrier.close();
            throw e;
        }
        child.reader.start();
        return child;
    }

    String name() {
        return name;
    }

    long pid() {
        return process.pid();
    }

    boolean alive() {
        return process.isAlive();
    }

    synchronized List<Event> events() {
        return List.copyOf(events);
    }

    /** A malformed or foreign barrier line, if any: the trace cannot be trusted. */
    String protocolError() {
        return protocolError;
    }

    /** The exit code if the child exited before the parent killed or closed it; null otherwise. */
    synchronized Integer unexpectedExit() {
        return unexpectedExit;
    }

    /** Opens {@code offset}'s gate in this child, recording the parent's time first. */
    void release(long offset) throws IOException {
        releases.record(offset);
        send("RELEASE " + offset);
    }

    private synchronized void send(String line) throws IOException {
        if (out == null) {
            throw new IOException(name + ": the child has not connected to the barrier");
        }
        out.write((line + "\n").getBytes(StandardCharsets.UTF_8));
        out.flush();
    }

    /** Waits for the first event matching {@code match}; empty on timeout or if the child exits first. */
    synchronized Optional<Event> await(Predicate<Event> match, Duration timeout) throws InterruptedException {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (true) {
            for (Event event : events) {
                if (match.test(event)) {
                    return Optional.of(event);
                }
            }
            long remaining = TimeUnit.NANOSECONDS.toMillis(deadline - System.nanoTime());
            if (remaining <= 0 || !process.isAlive()) {
                return Optional.empty();
            }
            wait(Math.min(remaining, 250));
        }
    }

    Optional<Event> awaitRecord(String kind, String topic, long offset, Duration timeout) throws InterruptedException {
        return await(e -> e.kind().equals(kind) && e.topic().equals(topic) && e.partition() == 0 && e.offset() == offset
                && e.pid() == process.pid(), timeout);
    }

    /** The child's resolved versions, once it has connected; empty if it never did within {@code timeout}. */
    Optional<Map<String, String>> awaitVersions(Duration timeout) throws InterruptedException {
        Optional<Event> last = await(e -> e.kind().equals("VERSION") && e.name().equals("java"), timeout);
        if (last.isEmpty()) {
            return Optional.empty();
        }
        Map<String, String> versions = new LinkedHashMap<>();
        for (Event event : events()) {
            if (event.kind().equals("VERSION")) {
                versions.put(event.name(), event.value());
            }
        }
        return Optional.of(versions);
    }

    /**
     * Forcibly terminates the child and returns its exit code. The fixture's own halts (71 lost barrier, 72 parent
     * gone, 73 gate timeout) are returned too, so the caller can mark the run inconclusive instead of a crash.
     */
    int kill(Duration timeout) throws InterruptedException {
        noteUnexpectedExit();
        killedByParent = true;
        process.destroyForcibly();
        if (!process.waitFor(timeout.toMillis(), TimeUnit.MILLISECONDS)) {
            throw new IllegalStateException(name + " (pid " + process.pid() + ") did not exit after being killed");
        }
        return process.exitValue();
    }

    private synchronized void noteUnexpectedExit() {
        if (!killedByParent && unexpectedExit == null && !process.isAlive()) {
            unexpectedExit = process.exitValue();
        }
    }

    private void readEvents() {
        try {
            barrier.setSoTimeout(1_000);
            while (socket == null && !stopAccepting && process.isAlive()) {
                try {
                    Socket accepted = barrier.accept();
                    synchronized (this) {
                        socket = accepted;
                        out = accepted.getOutputStream();
                    }
                } catch (SocketTimeoutException e) {
                    // Check again.
                }
            }
            Socket connected;
            synchronized (this) {
                connected = socket;
            }
            if (connected == null) {
                return;
            }
            BufferedReader in =
                    new BufferedReader(new InputStreamReader(connected.getInputStream(), StandardCharsets.UTF_8));
            // Drain to end of stream: the trace is final only after the child is gone and every line was read.
            for (String line; (line = in.readLine()) != null; ) {
                Event event = parse(line);
                synchronized (this) {
                    events.add(event);
                    notifyAll();
                }
                if (autoRelease && event.kind().equals("ENTERED")) {
                    release(event.offset());
                }
            }
        } catch (IOException e) {
            // The connection ended with the child (a reset after a forced kill); events read so far are kept.
        } catch (RuntimeException e) {
            protocolError = e.getMessage();
        } finally {
            synchronized (this) {
                notifyAll();
            }
        }
    }

    private Event parse(String line) {
        String[] p = line.split(" ");
        if (p.length < 4 || !p[0].equals(token)) {
            throw new IllegalStateException(name + ": unexpected barrier line " + line);
        }
        long seq = Long.parseLong(p[1]);
        long pid = Long.parseLong(p[2]);
        String kind = p[3];
        long now = System.nanoTime();
        return switch (kind) {
            case "VERSION" -> new Event(seq, pid, kind, "", -1, -1, "", p[4], p[5], now);
            case "ASSIGNED", "REVOKED", "LOST" ->
                    new Event(seq, pid, kind, p[4], Integer.parseInt(p[5]), -1, "", "", "", now);
            case "ENTERED", "WORK_COMPLETE", "ACKED" ->
                    new Event(seq, pid, kind, p[4], Integer.parseInt(p[5]), Long.parseLong(p[6]), p[7], "", "", now);
            default -> throw new IllegalStateException(name + ": unknown event " + line);
        };
    }

    /**
     * Reaps the child (an unreapable process stops the campaign), then drains and joins the reader, and only then
     * closes the sockets. A child that had already exited on its own is recorded as an unexpected exit.
     */
    @Override
    public void close() throws IOException {
        noteUnexpectedExit();
        stopAccepting = true;
        try {
            if (process.isAlive()) {
                killedByParent = true;
                process.destroyForcibly();
                if (!process.waitFor(30, TimeUnit.SECONDS)) {
                    throw new IllegalStateException(name + " (pid " + process.pid() + ") could not be reaped");
                }
            }
            reader.join(10_000);
            if (reader.isAlive()) {
                protocolError = "the barrier reader did not reach end of stream";
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(name + ": interrupted while closing", e);
        } finally {
            try {
                synchronized (this) {
                    if (socket != null) {
                        socket.close();
                    }
                }
            } finally {
                barrier.close();
            }
        }
    }
}
