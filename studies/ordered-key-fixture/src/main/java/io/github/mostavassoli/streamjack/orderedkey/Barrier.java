package io.github.mostavassoli.streamjack.orderedkey;

import jakarta.enterprise.context.ApplicationScoped;
import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

/**
 * The child's side of the test barrier. Every event is numbered and written under one lock, so the sequence number is
 * this JVM's own event order. Releases arrive on a separate reader thread and open per-offset gates; only the worker
 * handling an offset waits at its gate.
 *
 * <p>Environment: {@code FIXTURE_BARRIER_PORT} (the parent's loopback port) and {@code FIXTURE_TOKEN}. Without a port,
 * every gate is open and events are dropped. If the parent disconnects, or a gate stays closed for
 * {@code FIXTURE_GATE_TIMEOUT_SECONDS} (default 600), the JVM halts: a failed run, never an unobserved continuation.
 */
@ApplicationScoped
public class Barrier {

    private final String token = System.getenv().getOrDefault("FIXTURE_TOKEN", "none");
    private final String port = System.getenv("FIXTURE_BARRIER_PORT");
    private final long gateTimeoutSeconds =
            Long.parseLong(System.getenv().getOrDefault("FIXTURE_GATE_TIMEOUT_SECONDS", "600"));
    private final Map<Long, CountDownLatch> gates = new ConcurrentHashMap<>();
    private final long pid = ProcessHandle.current().pid();
    private Socket socket;
    private OutputStream out;
    private long sequence;

    /** Reports one record event: ENTERED, WORK_COMPLETE or ACKED. */
    public void record(String kind, String topic, int partition, long offset, String key) {
        send(kind + " " + topic + " " + partition + " " + offset + " " + key);
    }

    /** Reports a partition assignment change: ASSIGNED, REVOKED or LOST. */
    public void partition(String kind, String topic, int partition) {
        send(kind + " " + topic + " " + partition);
    }

    /** Blocks the calling worker until the parent releases {@code offset}. */
    public void awaitRelease(long offset) throws InterruptedException {
        if (port == null) {
            return;
        }
        if (!gate(offset).await(gateTimeoutSeconds, TimeUnit.SECONDS)) {
            Runtime.getRuntime().halt(73);
        }
    }

    private CountDownLatch gate(long offset) {
        return gates.computeIfAbsent(offset, ignored -> new CountDownLatch(1));
    }

    private synchronized void send(String event) {
        if (port == null) {
            return;
        }
        try {
            if (socket == null) {
                connect();
            }
            sequence++;
            out.write((token + " " + sequence + " " + pid + " " + event + "\n").getBytes(StandardCharsets.UTF_8));
            out.flush();
        } catch (IOException e) {
            // Without the parent the evidence is lost; do not continue unobserved.
            Runtime.getRuntime().halt(71);
        }
    }

    /** Must hold this object's lock. Reports the resolved versions first, then starts the release reader. */
    private void connect() throws IOException {
        socket = new Socket(InetAddress.getLoopbackAddress(), Integer.parseInt(port));
        out = socket.getOutputStream();
        for (Map.Entry<String, String> version : Versions.resolved().entrySet()) {
            sequence++;
            out.write((token + " " + sequence + " " + pid + " VERSION " + version.getKey() + " " + version.getValue()
                    + "\n").getBytes(StandardCharsets.UTF_8));
        }
        out.flush();
        BufferedReader in = new BufferedReader(new InputStreamReader(socket.getInputStream(), StandardCharsets.UTF_8));
        Thread reader = new Thread(() -> readReleases(in), "fixture-release-reader");
        reader.setDaemon(true);
        reader.start();
    }

    private void readReleases(BufferedReader in) {
        try {
            for (String line; (line = in.readLine()) != null; ) {
                String[] parts = line.split(" ");
                if (parts.length == 2 && parts[0].equals("RELEASE")) {
                    gate(Long.parseLong(parts[1])).countDown();
                }
            }
        } catch (IOException | RuntimeException e) {
            // Fall through to halt.
        }
        Runtime.getRuntime().halt(72);
    }
}
