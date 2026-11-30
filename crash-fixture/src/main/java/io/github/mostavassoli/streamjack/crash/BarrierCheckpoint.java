package io.github.mostavassoli.streamjack.crash;

import io.github.mostavassoli.streamjack.sample.action.FollowUpCheckpoint;
import jakarta.enterprise.context.ApplicationScoped;
import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.Socket;
import java.nio.charset.StandardCharsets;

/**
 * Reports every checkpoint to the parent test over a loopback socket and, at the configured point, stops for good.
 *
 * <p>Environment: {@code STREAMJACK_CRASH_BARRIER_PORT} (the parent's loopback port), {@code STREAMJACK_CRASH_TOKEN}
 * (identifies this launch), and optionally {@code STREAMJACK_CRASH_PAUSE_AT} ({@code AFTER_INSERT},
 * {@code AFTER_CREATED}, or {@code AFTER_AUDITED_FOLLOW_UP}). A paused process never returns to processing: it waits to
 * be killed, and if the parent disconnects it halts the JVM rather than continue.
 */
@ApplicationScoped
public class BarrierCheckpoint implements FollowUpCheckpoint {

    private final String token = System.getenv().getOrDefault("STREAMJACK_CRASH_TOKEN", "none");
    private final String pauseAt = System.getenv().getOrDefault("STREAMJACK_CRASH_PAUSE_AT", "");
    private final String port = System.getenv("STREAMJACK_CRASH_BARRIER_PORT");
    private Socket socket;
    private boolean paused;

    @Override
    public void delivered(Delivery delivery) {
        reach("DELIVERED", delivery);
    }

    @Override
    public void afterInsert(Delivery delivery) {
        reach("AFTER_INSERT", delivery);
    }

    @Override
    public void afterCreated(Delivery delivery) {
        reach("AFTER_CREATED", delivery);
    }

    @Override
    public void afterAuditedFollowUp(Delivery delivery) {
        reach("AFTER_AUDITED_FOLLOW_UP", delivery);
    }

    private void reach(String point, Delivery delivery) {
        if (port == null) {
            return;
        }
        boolean pauseHere;
        synchronized (this) {
            pauseHere = !paused && point.equals(pauseAt);
            paused |= pauseHere;
            send((pauseHere ? "PAUSED " : "REACHED ") + point + " " + delivery.topic() + " " + delivery.partition()
                    + " " + delivery.offset() + " " + ProcessHandle.current().pid());
        }
        if (pauseHere) {
            waitForever();
        }
    }

    private void send(String line) {
        try {
            if (socket == null) {
                socket = new Socket(InetAddress.getLoopbackAddress(), Integer.parseInt(port));
            }
            OutputStream out = socket.getOutputStream();
            out.write((token + " " + line + "\n").getBytes(StandardCharsets.UTF_8));
            out.flush();
        } catch (IOException e) {
            // Without the parent the evidence is lost; do not continue unobserved.
            Runtime.getRuntime().halt(71);
        }
    }

    /**
     * Blocks until the parent kills this process. A closed or broken connection, or a parent that never acts within
     * {@code STREAMJACK_CRASH_PAUSE_TIMEOUT_SECONDS} (default 300), halts the JVM; it never resumes processing.
     */
    private void waitForever() {
        try {
            socket.setSoTimeout(1000 * Integer.parseInt(
                    System.getenv().getOrDefault("STREAMJACK_CRASH_PAUSE_TIMEOUT_SECONDS", "300")));
            BufferedReader in = new BufferedReader(
                    new InputStreamReader(socket.getInputStream(), StandardCharsets.UTF_8));
            while (in.readLine() != null) {
                // The parent never sends anything that resumes processing.
            }
        } catch (java.net.SocketTimeoutException e) {
            Runtime.getRuntime().halt(73);
        } catch (IOException e) {
            // Fall through to halt.
        }
        Runtime.getRuntime().halt(72);
    }
}
