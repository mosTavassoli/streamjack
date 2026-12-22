package io.github.mostavassoli.streamjack.crash;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketTimeoutException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

/**
 * One agent JVM launched from the fixture's fast-jar, with a loopback barrier that receives its checkpoint reports.
 * Every wait is bounded; {@link #close()} forcibly reaps the process.
 */
final class ChildAgent implements AutoCloseable {

    /** One checkpoint report: {@code PAUSED} or {@code REACHED} at a point, with the record's coordinates. */
    record Report(boolean paused, String point, String topic, int partition, long offset, long pid) {
    }

    private final String name;
    private final Path log;
    private final String token;
    private final ServerSocket barrier;
    private final Process process;
    private final List<Report> reports = new ArrayList<>();
    private Socket socket;
    private BufferedReader reader;

    private ChildAgent(String name, Path log, String token, ServerSocket barrier, Process process) {
        this.name = name;
        this.log = log;
        this.token = token;
        this.barrier = barrier;
        this.process = process;
    }

    /** Starts the fixture agent with environment overrides; {@code pauseAt} null means observe only. */
    static ChildAgent start(String name, Map<String, String> environment, String pauseAt) throws IOException {
        ServerSocket barrier = new ServerSocket(0, 1, InetAddress.getLoopbackAddress());
        String token = UUID.randomUUID().toString();
        Path logs = Path.of(System.getProperty("crash.log.dir", "target/crash-logs"));
        Files.createDirectories(logs);
        ProcessBuilder builder = new ProcessBuilder(
                Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "-jar",
                Path.of(System.getProperty("crash.fixture.jar")).toString());
        builder.redirectErrorStream(true);
        builder.redirectOutput(logs.resolve(name + ".log").toFile());
        if (!environment.containsKey("STREAMJACK_AGENT_SECURITY_MODE")) {
            throw new IllegalArgumentException("Each case must set STREAMJACK_AGENT_SECURITY_MODE explicitly");
        }
        Map<String, String> env = builder.environment();
        // Nothing the developer exported may change the child: no real model, provider credentials, or agent,
        // messaging, or Quarkus settings beyond what the case sets.
        env.keySet().removeIf(key -> key.startsWith("STREAMJACK_") || key.startsWith("MP_MESSAGING_")
                || key.startsWith("QUARKUS_") || key.startsWith("OPENAI_") || key.startsWith("OLLAMA_")
                || key.startsWith("KAFKA_"));
        env.putAll(environment);
        env.put("STREAMJACK_AGENT_MODEL", "SCRIPTED");
        env.put("STREAMJACK_CRASH_BARRIER_PORT", Integer.toString(barrier.getLocalPort()));
        env.put("STREAMJACK_CRASH_TOKEN", token);
        if (pauseAt != null) {
            env.put("STREAMJACK_CRASH_PAUSE_AT", pauseAt);
        } else {
            env.remove("STREAMJACK_CRASH_PAUSE_AT");
        }
        try {
            return new ChildAgent(name, logs.resolve(name + ".log"), token, barrier, builder.start());
        } catch (IOException e) {
            barrier.close();
            throw e;
        }
    }

    long pid() {
        return process.pid();
    }

    boolean alive() {
        return process.isAlive();
    }

    List<Report> reports() {
        return List.copyOf(reports);
    }

    /** Waits until the child's log contains every one of {@code fragments} on a single line, and returns that line. */
    String awaitLogLine(Duration timeout, String... fragments) throws IOException, InterruptedException {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (System.nanoTime() < deadline) {
            if (Files.exists(log)) {
                for (String line : Files.readAllLines(log, StandardCharsets.UTF_8)) {
                    if (java.util.Arrays.stream(fragments).allMatch(line::contains)) {
                        return line;
                    }
                }
            }
            Thread.sleep(250);
        }
        throw new AssertionError(name + ": no log line with " + java.util.Arrays.toString(fragments) + " in " + log);
    }

    /**
     * Waits until this process reports that it paused at {@code point} for exactly this record, and requires that it
     * is still alive: a pause is witnessed, not inferred from a later report or from an exit.
     */
    Report awaitPause(String point, String topic, int partition, long offset, Duration timeout) throws IOException {
        Report report = awaitReport(point, offset, timeout);
        if (!report.paused() || !report.topic().equals(topic) || report.partition() != partition
                || report.pid() != process.pid()) {
            throw new AssertionError(name + ": not a pause of this process at " + topic + "-" + partition + "@"
                    + offset + ": " + report);
        }
        if (!process.isAlive()) {
            throw new AssertionError(name + " exited with " + process.exitValue() + " while it should be paused");
        }
        return report;
    }

    /** Reads reports until one matches {@code point} at {@code offset}; fails on timeout or if the child exits. */
    Report awaitReport(String point, long offset, Duration timeout) throws IOException {
        for (Report report : reports) {
            if (report.point().equals(point) && report.offset() == offset) {
                return report;
            }
        }
        long deadline = System.nanoTime() + timeout.toNanos();
        while (true) {
            long remainingMillis = TimeUnit.NANOSECONDS.toMillis(deadline - System.nanoTime());
            if (remainingMillis <= 0) {
                throw new AssertionError(name + ": no " + point + " report for offset " + offset + " within "
                        + timeout + "; reports so far: " + reports);
            }
            Report report = next((int) Math.min(remainingMillis, 1_000));
            if (report != null && report.point().equals(point) && report.offset() == offset) {
                return report;
            }
            if (report == null && !process.isAlive()) {
                throw new AssertionError(name + " exited with " + process.exitValue() + " before " + point
                        + " at offset " + offset + "; reports: " + reports);
            }
        }
    }

    /** The next report within {@code timeoutMillis}, or null. */
    private Report next(int timeoutMillis) throws IOException {
        try {
            if (socket == null) {
                barrier.setSoTimeout(timeoutMillis);
                socket = barrier.accept();
                reader = new BufferedReader(new InputStreamReader(socket.getInputStream(), StandardCharsets.UTF_8));
            }
            socket.setSoTimeout(timeoutMillis);
            String line = reader.readLine();
            if (line == null) {
                return null;
            }
            String[] parts = line.split(" ");
            if (parts.length != 7 || !parts[0].equals(token)) {
                throw new AssertionError(name + ": unexpected barrier line " + line);
            }
            Report report = new Report(parts[1].equals("PAUSED"), parts[2], parts[3], Integer.parseInt(parts[4]),
                    Long.parseLong(parts[5]), Long.parseLong(parts[6]));
            reports.add(report);
            return report;
        } catch (SocketTimeoutException e) {
            return null;
        }
    }

    /**
     * Forcibly terminates the process, which must still be running (a fixture that halted on its own, for example
     * exit 71, 72, or 73, is a failed run, not an injected crash), and waits until it has exited.
     */
    void kill(Duration timeout) throws InterruptedException {
        if (!process.isAlive()) {
            throw new AssertionError(name + " had already exited with " + process.exitValue() + " before the kill");
        }
        process.destroyForcibly();
        if (!process.waitFor(timeout.toMillis(), TimeUnit.MILLISECONDS)) {
            throw new AssertionError(name + " did not exit after being killed");
        }
        // The fixture's own halts (71 lost barrier, 72 parent gone, 73 pause timeout) race with the kill; any of them
        // means the run is invalid, not that the injected crash happened.
        int exit = process.exitValue();
        if (exit >= 71 && exit <= 73) {
            throw new AssertionError(name + " halted itself with " + exit + " instead of being killed");
        }
    }

    @Override
    public void close() throws IOException {
        try {
            if (process.isAlive()) {
                process.destroyForcibly();
                boolean exited;
                try {
                    exited = process.waitFor(30, TimeUnit.SECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    exited = false;
                }
                if (!exited) {
                    throw new IllegalStateException(name + " (pid " + process.pid() + ") could not be reaped");
                }
            }
        } finally {
            try {
                if (socket != null) {
                    socket.close();
                }
            } finally {
                barrier.close();
            }
        }
    }
}
