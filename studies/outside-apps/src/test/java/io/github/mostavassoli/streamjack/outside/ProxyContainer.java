package io.github.mostavassoli.streamjack.outside;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/** The driver's side of {@link CommitProxy}, which runs in its own container for one run. */
final class ProxyContainer implements AutoCloseable {
    static final String ADDRESS = "proxy:9092";

    record Entry(String topic, int partition, long offset, short error) {
    }

    record Commit(String group, List<Entry> entries) {
    }

    /** {@code inFlight}: commits that had already passed the proxy without an answer. */
    record Hit(Commit commit, int inFlight) {
    }

    private final Process process;
    private final CompletableFuture<Void> ready = new CompletableFuture<>();
    private final List<Commit> commits = new ArrayList<>();
    private final List<String> problems = new ArrayList<>();
    private volatile boolean closing;

    /** {@code onHit} runs while the proxy holds all traffic. The proxy goes on when it returns. */
    ProxyContainer(String network, Map<String, String> topicIds, List<String> target, Path log, Consumer<Hit> onHit)
            throws IOException {
        String topics = topicIds.entrySet().stream().map(entry -> entry.getKey() + "=" + entry.getValue())
                .collect(Collectors.joining(","));
        var args = Stream.concat(Stream.of("9092", "kafka", "9092", topics), target.stream()).toList();
        var command = Stream.concat(Stream.of("docker"), Arrays.stream(Docker.lockedDown("run",
                List.of("--interactive", "--rm", "--network", network, "--network-alias", "proxy", "--memory", "512m"),
                Docker.tool(CommitProxy.class, args)))).toList();
        process = new ProcessBuilder(command).redirectError(log.toFile()).start();
        Thread.ofVirtual().start(() -> read(onHit));
    }

    void awaitReady() throws Exception {
        ready.get(60, TimeUnit.SECONDS);
    }

    synchronized List<Commit> commits() {
        return List.copyOf(commits);
    }

    synchronized List<String> problems() {
        return List.copyOf(problems);
    }

    private void read(Consumer<Hit> onHit) {
        try (var lines = new BufferedReader(new InputStreamReader(process.getInputStream(), StandardCharsets.UTF_8))) {
            for (String line = lines.readLine(); line != null; line = lines.readLine()) {
                var fields = line.split("\t");
                switch (fields[0]) {
                    case "READY" -> ready.complete(null);
                    case "COMMIT" -> {
                        synchronized (this) {
                            commits.add(new Commit(fields[1], entries(fields, 2)));
                        }
                    }
                    case "HIT" -> {
                        onHit.accept(new Hit(new Commit(fields[1], entries(fields, 3)), Integer.parseInt(fields[2])));
                        process.getOutputStream().write("release\n".getBytes(StandardCharsets.UTF_8));
                        process.getOutputStream().flush();
                    }
                    default -> problem(line);
                }
            }
        } catch (IOException | RuntimeException failed) {
            problem("driver: " + failed);
        }
        if (!closing) {
            problem("proxy ended");
        }
        ready.completeExceptionally(new IOException("Proxy ended before it was ready"));
    }

    private synchronized void problem(String text) {
        if (!closing) {
            problems.add(text);
        }
    }

    private static List<Entry> entries(String[] fields, int from) {
        var entries = new ArrayList<Entry>();
        for (int i = from; i < fields.length; i += 4) {
            entries.add(new Entry(fields[i], Integer.parseInt(fields[i + 1]), Long.parseLong(fields[i + 2]),
                    Short.parseShort(fields[i + 3])));
        }
        return entries;
    }

    @Override
    public void close() throws IOException {
        closing = true;
        // The proxy exits at the end of its input, and --rm removes the container.
        process.getOutputStream().close();
        Docker.waitFor(process, Duration.ofSeconds(20));
    }
}
