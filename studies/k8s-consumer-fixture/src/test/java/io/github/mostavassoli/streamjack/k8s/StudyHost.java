package io.github.mostavassoli.streamjack.k8s;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

final class StudyHost {
    static final String KIND = "v0.33.0";
    static final String K8S = "v1.37.0";
    static final String STRIMZI = "1.3.1";
    static final String NODE = "kindest/node:" + K8S
            + "@sha256:a1ed56cfb0e7b93589bdf97c8cd566405a265939e3620fc4f5de89adff580ae5";
    static final String OPERATOR = "quay.io/strimzi/operator:" + STRIMZI;
    static final String OPERATOR_DIGEST = "sha256:55460ee268f7c7108badb50421fcb215cadd2182406c288c4a939744107a7926";
    static final String STRIMZI_MANIFEST_SHA = "557c1452cbf58f80714858b25203cb644de5b15edb1e9adf6bf7fcf8b22a1931";
    static final String NS = "myproject";
    static final HttpClient HTTP = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(10))
            .followRedirects(HttpClient.Redirect.NORMAL).build();

    record Command(int code, String output) {
        String check() {
            if (code != 0) {
                throw new IllegalStateException(output);
            }
            return output;
        }
    }

    static class Stream implements AutoCloseable {
        private final Process process;
        private final Thread copier;
        private final List<Line> lines = new ArrayList<>();

        record Line(long seenNanos, String text) {}

        Stream(Path file, String... command) throws IOException {
            process = start(command);
            copier = Thread.ofVirtual().start(() -> {
                try (var reader = new BufferedReader(new InputStreamReader(process.getInputStream(), StandardCharsets.UTF_8));
                     var writer = Files.newBufferedWriter(file)) {
                    for (String line; (line = reader.readLine()) != null;) {
                        long seen = System.nanoTime();
                        // Keep only lab markers / container shutdown records in memory; persist the entire stream.
                        if (line.contains(" STUDY ") || line.contains("Forwarding from ") ||
                                line.contains("Stop container ") || line.contains("Kill container ") ||
                                line.contains("with a grace period") || lines.isEmpty()) {
                            synchronized (lines) {
                                lines.add(new Line(seen, line));
                            }
                        }
                        writer.write(line);
                        writer.newLine();
                        writer.flush();
                    }
                } catch (IOException e) {
                    if (process.isAlive()) {
                        System.err.println("Capture interrupted: " + file + ": " + e);
                    }
                }
            });
        }

        List<Line> lines() {
            synchronized (lines) {
                return List.copyOf(lines);
            }
        }

        boolean alive() {
            return process.isAlive();
        }

        @Override public void close() {
            process.destroy();
            try {
                if (!process.waitFor(3, TimeUnit.SECONDS)) {
                    process.destroyForcibly();
                }
                copier.join(Duration.ofSeconds(5));
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }

    static Process start(String... command) throws IOException {
        var builder = new ProcessBuilder(command).redirectErrorStream(true);
        builder.environment().put("KIND_EXPERIMENTAL_PROVIDER", "docker");
        return builder.start();
    }

    static Command run(Duration timeout, String... command) throws Exception {
        var result = new java.util.concurrent.CompletableFuture<byte[]>();
        var process = start(command);
        Thread.ofVirtual().start(() -> {
            try (var stream = process.getInputStream()) {
                result.complete(stream.readAllBytes());
            } catch (IOException e) {
                result.completeExceptionally(e);
            }
        });
        if (!process.waitFor(timeout.toMillis(), TimeUnit.MILLISECONDS)) {
            process.destroyForcibly();
            throw new IllegalStateException("Command timeout: " + List.of(command));
        }
        String output = new String(result.get(5, TimeUnit.SECONDS), StandardCharsets.UTF_8);
        if (process.exitValue() != 0) {
            output = List.of(command) + " (exit " + process.exitValue() + ")\n" + output;
        }
        return new Command(process.exitValue(), output);
    }

    static Command run(String... command) throws Exception {
        return run(Duration.ofSeconds(30), command);
    }

    static String[] args(List<String> prefix, String... tail) {
        var command = new ArrayList<>(prefix);
        command.addAll(List.of(tail));
        return command.toArray(String[]::new);
    }

    static Path download(URI uri, Path path, String sha) throws Exception {
        if (!Files.isRegularFile(path) || !digest(path).equals(sha)) {
            Files.createDirectories(path.getParent());
            var temporary = path.resolveSibling(path.getFileName() + ".download");
            try {
                var response = HTTP.send(HttpRequest.newBuilder(uri).timeout(Duration.ofMinutes(3)).build(),
                        HttpResponse.BodyHandlers.ofFile(temporary));
                if (response.statusCode() != 200 || !digest(temporary).equals(sha)) {
                    throw new IllegalStateException("Download or SHA-256 verification failed: " + uri);
                }
                Files.move(temporary, path, java.nio.file.StandardCopyOption.REPLACE_EXISTING);
            } finally {
                Files.deleteIfExists(temporary);
            }
        }
        return path;
    }

    static String digest(Path file) throws Exception {
        return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(Files.readAllBytes(file)));
    }

    static String tool(Path tools, String tool) throws Exception {
        var osName = System.getProperty("os.name").toLowerCase(Locale.ROOT);
        String os = osName.contains("win") ? "windows" : osName.contains("mac") ? "darwin" : "linux";
        String arch = switch (System.getProperty("os.arch")) {
            case "amd64", "x86_64" -> "amd64";
            case "aarch64", "arm64" -> "arm64";
            default -> throw new IllegalStateException("No binaries for " + System.getProperty("os.arch"));
        };
        boolean kind = tool.equals("kind");
        String pin = kind ? KIND : K8S;
        String name = kind ? "kind-" + os + "-" + arch : "kubectl";
        String ext = os.equals("windows") ? ".exe" : "";
        var path = tools.resolve(tool + ext);
        if (hasVersion(path.toString(), kind, pin)) {
            return path.toString();
        }
        if (hasVersion(tool, kind, pin)) {
            return tool;
        }
        // kind's Windows download uses no .exe suffix; its project-local executable does.
        String base = kind ? "https://github.com/kubernetes-sigs/kind/releases/download/" + pin + "/" + name
                : "https://dl.k8s.io/release/" + pin + "/bin/" + os + "/" + arch + "/" + name + ext;
        var checksum = HTTP.send(HttpRequest.newBuilder(URI.create(base + (kind ? ".sha256sum" : ".sha256")))
                .timeout(Duration.ofSeconds(30)).build(), HttpResponse.BodyHandlers.ofString());
        String sha = checksum.body().strip().split("\\s+")[0];
        if (checksum.statusCode() != 200 || !sha.matches("[0-9a-f]{64}")) {
            throw new IllegalStateException("No published SHA-256 for " + base);
        }
        download(URI.create(base), path, sha);
        if (!os.equals("windows") && !path.toFile().setExecutable(true)) {
            throw new IllegalStateException("Could not make executable: " + path);
        }
        if (!hasVersion(path.toString(), kind, pin)) {
            throw new IllegalStateException("Wrong executable version: " + path);
        }
        return path.toString();
    }

    private static boolean hasVersion(String tool, boolean kind, String pin) throws Exception {
        Command version;
        try {
            version = kind ? run(tool, "version") : run(tool, "version", "--client", "-o", "json");
        } catch (IOException e) {
            return false;
        }
        if (version.code != 0) {
            return false;
        }
        return kind ? version.output.startsWith("kind " + pin + " ")
                : StudyData.JSON.readTree(version.output).at("/clientVersion/gitVersion").asText().equals(pin);
    }

    static final class WaitTimeout extends IllegalStateException {
        private static final long serialVersionUID = 1L;

        WaitTimeout(String waitingFor) {
            super("Timed out waiting for " + waitingFor);
        }
    }

    static <T> T until(long deadline, String waitingFor, Supplier<T> probe) throws InterruptedException {
        while (System.nanoTime() < deadline) {
            T value = probe.get();
            if (value != null && System.nanoTime() <= deadline) {
                return value;
            }
            Thread.sleep(150);
        }
        throw new WaitTimeout(waitingFor);
    }

    static long deadline(int seconds) {
        return System.nanoTime() + Duration.ofSeconds(seconds).toNanos();
    }

    static <T> T unchecked(java.util.concurrent.Callable<T> operation) {
        try {
            return operation.call();
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    private StudyHost() {}
}
