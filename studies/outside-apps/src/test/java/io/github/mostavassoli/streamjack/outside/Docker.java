package io.github.mostavassoli.streamjack.outside;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;

/** The Docker command line. Everything we create has {@link #LABEL}, so that leftovers can be found and removed. */
final class Docker {
    static final String LABEL = "streamjack.outside-apps=true";
    static final String TOOLS = "streamjack-outside-tools:local";
    private static final String JRE =
            "eclipse-temurin:21-jre@sha256:d77e090ae1f6970c047b443c6f0a6c1358b0426d44432bb5a7753408cd43de0d";
    /** For code we did not write, and for our own next to it: no extra rights, and limited memory and processes. */
    private static final List<String> LOCKED_DOWN = List.of("--label", LABEL, "--cap-drop", "ALL", "--security-opt",
            "no-new-privileges", "--pids-limit", "1024", "--restart", "no");

    private Docker() {
    }

    static String run(String... args) throws IOException {
        var command = new ArrayList<>(List.of("docker"));
        command.addAll(Arrays.asList(args));
        var output = Files.createTempFile("outside-docker", ".txt");
        try {
            var process = new ProcessBuilder(command).redirectErrorStream(true).redirectOutput(output.toFile()).start();
            waitFor(process, Duration.ofMinutes(30));
            String text = Files.readString(output, StandardCharsets.UTF_8).strip();
            if (process.exitValue() != 0) {
                throw new IOException("Failed: " + command + "\n" + text);
            }
            return text;
        } finally {
            Files.deleteIfExists(output);
        }
    }

    /** Arguments of {@code docker create} or {@code docker run}, without any mount or published port. */
    static String[] lockedDown(String verb, List<String> options, List<String> imageAndCommand) {
        return Stream.of(List.of(verb), LOCKED_DOWN, options, imageAndCommand).flatMap(List::stream)
                .toArray(String[]::new);
    }

    static List<String> tool(Class<?> main, List<String> args) {
        return Stream.concat(Stream.of(TOOLS, "java", "-cp", "/app/*", main.getName()), args.stream()).toList();
    }

    static void buildTools(Path target) throws IOException {
        var context = Files.createDirectories(target.resolve("tools-image"));
        try (var old = Files.list(context)) {
            for (var file : old.toList()) {
                Files.delete(file);
            }
        }
        try (var libraries = Files.list(target.resolve("lib")); var jars = Files.list(target)) {
            for (var file : Stream.concat(libraries, jars.filter(jar -> jar.toString().endsWith(".jar"))).toList()) {
                Files.copy(file, context.resolve(file.getFileName()));
            }
        }
        Files.writeString(context.resolve("Dockerfile"), "FROM " + JRE + "\nCOPY *.jar /app/\nUSER 1000\n");
        run("build", "--quiet", "--label", LABEL, "--tag", TOOLS, context.toString());
    }

    static String appImage(String app) {
        return "streamjack-outside-" + app + ":local";
    }

    static String appImage(String app, String target) {
        return "streamjack-outside-" + app + "-" + target + ":local";
    }

    /** Builds from our Dockerfile, which downloads one exact commit. The build sees only that small folder. */
    static void buildApp(Path apps, App app) throws IOException {
        String folder = apps.resolve(app.name()).toString();
        if (app.imageTargets().isEmpty()) {
            run("build", "--quiet", "--label", LABEL, "--tag", appImage(app.name()), folder);
        }
        for (String target : app.imageTargets()) {
            run("build", "--quiet", "--label", LABEL, "--target", target, "--tag", appImage(app.name(), target),
                    folder);
        }
    }

    static void copyInto(String container, String path, String content) throws IOException {
        var file = Files.createTempFile("outside-copy", ".txt");
        try {
            Files.writeString(file, content);
            // docker cp keeps the mode. On Linux and macOS a temporary file is private, and the app is another user.
            if (!file.toFile().setReadable(true, false)) {
                throw new IOException("Could not make " + file + " readable");
            }
            run("cp", file.toString(), container + ":" + path);
        } finally {
            Files.deleteIfExists(file);
        }
    }

    static void removeLeftovers() throws IOException {
        for (String container : run("ps", "--all", "--quiet", "--filter", "label=" + LABEL).lines().toList()) {
            run("rm", "--force", "--volumes", container);
        }
        for (String network : run("network", "ls", "--quiet", "--filter", "label=" + LABEL).lines().toList()) {
            run("network", "rm", network);
        }
    }

    static boolean running(String container) throws IOException {
        return run("inspect", "--format", "{{.State.Running}}", container).equals("true");
    }

    static int exitCode(String container) throws IOException {
        return Integer.parseInt(run("inspect", "--format", "{{.State.ExitCode}}", container));
    }

    static void saveLogs(String container, Path file) throws IOException {
        waitFor(new ProcessBuilder("docker", "logs", container).redirectErrorStream(true)
                .redirectOutput(file.toFile()).start(), Duration.ofMinutes(1));
    }

    static void waitFor(Process process, Duration limit) throws IOException {
        try {
            if (process.waitFor(limit.toMillis(), TimeUnit.MILLISECONDS)) {
                return;
            }
        } catch (InterruptedException stopped) {
            Thread.currentThread().interrupt();
        }
        process.destroyForcibly();
        throw new IOException("Did not end in time: " + process.info());
    }
}
