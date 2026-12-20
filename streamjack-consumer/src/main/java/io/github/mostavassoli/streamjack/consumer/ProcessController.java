package io.github.mostavassoli.streamjack.consumer;

import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;

/** Owns only the directly launched foreground app and any stop-command subprocess. */
final class ProcessController implements AutoCloseable {
    private final ConsumerConfig.Stop settings;
    private final Launcher launcher;
    private final Launcher commandLauncher;
    private final MonotonicClock clock;
    private final Thread shutdown;
    private final List<ProcessHandle> apps = new ArrayList<>();
    private Child app;
    private Child command;
    private boolean closed;

    ProcessController(ConsumerConfig.Stop settings, Launcher launcher, MonotonicClock clock) {
        this(settings, launcher, launcher, clock);
    }

    /** {@code launcher} starts the app; {@code commandLauncher} starts the stop command, so its output stays apart. */
    ProcessController(ConsumerConfig.Stop settings, Launcher launcher, Launcher commandLauncher, MonotonicClock clock) {
        this.settings = settings;
        this.launcher = launcher;
        this.commandLauncher = commandLauncher;
        this.clock = clock;
        shutdown = new Thread(this::cleanupOnShutdown, "consumer-test-cleanup");
        Runtime.getRuntime().addShutdownHook(shutdown);
    }

    synchronized Child start(List<String> argv) throws IOException {
        if (closed || app != null || command != null) {
            throw new IllegalStateException("Cannot launch with a closed controller or a previous app still tracked");
        }
        app = launcher.start(argv);
        var handle = app.handle();
        if (handle != null) {
            apps.add(handle);
        }
        return app;
    }

    synchronized StopResult stop() {
        boolean wasAlive = app != null && app.alive();
        boolean targetConfirmed = app != null && settings.command().isEmpty();
        var issues = new ArrayList<String>();
        try {
            if (command == null && app != null && !settings.command().isEmpty()) {
                targetConfirmed = runStopCommand(issues);
            }
        } finally {
            try {
                if (command != null) {
                    if (forceAndWait(command)) {
                        command = null;
                    } else {
                        issues.add("Stop command did not exit after force stop");
                    }
                }
            } finally {
                if (app != null) {
                    if (forceAndWait(app)) {
                        app = null;
                    } else {
                        issues.add("Foreground app did not exit after force stop");
                    }
                }
            }
        }
        boolean directProcessesGone = app == null && command == null;
        return new StopResult(wasAlive, directProcessesGone, targetConfirmed && directProcessesGone, List.copyOf(issues));
    }

    private boolean runStopCommand(List<String> issues) {
        long start = clock.now();
        long budget = settings.timeout().toNanos();
        try {
            command = commandLauncher.start(settings.command());
            if (!command.await(Math.max(0, budget - (clock.now() - start)))) {
                issues.add("Stop command timed out; forcing the foreground app");
            } else if (command.exitCode() != 0) {
                issues.add("Stop command exited with code " + command.exitCode() + "; forcing the foreground app");
            } else if (!app.await(Math.max(0, budget - (clock.now() - start)))) {
                issues.add("Stop command returned but the foreground app did not exit; forcing it");
            } else {
                return true;
            }
        } catch (IOException failed) {
            issues.add("Could not launch stop command; forcing the foreground app");
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            issues.add("Interrupted while running stop command; forcing the foreground app");
        }
        return false;
    }

    /** Clean up even when this thread was interrupted, without extending the wait on each interrupt. */
    private boolean forceAndWait(Child child) {
        if (!child.alive()) {
            return true;
        }
        child.force();
        long start = clock.now();
        long budget = settings.timeout().toNanos();
        boolean interrupted = Thread.interrupted();
        try {
            do {
                try {
                    return child.await(Math.max(0, budget - (clock.now() - start)));
                } catch (InterruptedException signal) {
                    interrupted = true;
                }
            } while (clock.now() - start < budget);
            return !child.alive();
        } finally {
            if (interrupted) {
                Thread.currentThread().interrupt();
            }
        }
    }

    synchronized List<ProcessHandle> apps() {
        return List.copyOf(apps);
    }

    private synchronized StopResult cleanup() {
        closed = true;
        return stop();
    }

    private void cleanupOnShutdown() {
        var result = cleanup();
        result.issues().forEach(System.err::println);
    }

    @Override
    public void close() {
        var result = cleanup();
        result.issues().forEach(System.err::println);
        if (!result.directProcessesGone()) {
            // Leave the hook registered for one more cleanup attempt at JVM shutdown.
            throw new IllegalStateException("Could not clean up the foreground app");
        }
        try {
            Runtime.getRuntime().removeShutdownHook(shutdown);
        } catch (IllegalStateException shuttingDown) {
            // The hook acquires the same lock, so it cannot race a launch or a stop.
        }
    }

    static Child launch(List<String> argv) throws IOException {
        return launch(argv, null);
    }

    /** Appends the app's stdout and stderr to {@code log}; discards them when {@code log} is null. */
    static Child launch(List<String> argv, java.nio.file.Path log) throws IOException {
        return launch(argv, log, java.util.Map.of());
    }

    static Child launch(List<String> argv, java.nio.file.Path log, java.util.Map<String, String> environment) throws IOException {
        var builder = new ProcessBuilder(argv);
        builder.environment().putAll(environment);
        if (log == null) {
            builder.redirectOutput(ProcessBuilder.Redirect.DISCARD).redirectError(ProcessBuilder.Redirect.DISCARD);
        } else {
            builder.redirectErrorStream(true).redirectOutput(ProcessBuilder.Redirect.appendTo(log.toFile()));
        }
        var process = builder.start();
        return new Child() {
            @Override
            public boolean alive() {
                return process.isAlive();
            }

            @Override
            public boolean await(long nanos) throws InterruptedException {
                return process.waitFor(nanos, TimeUnit.NANOSECONDS);
            }

            @Override
            public void force() {
                process.destroyForcibly();
            }

            @Override
            public int exitCode() {
                return process.exitValue();
            }

            @Override
            public ProcessHandle handle() {
                return process.toHandle();
            }
        };
    }

    @FunctionalInterface
    interface Launcher {
        Child start(List<String> argv) throws IOException;
    }

    interface Child {
        boolean alive();

        boolean await(long nanos) throws InterruptedException;

        void force();

        int exitCode();

        default ProcessHandle handle() {
            return null;
        }
    }

    record StopResult(boolean wasAlive, boolean directProcessesGone, boolean targetShutdownConfirmed, List<String> issues) {
    }
}
