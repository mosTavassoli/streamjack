package io.github.mostavassoli.streamjack.orderedkey;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.github.dockerjava.api.model.ExposedPort;
import com.github.dockerjava.api.model.Ports;
import io.github.mostavassoli.streamjack.orderedkey.ChildConsumer.Event;
import io.github.mostavassoli.streamjack.orderedkey.OffsetMonitor.Observation;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;

/**
 * Cases R and C of studies/ordered-key-fixture/ordered-key-crash-plan.md. Each attempt gets its own topic (one partition) and consumer group;
 * its evidence is finalized (children reaped, readers drained, monitor stopped) before {@link Classifier} applies the
 * plan's verdict rules, and every attempt is written as JSON with the parent-clock times needed to re-check it.
 *
 * <p>{@code -Dordered.attempts=N} runs N scheduled attempts per case (default 1) and {@code -Dordered.campaign=NAME}
 * labels them (default {@code verify}). In the default mode every attempt must pass. A named campaign refuses to
 * overwrite an earlier one, records inconclusive attempts instead of replacing them, fails only on a lead, and states in
 * its summary whether the registered target was met.
 */
@Testcontainers(disabledWithoutDocker = true)
class OrderedKeyCrashIT {

    private static final Duration STARTUP = Duration.ofSeconds(120);
    private static final Duration STEP = Duration.ofSeconds(30);
    /** R1: a fresh observation of next offset 1, started after ACKED 0 and completed within this budget. */
    private static final Duration R1_WAIT = Duration.ofSeconds(30);
    /** C1: how long offset 3 is given to (wrongly) enter while 1 is held, after the gap commit was observed. */
    private static final Duration C1_WINDOW = Duration.ofSeconds(2);
    private static final String TARGET = ">=9 PASS, 0 LEAD, <=1 INCONCLUSIVE in 10 scheduled attempts";

    private static final int ATTEMPTS = Integer.getInteger("ordered.attempts", 1);
    private static final String CAMPAIGN = System.getProperty("ordered.campaign", "verify");
    private static final ObjectMapper JSON = new ObjectMapper().enable(SerializationFeature.INDENT_OUTPUT);

    @Container
    private static final KafkaContainer KAFKA = new KafkaContainer("apache/kafka:4.2.1")
            // The listener is unauthenticated, so publish it on loopback only.
            .withCreateContainerCmdModifier(command -> {
                Ports ports = new Ports();
                ports.bind(ExposedPort.tcp(9092), Ports.Binding.bindIp("127.0.0.1"));
                command.getHostConfig().withPortBindings(ports);
            });

    @Test
    void caseRRestartWithAnOpenGap() throws Exception {
        campaign("R", List.of("P", "A", "B"), this::restart);
    }

    @Test
    void caseCNoCrashControlForSameKeyOrder() throws Exception {
        campaign("C", List.of("P", "A", "B", "A"), this::control);
    }

    // ---------------------------------------------------------------------------------------------------------------
    // Campaign

    @FunctionalInterface
    private interface Body {
        void run(Attempt attempt) throws Exception;
    }

    /** A wrong stack or setup is a stop, not a measured attempt. */
    private static final class SetupStop extends RuntimeException {
        private static final long serialVersionUID = 1L;

        SetupStop(String message) {
            super(message);
        }
    }

    /** Ends an attempt early as inconclusive, with the reason. */
    private static final class Inconclusive extends Exception {
        private static final long serialVersionUID = 1L;

        Inconclusive(String message) {
            super(message);
        }
    }

    private void campaign(String caseId, List<String> keys, Body body) throws Exception {
        if (ATTEMPTS < 1) {
            throw new SetupStop("ordered.attempts must be at least 1, was " + ATTEMPTS);
        }
        if (Runtime.version().feature() != 21) {
            throw new SetupStop("the registered stack uses Java 21; this JVM is " + Runtime.version());
        }
        Path base = Path.of(System.getProperty("ordered.work.dir", "target/ordered-key"), CAMPAIGN, platform());
        // An ordinary verification gets a fresh directory per invocation, so `mvn verify` can be repeated without
        // clean; a named campaign keeps one directory and refuses to overwrite it.
        Path dir = CAMPAIGN.equals("verify") ? base.resolve("run-" + System.currentTimeMillis() + "-" + caseId) : base;
        if (!CAMPAIGN.equals("verify") && Files.isDirectory(dir)) {
            try (Stream<Path> existing = Files.list(dir)) {
                if (existing.anyMatch(p -> p.getFileName().toString().startsWith(caseId + "-")
                        || p.getFileName().toString().equals("summary-" + caseId + ".json"))) {
                    throw new SetupStop("campaign " + CAMPAIGN + " already has case " + caseId + " evidence in " + dir
                            + "; use a new campaign name");
                }
            }
        }
        Files.createDirectories(dir);
        List<String> outcomes = new ArrayList<>();
        for (int index = 1; index <= ATTEMPTS; index++) {
            Attempt attempt = new Attempt(caseId, index, keys, dir);
            try {
                attempt.produce();
                body.run(attempt);
            } catch (Inconclusive e) {
                attempt.runInconclusive.add(e.getMessage());
            } catch (SetupStop e) {
                attempt.close();
                throw e;
            } catch (Exception | AssertionError e) {
                attempt.runInconclusive.add("harness error: " + e);
            } finally {
                attempt.close();
            }
            String outcome = attempt.finish();
            outcomes.add(outcome);
            System.out.printf("ordered-key %s %s case %s attempt %02d: %s %s%n", CAMPAIGN, platform(), caseId, index,
                    outcome, attempt.result.leads().isEmpty() ? attempt.result.inconclusive() : attempt.result.leads());
        }
        long pass = outcomes.stream().filter("PASS"::equals).count();
        long lead = outcomes.stream().filter("LEAD"::equals).count();
        long inconclusive = outcomes.stream().filter("INCONCLUSIVE"::equals).count();
        Map<String, Object> summary = new LinkedHashMap<>();
        summary.put("campaign", CAMPAIGN);
        summary.put("platform", platform());
        summary.put("case", caseId);
        summary.put("attempts", outcomes.size());
        summary.put("pass", pass);
        summary.put("lead", lead);
        summary.put("inconclusive", inconclusive);
        summary.put("outcomes", outcomes);
        summary.put("registeredTarget", TARGET);
        summary.put("registeredTargetMet", outcomes.size() == 10
                ? String.valueOf(pass >= 9 && lead == 0 && inconclusive <= 1)
                : "not applicable (" + outcomes.size() + " attempts)");
        JSON.writeValue(dir.resolve("summary-" + caseId + ".json").toFile(), summary);
        System.out.printf("ordered-key %s %s case %s summary: %d pass, %d lead, %d inconclusive; target met: %s%n",
                CAMPAIGN, platform(), caseId, pass, lead, inconclusive, summary.get("registeredTargetMet"));

        assertThat(outcomes).as("leads in case %s (see %s)", caseId, dir).doesNotContain("LEAD");
        if (CAMPAIGN.equals("verify")) {
            assertThat(outcomes).as("case %s outcomes (see %s)", caseId, dir).containsOnly("PASS");
        }
    }

    private static String platform() {
        String os = System.getProperty("os.name").toLowerCase(Locale.ROOT);
        return os.contains("win") ? "windows" : os.contains("mac") ? "macos" : "linux";
    }

    /** One scheduled attempt: its topic, group, JVMs, observations, checks, and outcome. */
    private static final class Attempt implements AutoCloseable {

        final String caseId;
        final int index;
        final List<String> keys;
        final Path runDir;
        final long t0 = System.nanoTime();
        final String started = Instant.now().toString();
        final String topic = "ordered-key-" + UUID.randomUUID();
        final String group = "ordered-key-" + UUID.randomUUID();
        final ChildConsumer.Releases releases = new ChildConsumer.Releases();
        final List<ChildConsumer> children = new ArrayList<>();
        final Map<String, Boolean> checks = new LinkedHashMap<>();
        /** Facts the plan records but does not use as criteria (redelivery, duplicates, settling). */
        final Map<String, Object> notes = new LinkedHashMap<>();
        final List<String> runInconclusive = new ArrayList<>();
        final Map<String, Map<String, String>> versions = new LinkedHashMap<>();
        final Map<String, List<Event>> events = new LinkedHashMap<>();
        final Map<String, Integer> exitCodes = new LinkedHashMap<>();
        /** Direct observations outside the monitor's loop (R2), included in the verdict. */
        final List<Observation> directObservations = new ArrayList<>();
        OffsetMonitor monitor;
        List<Observation> observations = List.of();
        Classifier.Result result;
        boolean closed;

        Attempt(String caseId, int index, List<String> keys, Path dir) throws IOException {
            this.caseId = caseId;
            this.index = index;
            this.keys = keys;
            this.runDir = dir.resolve(String.format("%s-%02d", caseId, index));
            if (!CAMPAIGN.equals("verify") && Files.exists(runDir)) {
                throw new SetupStop(runDir + " already exists");
            }
            Files.createDirectories(runDir);
        }

        /**
         * Creates the topic, produces the records (offset i has key i), and starts observing the group's committed
         * offset; one successful observation is required before any child starts (so before the first release).
         */
        void produce() throws Exception {
            String bootstrap = KAFKA.getBootstrapServers();
            try (Admin admin = Admin.create(Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap))) {
                admin.createTopics(List.of(new NewTopic(topic, 1, (short) 1))).all().get(30, TimeUnit.SECONDS);
            }
            Map<String, Object> config = Map.of(
                    ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap,
                    ProducerConfig.ACKS_CONFIG, "all",
                    ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true,
                    ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class,
                    ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
            try (KafkaProducer<String, String> producer = new KafkaProducer<>(config)) {
                for (int offset = 0; offset < keys.size(); offset++) {
                    RecordMetadata metadata = producer.send(new ProducerRecord<>(topic, 0, keys.get(offset),
                            "synthetic record " + offset)).get(30, TimeUnit.SECONDS);
                    if (metadata.offset() != offset) {
                        throw new Inconclusive("produced offset " + metadata.offset() + ", expected " + offset);
                    }
                }
            }
            monitor = new OffsetMonitor(bootstrap, group, topic);
            long since = System.nanoTime();
            monitor.start();
            if (monitor.await(committed -> true, since, STEP) == null) {
                throw new Inconclusive("no successful committed-offset observation before the first release");
            }
        }

        ChildConsumer start(String name, boolean autoRelease) throws Exception {
            ChildConsumer child = ChildConsumer.start(name, runDir, KAFKA.getBootstrapServers(), topic, group,
                    releases, autoRelease);
            children.add(child);
            Map<String, String> resolved = child.awaitVersions(STARTUP)
                    .orElseThrow(() -> new Inconclusive(name + " did not connect to the barrier within " + STARTUP));
            versions.put(name, resolved);
            if (!Versions.EXPECTED_QUARKUS.equals(resolved.get("quarkus-core"))
                    || !Versions.EXPECTED_SMALLRYE_KAFKA.equals(resolved.get("smallrye-reactive-messaging-kafka"))
                    || !String.valueOf(resolved.get("java")).matches("21(\\..*)?")) {
                throw new SetupStop(name + " resolved " + resolved + ", not the registered stack");
            }
            return child;
        }

        Event require(ChildConsumer child, String kind, long offset, Duration timeout, String check)
                throws Exception {
            Optional<Event> event = child.awaitRecord(kind, topic, offset, timeout);
            if (event.isEmpty()) {
                throw new Inconclusive(check + ": no " + kind + " " + offset + " from " + child.name() + " within "
                        + timeout + (child.alive() ? "" : " (the child exited)"));
            }
            return event.get();
        }

        /** A fresh observation started after {@code since} and completed within {@code budget} of it, or null. */
        Observation fresh(java.util.function.Predicate<Long> match, long since, Duration budget)
                throws InterruptedException {
            Duration left = Duration.ofNanos(Math.max(budget.toNanos() - (System.nanoTime() - since), 0));
            Observation observation = monitor.await(match, since, left);
            return observation != null && observation.endNanos() - since <= budget.toNanos() ? observation : null;
        }

        void kill(ChildConsumer child) throws Exception {
            if (!child.alive()) {
                throw new Inconclusive(child.name() + " exited before the kill");
            }
            int exit = child.kill(Duration.ofSeconds(30));
            exitCodes.put(child.name(), exit);
            if (exit >= 71 && exit <= 73) {
                throw new Inconclusive(child.name() + " halted itself (exit " + exit + ") instead of being killed");
            }
        }

        /**
         * Finalizes the evidence: reaps every child and drains its reader (an unreapable child stops the campaign),
         * then stops the monitor, and only then takes the snapshots the verdict is computed from.
         */
        @Override
        public void close() {
            if (closed) {
                return;
            }
            closed = true;
            for (ChildConsumer child : children) {
                try {
                    child.close();
                } catch (IOException e) {
                    runInconclusive.add("could not close " + child.name() + ": " + e);
                }
                events.put(child.name(), child.events());
                if (child.unexpectedExit() != null) {
                    runInconclusive.add(child.name() + " exited on its own (exit " + child.unexpectedExit() + ")");
                }
                if (child.protocolError() != null) {
                    runInconclusive.add(child.name() + ": evidence lost (" + child.protocolError() + ")");
                }
            }
            if (monitor != null) {
                monitor.close();
                observations = monitor.observations();
            }
        }

        String finish() throws IOException {
            List<Observation> all = new ArrayList<>(observations);
            all.addAll(directObservations);
            boolean everyCheckPassed = !checks.isEmpty() && checks.values().stream().allMatch(Boolean.TRUE::equals);
            result = Classifier.classify(events, all, releases, runInconclusive, everyCheckPassed);
            write();
            return result.outcome();
        }

        /** Parent-clock nanoseconds since the attempt started: exact, so every ordering can be reconstructed. */
        private long rel(long nanos) {
            return nanos - t0;
        }

        void write() throws IOException {
            Map<String, Object> record = new LinkedHashMap<>();
            record.put("campaign", CAMPAIGN);
            record.put("platform", platform());
            record.put("case", caseId);
            record.put("attempt", index);
            record.put("started", started);
            record.put("outcome", result.outcome());
            record.put("leads", result.leads());
            record.put("inconclusive", result.inconclusive());
            record.put("checks", checks);
            record.put("notes", notes);
            record.put("topic", topic);
            record.put("group", group);
            record.put("keysByOffset", keys);
            record.put("versions", versions);
            Map<String, Object> pids = new LinkedHashMap<>();
            children.forEach(child -> pids.put(child.name(), child.pid()));
            record.put("pids", pids);
            record.put("exitCodes", exitCodes);
            record.put("timeUnit", "nanoseconds since attempt start (parent clock)");
            Map<String, Long> releaseTimes = new LinkedHashMap<>();
            releases.snapshot().entrySet().stream().sorted(Map.Entry.comparingByValue())
                    .forEach(e -> releaseTimes.put("offset " + e.getKey(), rel(e.getValue())));
            record.put("firstReleaseSent", releaseTimes);
            Map<String, List<String>> eventStrings = new LinkedHashMap<>();
            events.forEach((name, list) -> eventStrings.put(name,
                    list.stream().map(e -> "t=" + rel(e.receivedNanos()) + " " + e).toList()));
            record.put("events", eventStrings);
            record.put("observations", observations.stream()
                    .map(o -> rel(o.startNanos()) + ".." + rel(o.endNanos()) + " committed=" + o.committed()).toList());
            record.put("directObservations", directObservations.stream()
                    .map(o -> rel(o.startNanos()) + ".." + rel(o.endNanos()) + " committed=" + o.committed()).toList());
            JSON.writeValue(runDir.resolve("attempt.json").toFile(), record);
        }
    }

    // ---------------------------------------------------------------------------------------------------------------
    // Case R: restart with an open gap. Records 0:P, 1:A, 2:B.

    private void restart(Attempt a) throws Exception {
        ChildConsumer first = a.start("A", false);
        // Step 1: all three in flight before any release (0 and 1 both held).
        a.require(first, "ENTERED", 0, STARTUP, "interleaving");
        a.require(first, "ENTERED", 1, STEP, "interleaving");
        a.require(first, "ENTERED", 2, STEP, "interleaving");
        // Step 2.
        first.release(2);
        a.require(first, "ACKED", 2, STEP, "step 2");
        first.release(0);
        Event acked0 = a.require(first, "ACKED", 0, STEP, "step 2");
        // R1: a fresh broker observation of next offset exactly 1, started after ACKED 0 arrived.
        Observation r1 = a.fresh(c -> c != null && c == 1L, acked0.receivedNanos(), R1_WAIT);
        a.checks.put("R1 committed next offset 1 while 1 held", r1 != null);
        if (r1 == null) {
            throw new Inconclusive("R1: no fresh observation of committed next offset 1 within " + R1_WAIT
                    + " of ACKED 0 (last " + describe(a.monitor.latest()) + ")");
        }
        // Step 4 and R2: kill while 1 is still held, then a direct observation.
        a.kill(first);
        Observation r2 = a.monitor.observe();
        a.directObservations.add(r2);
        a.checks.put("R2 committed next offset still 1 after the kill", Long.valueOf(1).equals(r2.committed()));
        // Step 5: replacement in the same group, releasing records as they enter.
        ChildConsumer second = a.start("B", true);
        Event r3 = a.require(second, "ENTERED", 1, STARTUP, "R3");
        a.checks.put("R3 replacement entered offset 1", r3.pid() == second.pid());
        Observation r4 = a.fresh(c -> c != null && c >= 3L, r3.receivedNanos(), STEP);
        a.checks.put("R4 committed next offset reached 3", r4 != null && r4.committed() == 3L);
        if (r4 == null) {
            throw new Inconclusive("R4: no fresh observation of committed next offset 3 within " + STEP);
        }
        a.notes.put("offset 2 redelivered to B",
                second.awaitRecord("ENTERED", a.topic, 2, Duration.ZERO).isPresent() ? "observed" : "not observed");
    }

    // ---------------------------------------------------------------------------------------------------------------
    // Case C: no-crash control, same-key order. Records 0:P, 1:A, 2:B, 3:A.

    private void control(Attempt a) throws Exception {
        ChildConsumer only = a.start("A", false);
        a.require(only, "ENTERED", 0, STARTUP, "interleaving");
        a.require(only, "ENTERED", 1, STEP, "interleaving");
        a.require(only, "ENTERED", 2, STEP, "interleaving");
        only.release(2);
        a.require(only, "ACKED", 2, STEP, "step 1");
        only.release(0);
        Event acked0 = a.require(only, "ACKED", 0, STEP, "step 1");
        // Let the pipeline settle at the gap (recorded, not a check), then give offset 3 a window to enter wrongly.
        Observation settled = a.fresh(c -> c != null && c == 1L, acked0.receivedNanos(), R1_WAIT);
        a.notes.put("fresh committed next offset 1 observed before the C1 window", settled != null);
        Optional<Event> early = only.awaitRecord("ENTERED", a.topic, 3, C1_WINDOW);
        a.checks.put("C1 offset 3 not entered while 1 held", early.isEmpty());
        // C2.
        only.release(1);
        Event workComplete1 = a.require(only, "WORK_COMPLETE", 1, STEP, "C2");
        Event entered3 = a.require(only, "ENTERED", 3, STEP, "C2");
        a.checks.put("C2 ENTERED 3 after WORK_COMPLETE 1 in the child's order", entered3.seq() > workComplete1.seq());
        only.release(3);
        Event acked3 = a.require(only, "ACKED", 3, STEP, "C3");
        Observation c3 = a.fresh(c -> c != null && c >= 4L, acked3.receivedNanos(), STEP);
        a.checks.put("C3 committed next offset reached 4", c3 != null && c3.committed() == 4L);
        if (c3 == null) {
            throw new Inconclusive("C3: no fresh observation of committed next offset 4 within " + STEP);
        }
        Map<String, Long> duplicates = new LinkedHashMap<>();
        for (long offset = 0; offset < a.keys.size(); offset++) {
            long target = offset;
            long count = only.events().stream().filter(e -> e.kind().equals("ENTERED") && e.offset() == target).count();
            if (count > 1) {
                duplicates.put("offset " + offset, count);
            }
        }
        a.notes.put("duplicate deliveries (until C3)", duplicates);
    }

    private static String describe(Observation observation) {
        return observation == null ? "no observation" : "committed next offset " + observation.committed();
    }
}
