package io.github.mostavassoli.streamjack.scsdlq;

import static io.github.mostavassoli.streamjack.core.history.HistoryEvent.Type.*;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.junit.jupiter.api.Assertions.assertTrue;

import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.classic.spi.ThrowableProxy;
import ch.qos.logback.core.AppenderBase;
import com.fasterxml.jackson.annotation.JsonInclude;
import io.github.mostavassoli.streamjack.core.check.delivery.DeliveryChecks;
import io.github.mostavassoli.streamjack.core.check.delivery.DeliveryChecks.Result;
import io.github.mostavassoli.streamjack.core.check.delivery.DeliveryChecks.Verdict;
import io.github.mostavassoli.streamjack.core.history.History;
import io.github.mostavassoli.streamjack.core.history.HistoryEvent;
import io.github.mostavassoli.streamjack.core.history.HistoryEvent.Coordinates;
import io.github.mostavassoli.streamjack.core.history.HistoryEvent.Outcome;
import io.github.mostavassoli.streamjack.core.history.HistoryEvent.Type;
import io.github.mostavassoli.streamjack.core.history.HistoryReader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.RecordTooLargeException;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;
import org.springframework.boot.SpringBootConfiguration;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.cloud.stream.binder.PollableMessageSource;
import org.springframework.cloud.stream.binder.kafka.KafkaMessageChannelBinder;
import org.springframework.cloud.stream.config.MessageSourceCustomizer;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.integration.StaticMessageHeaderAccessor;
import org.springframework.integration.kafka.inbound.KafkaMessageSource;
import org.springframework.kafka.core.KafkaProducerException;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.Message;
import org.testcontainers.kafka.KafkaContainer;
import tools.jackson.databind.json.JsonMapper;

class PolledDlqIT {

    private static final String KAFKA_IMAGE = "apache/kafka:4.2.1";
    private static final Duration FIRST_POLL_WAIT = Duration.ofSeconds(20);
    private static final Duration RESTART_WAIT = Duration.ofSeconds(15);
    private static final Duration OBSERVER_WAIT = Duration.ofSeconds(5);
    private static final Duration READ_POLL = Duration.ofMillis(250);
    private static final String FIXTURE = "fixture";
    private static final String OBSERVER = "kafka-observer";
    private static final String INITIAL = "initial";
    private static final String RESTART = "restart";

    private record TrialCase(String name, int maxAttempts, boolean rejectDlq, boolean holdInitialAck, Verdict expected) {
    }

    private static final List<TrialCase> CASES = List.of(
            new TrialCase("redelivery-control", 1, false, true, Verdict.PASS),
            new TrialCase("control", 1, false, false, Verdict.PASS),
            new TrialCase("dlq-write-fails-max-attempts-1", 1, true, false, Verdict.FAIL),
            new TrialCase("dlq-write-fails-max-attempts-3", 3, true, false, Verdict.FAIL));

    @Test
    void judgesRealHistoriesAndReplaysEveryRun() throws Exception {
        int repetitions = Integer.parseInt(System.getProperty("scsDlq.runs", "3"));
        assertTrue(repetitions > 0, "scsDlq.runs must be positive");
        Path output = Path.of(System.getProperty("scsDlq.historyDir", "target/histories"));
        Files.createDirectories(output);
        var writer = JsonMapper.builder()
                .changeDefaultPropertyInclusion(value -> value.withValueInclusion(JsonInclude.Include.NON_NULL))
                .build().writerWithDefaultPrettyPrinter();
        var reader = new HistoryReader();
        var failures = new ArrayList<String>();
        var summaries = new ArrayList<String>();

        try (var kafka = new KafkaContainer(KAFKA_IMAGE)) {
            kafka.start();
            String brokers = kafka.getBootstrapServers();
            try (Admin admin = Admin.create(Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, brokers))) {
                for (TrialCase testCase : CASES) {
                    var counts = new EnumMap<Verdict, Integer>(Verdict.class);
                    for (int i = 1; i <= repetitions; i++) {
                        String name = testCase.name() + "-" + i;
                        var trial = new Trial(name, testCase, brokers, admin);
                        History history = trial.collect();
                        Path file = output.resolve(name + ".json");
                        writer.writeValue(file.toFile(), history);
                        Result result = DeliveryChecks.missingExpectedDestination(history);
                        counts.merge(result.verdict(), 1, Integer::sum);
                        try {
                            if (!result.equals(DeliveryChecks.missingExpectedDestination(reader.read(file)))) {
                                failures.add(name + ": replay result differs from the in-memory result");
                            }
                        } catch (HistoryReader.HistoryException e) {
                            failures.add(name + ": strict replay failed: " + e.getMessage());
                        }
                        trial.verify(result, failures);
                        System.out.printf("%s: %s, redelivered=%s, poll errors=%s, RecordTooLargeException=%s, reasons=%s%n",
                                name, result.verdict(), trial.redelivered, trial.pollErrors, trial.dlqRejected,
                                result.completenessReasons());
                    }
                    summaries.add("%s: %d/%d FAIL, %d/%d PASS, %d/%d INCONCLUSIVE".formatted(testCase.name(),
                            counts.getOrDefault(Verdict.FAIL, 0), repetitions,
                            counts.getOrDefault(Verdict.PASS, 0), repetitions,
                            counts.getOrDefault(Verdict.INCONCLUSIVE, 0), repetitions));
                }
            }
        }
        summaries.forEach(System.out::println);
        Files.write(output.resolve("summary.txt"), summaries, StandardCharsets.UTF_8);
        assertTrue(failures.isEmpty(), () -> String.join(System.lineSeparator(), failures));
    }

    @SpringBootConfiguration
    @EnableAutoConfiguration
    static class App {
        @Bean
        Assignment assignment() {
            return new Assignment();
        }
    }

    // Expose assignment for the restart observer without changing how the source processes records.
    static final class Assignment implements MessageSourceCustomizer<KafkaMessageSource<?, ?>> {
        private KafkaMessageSource<?, ?> source;

        @Override
        public void configure(KafkaMessageSource<?, ?> messageSource, String destination, String group) {
            source = messageSource;
        }

        boolean includes(TopicPartition partition) {
            return source != null && source.getAssignedPartitions().contains(partition);
        }
    }

    private static final class Trial {
        private final String runId;
        private final String recordId = UUID.randomUUID().toString();
        private final TrialCase testCase;
        private final String brokers;
        private final Admin admin;
        private final String topic;
        private final String dlq;
        private final String group;
        private final List<HistoryEvent> events = new ArrayList<>();
        private final List<String> reasons = new ArrayList<>();
        private final List<String> pollErrors = new ArrayList<>();
        private Coordinates original;
        private int attempts;
        private boolean redelivered;
        private boolean dlqRejected;

        Trial(String name, TrialCase testCase, String brokers, Admin admin) {
            this.runId = name + "-" + UUID.randomUUID();
            this.testCase = testCase;
            this.brokers = brokers;
            this.admin = admin;
            this.topic = runId;
            this.dlq = topic + "-dlq";
            this.group = topic + "-group";
        }

        History collect() throws InterruptedException {
            observe("create topics and confirm input publication", this::produce);
            if (original != null) {
                observe("initial context and poll", this::initial);
                observe("restart context and poll", this::restart);
                observe("scan DLQ", this::scanDlq);
            }
            var completeness = new History.Completeness(
                    reasons.isEmpty() ? History.Status.COMPLETE : History.Status.PARTIAL, reasons);
            return new History(History.API_VERSION, runId, completeness, events);
        }

        void verify(Result result, List<String> failures) {
            if (result.verdict() != testCase.expected() || result.records().size() != 1 || !reasons.isEmpty()) {
                failures.add(runId + ": expected one evaluated record with " + testCase.expected() + ", got " + result);
            }
            boolean initialCommitObserved = events.stream()
                    .anyMatch(event -> event.type() == OFFSET_COMMITTED && INITIAL.equals(event.phase()));
            boolean initialCommitAsExpected = testCase.holdInitialAck() ? !initialCommitObserved : coveredAt(INITIAL);
            int expectedAttempts = testCase.maxAttempts() + (testCase.holdInitialAck() ? 1 : 0);
            if (!pollErrors.isEmpty() || dlqRejected != testCase.rejectDlq() || redelivered != testCase.holdInitialAck()
                    || attempts != expectedAttempts || !initialCommitAsExpected || !coveredAt(RESTART)) {
                failures.add(runId + ": expected " + expectedAttempts
                        + " handler attempt(s), no poll exception, DLQ rejection=" + testCase.rejectDlq()
                        + ", " + (testCase.holdInitialAck() ? "no initial commit" : "covering initial commit")
                        + ", covering restart commit, redelivered=" + testCase.holdInitialAck()
                        + "; observed attempts=" + attempts + ", poll errors=" + pollErrors
                        + ", DLQ rejection=" + dlqRejected + ", initial commit observed=" + initialCommitObserved
                        + ", initial/restart coverage=" + coveredAt(INITIAL) + "/" + coveredAt(RESTART)
                        + ", redelivered=" + redelivered);
            }
        }

        private boolean coveredAt(String phase) {
            return original != null && events.stream().anyMatch(event -> event.type() == OFFSET_COMMITTED
                    && phase.equals(event.phase()) && event.offset() > original.offset());
        }

        private void produce() throws Exception {
            var dlqTopic = new NewTopic(dlq, 1, (short) 1);
            if (testCase.rejectDlq()) {
                dlqTopic.configs(Map.of("max.message.bytes", "512"));
            }
            admin.createTopics(List.of(new NewTopic(topic, 1, (short) 1), dlqTopic)).all().get(30, SECONDS);
            try (var producer = new KafkaProducer<String, String>(Map.of(
                    ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, brokers,
                    ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class,
                    ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class))) {
                var sent = producer.send(new ProducerRecord<>(topic, recordId, "order-1")).get(30, SECONDS);
                original = new Coordinates(sent.topic(), sent.partition(), sent.offset());
                event(PRODUCED, "test-producer", INITIAL, original, null);
            }
        }

        private void initial() throws InterruptedException {
            try (var ctx = app(); var rejection = new DlqRejection(dlq)) {
                var source = ctx.getBean(PollableMessageSource.class);
                long deadline = deadline(FIRST_POLL_WAIT);
                while (attempts == 0 && before(deadline)) {
                    poll(source, INITIAL);
                }
                if (attempts == 0) {
                    reasons.add("initial poll timed out before the handler saw the input record");
                }
                if (!testCase.holdInitialAck()) {
                    observe("read committed offset after initial poll", () -> readCommit(INITIAL));
                }
                if (testCase.rejectDlq() && attempts > 0 && !rejection.await()) {
                    reasons.add("timed out waiting for the binder to report RecordTooLargeException");
                }
                dlqRejected = rejection.seen();
            }
            event(STOPPED, FIXTURE, INITIAL, original, null);
            if (testCase.holdInitialAck()) {
                observe("read committed offset after stop and before restart", () -> readCommit(INITIAL));
            }
        }

        private void restart() throws InterruptedException {
            try (var ctx = app()) {
                event(RESTARTED, FIXTURE, RESTART, original, null);
                var source = ctx.getBean(PollableMessageSource.class);
                var assignment = ctx.getBean(Assignment.class);
                var partition = inputPartition();
                long joinDeadline = deadline(FIRST_POLL_WAIT);
                while (!assignment.includes(partition) && !redelivered && before(joinDeadline)) {
                    poll(source, RESTART);
                }
                if (!assignment.includes(partition) && !redelivered) {
                    reasons.add("restart poll timed out before partition assignment");
                } else {
                    // A missed assignment snapshot invalidates a negative observation even if assignment recovers.
                    boolean assignmentLost = false;
                    long deadline = deadline(RESTART_WAIT);
                    while (!redelivered && before(deadline)) {
                        poll(source, RESTART);
                        assignmentLost |= !assignment.includes(partition);
                    }
                    assignmentLost |= !assignment.includes(partition);
                    if (assignmentLost && !redelivered) {
                        reasons.add("partition assignment was lost during the restart window without observed redelivery");
                    }
                }
                observe("read committed offset after restart", () -> readCommit(RESTART));
            }
        }

        private void poll(PollableMessageSource source, String phase) throws InterruptedException {
            int previous = attempts;
            try {
                if (!source.poll(message -> handle(message, phase))) {
                    Thread.sleep(100);
                }
            } catch (RuntimeException e) {
                pollErrors.add(phase + ": " + describe(e));
                if (attempts == previous) {
                    throw e; // A poll failure without any handler observation is not a negative result.
                }
            }
        }

        private void handle(Message<?> message, String phase) {
            Object key = message.getHeaders().get(KafkaHeaders.RECEIVED_KEY);
            if (!(key instanceof byte[] bytes) || !recordId.equals(new String(bytes, StandardCharsets.UTF_8))) {
                reasons.add(phase + ": handler received a record without the expected Kafka key");
                throw new IllegalStateException("unexpected input key");
            }
            int attempt = ++attempts;
            if (RESTART.equals(phase) && !redelivered) {
                redelivered = true;
                event(REDELIVERED, FIXTURE, phase, original, attempt);
            }
            event(HANDLER_STARTED, FIXTURE, phase, original, attempt);
            Outcome outcome = Outcome.FAILURE;
            try {
                if (testCase.holdInitialAck() && INITIAL.equals(phase)) {
                    requireNonNull(StaticMessageHeaderAccessor.getAcknowledgmentCallback(message),
                            "no acknowledgment callback on initial delivery").noAutoAck();
                    outcome = Outcome.SUCCESS;
                } else {
                    throw new IllegalStateException("handler failed for synthetic order");
                }
            } finally {
                event(HANDLER_FINISHED, FIXTURE, phase, original, attempt, outcome);
            }
        }

        private TopicPartition inputPartition() {
            return new TopicPartition(original.topic(), original.partition());
        }

        private void readCommit(String phase) throws Exception {
            var committed = admin.listConsumerGroupOffsets(group).partitionsToOffsetAndMetadata()
                    .get(OBSERVER_WAIT.toSeconds(), SECONDS).get(inputPartition());
            if (committed != null) {
                event(OFFSET_COMMITTED, OBSERVER, phase,
                        new Coordinates(original.topic(), original.partition(), committed.offset()), null);
            }
        }

        private void scanDlq() {
            var partition = new TopicPartition(dlq, 0);
            var partitions = List.of(partition);
            try (var consumer = new KafkaConsumer<String, byte[]>(Map.of(
                    ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, brokers,
                    ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class,
                    ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class))) {
                consumer.assign(partitions);
                long beginning = consumer.beginningOffsets(partitions, OBSERVER_WAIT).get(partition);
                long end = consumer.endOffsets(partitions, OBSERVER_WAIT).get(partition);
                consumer.seek(partition, beginning);
                long deadline = deadline(OBSERVER_WAIT);
                long position = beginning;
                while (position < end && before(deadline)) {
                    for (var record : consumer.poll(READ_POLL)) {
                        if (recordId.equals(record.key())) {
                            event(DLQ_OBSERVED, OBSERVER, "dlq-scan", original, null);
                        }
                    }
                    position = consumer.position(partition, READ_POLL);
                }
                if (position < end) {
                    reasons.add("DLQ scan timed out before reaching the observed end offset");
                }
            }
        }

        private void event(Type type, String source, String phase, Coordinates coords, Integer attempt) {
            event(type, source, phase, coords, attempt, null);
        }

        private void event(Type type, String source, String phase, Coordinates coords, Integer attempt, Outcome outcome) {
            events.add(new HistoryEvent(events.size() + 1, type, type == OFFSET_COMMITTED ? null : recordId,
                    source, coords.topic(), coords.partition(), coords.offset(), null, type == PRODUCED ? null : group,
                    attempt, null, phase, outcome, null));
        }

        private ConfigurableApplicationContext app() {
            String binding = "--spring.cloud.stream.bindings.input-in-0.";
            String consumer = "--spring.cloud.stream.kafka.bindings.input-in-0.consumer.";
            return new SpringApplicationBuilder(App.class).web(WebApplicationType.NONE).run(
                    "--spring.main.banner-mode=off",
                    "--logging.level.root=WARN",
                    "--logging.exception-conversion-word=%ex{short}",
                    "--spring.cloud.stream.binding-retry-interval=0",
                    "--spring.cloud.stream.pollable-source=input",
                    "--spring.cloud.stream.kafka.binder.brokers=" + brokers,
                    binding + "destination=" + topic,
                    binding + "group=" + group,
                    binding + "consumer.max-attempts=" + testCase.maxAttempts(),
                    binding + "consumer.back-off-initial-interval=100",
                    consumer + "enable-dlq=true",
                    consumer + "dlq-name=" + dlq,
                    consumer + "start-offset=earliest");
        }

        private void observe(String step, Observation action) throws InterruptedException {
            try {
                action.run();
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                throw interrupted;
            } catch (Exception e) {
                reasons.add(step + ": " + describe(e));
            }
        }
    }

    // The rejection is a fixture sanity check, not a delivery-history event or a verdict input.
    private static final class DlqRejection extends AppenderBase<ILoggingEvent> implements AutoCloseable {
        private final Logger logger = (Logger) LoggerFactory.getLogger(KafkaMessageChannelBinder.class);
        private final String topic;
        private final CountDownLatch observed = new CountDownLatch(1);

        DlqRejection(String topic) {
            this.topic = topic;
            start();
            logger.addAppender(this);
        }

        @Override
        public void close() {
            logger.detachAppender(this);
            stop();
        }

        boolean await() throws InterruptedException {
            return observed.await(OBSERVER_WAIT.toSeconds(), SECONDS);
        }

        boolean seen() {
            return observed.getCount() == 0;
        }

        @Override
        protected void append(ILoggingEvent event) {
            if (!(event.getThrowableProxy() instanceof ThrowableProxy proxy)) {
                return;
            }
            boolean dlqSend = false;
            for (Throwable cause = proxy.getThrowable(); cause != null; cause = cause.getCause()) {
                if (cause instanceof KafkaProducerException send) {
                    dlqSend = topic.equals(send.getFailedProducerRecord().topic());
                } else if (dlqSend && cause instanceof RecordTooLargeException) {
                    observed.countDown();
                    return;
                }
            }
        }
    }

    @FunctionalInterface
    private interface Observation {
        void run() throws Exception;
    }

    private static long deadline(Duration wait) {
        return System.nanoTime() + wait.toNanos();
    }

    private static boolean before(long deadline) {
        return System.nanoTime() - deadline < 0;
    }

    private static String describe(Throwable error) {
        var description = new StringBuilder(error.toString());
        for (Throwable cause = error.getCause(); cause != null; cause = cause.getCause()) {
            description.append(" <- ").append(cause);
        }
        return description.toString();
    }
}
