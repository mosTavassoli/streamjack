package io.github.mostavassoli.streamjack.consumer;

import static io.github.mostavassoli.streamjack.consumer.TrialSummary.Reason.*;
import static io.github.mostavassoli.streamjack.core.history.HistoryEvent.Type.*;
import static org.junit.jupiter.api.Assertions.*;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.mostavassoli.streamjack.core.check.delivery.DeliveryChecks.Verdict;
import io.github.mostavassoli.streamjack.core.history.History;
import io.github.mostavassoli.streamjack.core.history.HistoryEvent;
import io.github.mostavassoli.streamjack.core.history.HistoryReader;
import io.github.mostavassoli.streamjack.testkit.Histories;
import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

class TrialSummaryTest {
    @Test
    void distinguishesRereadsAndDistinctAppendsAcrossTopicsAndPartitions() {
        var evidence = new DestinationEvidence(List.of("a"));
        var events = initial();
        observe(events, evidence, EFFECT_RECORDED, "output", 0, 5);
        observe(events, evidence, EFFECT_RECORDED, "output", 0, 5);
        observe(events, evidence, EFFECT_RECORDED, "output", 1, 5);
        observe(events, evidence, DLQ_OBSERVED, "dlq", 0, 5);
        observe(events, evidence, DLQ_OBSERVED, "dlq", 0, 5);
        observe(events, evidence, DLQ_OBSERVED, "dlq", 0, 6);
        commit(events, "group", 0, 11);

        assertTrue(evidence.reasons().isEmpty());
        var trial = TrialSummary.from(history(events));
        assertEquals(TrialSummary.Status.NOT_CLEAN, trial.status());
        assertEquals(Verdict.PASS, trial.missingExpectedDestination().verdict());
        var reasons = List.of(DUPLICATE_OUTPUT, DUPLICATE_DLQ, BOTH_DESTINATIONS);
        assertEquals(reasons, trial.reasons());
        assertEquals(List.of(new TrialSummary.Input("a", true, 2, 2, true, reasons)), trial.inputs());
    }

    @Test
    void joinsByteExactKeysAndMarksUnknownKeysPartial() {
        var evidence = new DestinationEvidence(List.of("a"));
        assertNull(evidence.correlate(record("output", 0, 0, new byte[]{(byte) 0xff, 'a'})));
        assertNull(evidence.correlate(record("output", 0, 1, new byte[]{'A'})));
        assertNull(evidence.correlate(record("output", 0, 2, null)));
        assertEquals("a", evidence.correlate(record("output", 0, 3, new byte[]{'a'})));
        assertNull(evidence.correlate(record("output", 0, 3, new byte[]{'a'})));
        assertEquals(List.of("Unexpected key on output"), evidence.reasons());
    }

    @ParameterizedTest
    @CsvSource({"group, 0, 11, true", "group, 0, 10, false", "group, 0, 9, false",
            "other-group, 0, 11, false", "group, 1, 11, false"})
    void settlementRequiresMatchingGroupPartitionAndStrictlyGreaterNextOffset(
            String group, int partition, long offset, boolean settled) {
        var events = initial();
        add(events, EFFECT_RECORDED, "a", "group", 0, 10, "observer");
        commit(events, group, partition, offset);
        var trial = TrialSummary.from(history(events));
        assertEquals(settled, trial.inputs().getFirst().settled());
        assertEquals(settled ? List.of() : List.of(UNSETTLED), trial.reasons());
        assertEquals(settled ? TrialSummary.Status.CLEAN : TrialSummary.Status.NOT_CLEAN, trial.status());
    }

    @Test
    void incompleteOrMissingDestinationNeverCountsAsClean() {
        var events = initial();
        commit(events, "group", 0, 11);
        var complete = TrialSummary.from(history(events));
        assertEquals(Verdict.FAIL, complete.missingExpectedDestination().verdict());
        assertEquals(List.of(MISSING_DESTINATION), complete.reasons());

        var partial = TrialSummary.from(Histories.finish("test", events, List.of("DLQ scan timed out")));
        assertEquals(Verdict.INCONCLUSIVE, partial.missingExpectedDestination().verdict());
        assertEquals(List.of(PARTIAL_EVIDENCE, MISSING_DESTINATION), partial.reasons());
        assertEquals(List.of("DLQ scan timed out"), partial.completeness().reasons());
        assertEquals(TrialSummary.Status.NOT_CLEAN, partial.status());

        add(events, DLQ_OBSERVED, "a", "group", 0, 10, "observer");
        var observedButPartial = TrialSummary.from(Histories.finish("test", events, List.of("Output scan timed out")));
        assertEquals(Verdict.PASS, observedButPartial.missingExpectedDestination().verdict());
        assertEquals(List.of(PARTIAL_EVIDENCE), observedButPartial.reasons());
        assertEquals(TrialSummary.Status.NOT_CLEAN, observedButPartial.status());
    }

    @Test
    void writesArtifactsAndStrictReplayPreservesVerdictsAndCounts(@TempDir Path temp) throws Exception {
        var config = config(temp);
        var events = initial();
        commit(events, "group", 0, 11);
        add(events, DLQ_OBSERVED, "a", "group", 0, 10, "observer");
        add(events, DLQ_OBSERVED, "a", "group", 0, 10, "observer");
        var history = history(events);
        var stdout = new ByteArrayOutputStream();
        int exit = ConsumerTestCli.execute(new String[]{"run", config.toString(), temp.toString()},
                new PrintStream(stdout, false, StandardCharsets.UTF_8), System.err,
                (ignored, log) -> new ConsumerTestCli.Evidence(history, null));
        assertEquals(1, exit);
        String text = stdout.toString(StandardCharsets.UTF_8);
        assertTrue(text.contains("Result: NOT CLEAN."), text);
        assertTrue(text.contains("a: DUPLICATED. Seen 2 times (output topic: 0, DLQ: 2)."), text);
        assertTrue(text.contains("Technical: status=NOT_CLEAN, destination=PASS, timing=INCONCLUSIVE"), text);
        assertTrue(text.contains("DUPLICATE_DLQ"), text);
        assertTrue(stdout.toString(StandardCharsets.UTF_8).contains("Output folder: " + temp.toAbsolutePath().normalize()));

        var replay = TrialSummary.from(new HistoryReader().read(temp.resolve("history.json")));
        assertEquals(TrialSummary.from(history), replay);
        assertEquals(2, replay.inputs().getFirst().dlq());
        var mapper = new ObjectMapper();
        var json = mapper.readTree(temp.resolve("summary.json").toFile());
        assertEquals(mapper.valueToTree(replay), json);
        assertEquals(Set.of("runId", "status", "reasons", "completeness", "inputs", "stopTiming",
                "missingExpectedDestination", "acknowledgedBeforeCompletion"), json.properties().stream()
                .map(Map.Entry::getKey).collect(Collectors.toSet()));
        assertEquals(Set.of("recordId", "settled", "outputs", "dlq", "bothDestinations", "reasons"),
                json.path("inputs").get(0).properties().stream()
                        .map(Map.Entry::getKey).collect(Collectors.toSet()));
    }

    @Test
    void partialEvidenceTakesExitPrecedenceAndKeepsObservedCountsInJson(@TempDir Path temp) throws Exception {
        var config = config(temp);
        var events = initial();
        commit(events, "group", 0, 11);
        add(events, EFFECT_RECORDED, "a", "group", 0, 10, "observer");
        add(events, EFFECT_RECORDED, "a", "group", 0, 10, "observer");
        var history = Histories.finish("test", events, List.of("DLQ scan timed out"));
        var stdout = new ByteArrayOutputStream();
        int exit = ConsumerTestCli.execute(new String[]{"run", config.toString(), temp.toString()},
                new PrintStream(stdout, false, StandardCharsets.UTF_8), System.err,
                (ignored, log) -> new ConsumerTestCli.Evidence(history, null));
        assertEquals(5, exit);
        String text = stdout.toString(StandardCharsets.UTF_8);
        assertTrue(text.contains("Result: NOT VERIFIED.") && text.contains("DLQ scan timed out"), text);
        assertFalse(text.contains("a: DUPLICATED."), text);
        assertTrue(text.contains("Technical: not verified, evidence=PARTIAL."), text);
        assertFalse(text.contains("NOT_CLEAN") || text.contains("DUPLICATE_OUTPUT") || text.contains("reasons="), text);
        var summary = new ObjectMapper().readTree(temp.resolve("summary.json").toFile());
        assertEquals("PARTIAL", summary.path("completeness").path("status").asText());
        assertEquals(2, summary.path("inputs").get(0).path("outputs").asInt());
        assertEquals("DUPLICATE_OUTPUT", summary.path("inputs").get(0).path("reasons").get(0).asText());
        assertEquals(history, new HistoryReader().read(temp.resolve("history.json")));
    }

    @Test
    void describesEachRecordOutcomeInPlainWordsWithoutOverclaimingLoss() {
        assertEquals("OK. Committed and seen once, in the output topic.",
                TrialSummary.describe(new TrialSummary.Input("a", true, 1, 0, false, List.of())));
        assertEquals("OK. Committed and seen once, in the DLQ.",
                TrialSummary.describe(new TrialSummary.Input("a", true, 0, 1, false, List.of())));
        assertEquals("POSSIBLE LOSS. A committed offset covered this record, but it was not seen in the output topic or the DLQ "
                        + "while streamjack watched after the restart.",
                TrialSummary.describe(new TrialSummary.Input("a", true, 0, 0, false, List.of(MISSING_DESTINATION))));
        assertEquals("NOT SETTLED. No committed offset covered this record; it may be read again.",
                TrialSummary.describe(new TrialSummary.Input("a", false, 0, 0, false, List.of())));
        assertEquals("NOT SETTLED. Seen once, in the output topic, but no committed offset covered this record.",
                TrialSummary.describe(new TrialSummary.Input("a", false, 1, 0, false, List.of())));
        assertEquals("DUPLICATED. Seen 2 times (output topic: 2, DLQ: 0).",
                TrialSummary.describe(new TrialSummary.Input("a", true, 2, 0, false, List.of())));
        assertEquals("DUPLICATED. Seen twice, once in the output topic and once in the DLQ.",
                TrialSummary.describe(new TrialSummary.Input("a", true, 1, 1, true, List.of())));
    }

    @Test
    void partialEvidenceDoesNotReportPossibleLossEvenWithACoveringCommit() {
        var events = initial();
        commit(events, "group", 0, 11);
        var text = TrialSummary.from(Histories.finish("test", events, List.of("DLQ scan timed out"))).text();
        assertTrue(text.contains("Evidence: PARTIAL. Details: [DLQ scan timed out]"), text);
        assertTrue(text.contains("Record outcomes not verified"), text);
        assertFalse(text.contains("POSSIBLE LOSS"), text);
        assertFalse(text.contains("NOT_CLEAN") || text.contains("MISSING_DESTINATION"), text);
    }

    @Test
    void distinguishesRuntimeFailureFromInvalidConfig(@TempDir Path temp) throws Exception {
        var config = config(temp);
        var stderr = new ByteArrayOutputStream();
        int exit = ConsumerTestCli.execute(new String[]{"run", config.toString(), temp.toString()}, System.out,
                new PrintStream(stderr, false, StandardCharsets.UTF_8), (ignored, log) -> {
                    throw new IllegalStateException("fake recovery failure");
                });
        assertEquals(3, exit);
        assertTrue(stderr.toString(StandardCharsets.UTF_8).contains("fake recovery failure"));
    }

    private static Path config(Path temp) throws Exception {
        return Files.writeString(temp.resolve("test.yaml"), """
                apiVersion: streamjack.dev/v1alpha1
                kind: ConsumerTest
                spec:
                  bootstrap: localhost:9092
                  topics: {input: input, output: output, dlq: dlq}
                  group: {type: classic, id: group}
                  commands: {start: ['ignored']}
                  records: [{key: a, value: abc}]
                """);
    }

    private static void observe(List<HistoryEvent> events, DestinationEvidence evidence, HistoryEvent.Type type,
                                String topic, int partition, long offset) {
        String id = evidence.correlate(record(topic, partition, offset, new byte[]{'a'}));
        if (id != null) {
            add(events, type, id, "group", 0, 10, "observer");
        }
    }

    private static ConsumerRecord<byte[], byte[]> record(String topic, int partition, long offset, byte[] key) {
        return new ConsumerRecord<>(topic, partition, offset, key, new byte[0]);
    }

    private static ArrayList<HistoryEvent> initial() {
        var events = new ArrayList<HistoryEvent>();
        add(events, PRODUCED, "a", "group", 0, 10, "producer");
        return events;
    }

    private static void commit(List<HistoryEvent> events, String group, int partition, long offset) {
        add(events, OFFSET_COMMITTED, null, group, partition, offset, "admin");
    }

    private static void add(List<HistoryEvent> events, HistoryEvent.Type type, String key, String group,
                            int partition, long offset, String source) {
        events.add(new HistoryEvent(events.size() + 1, type, key, source, "input", partition, offset,
                null, group, null, null, null, null, null));
    }

    private static History history(List<HistoryEvent> events) {
        return Histories.finish("test", events, List.of());
    }
}
