package io.github.mostavassoli.streamjack.consumer;

import static io.github.mostavassoli.streamjack.core.history.HistoryEvent.Type.*;
import static org.junit.jupiter.api.Assertions.*;

import io.github.mostavassoli.streamjack.core.history.HistoryEvent;
import io.github.mostavassoli.streamjack.core.history.HistoryEvent.Coordinates;
import io.github.mostavassoli.streamjack.testkit.Histories;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class ActionCounterTest {
    @TempDir Path temp;

    @ParameterizedTest
    @ValueSource(ints = {0, 1, 2, 3})
    void actionVerdictsCountOnlyAcceptedActions(int count) throws Exception {
        var config = config("action: {path: /refund, correlationHeader: X-Test}");
        Path log = temp.resolve(ActionCounter.FILE);
        try (var counter = new ActionCounter(log, config.action(), Set.of("event-1"));
             var client = HttpClient.newHttpClient()) {
            assertEquals("127.0.0.1", URI.create(counter.url()).getHost());
            counter.beginPublish("event-1");
            for (int i = 0; i < count; i++) {
                var request = HttpRequest.newBuilder(URI.create(counter.url())).header("X-Test", "event-1")
                        .header("Idempotency-Key", "test/key:1").POST(HttpRequest.BodyPublishers.noBody()).build();
                assertEquals(204, client.send(request, HttpResponse.BodyHandlers.discarding()).statusCode());
            }
        }
        var observed = ActionCounter.read(log, "/refund");
        assertTrue(observed.complete());
        assertEquals(count, observed.calls().size());
        assertTrue(observed.calls().stream().allMatch(call -> call.idempotencyKey().equals("test/key:1")));
        var input = summarize(config, log).inputs().getFirst();
        assertEquals(count, input.action().count());
        assertEquals(count == 0 ? TrialSummary.ActionVerdict.MISSING : count == 1
                ? TrialSummary.ActionVerdict.OK : TrialSummary.ActionVerdict.DUPLICATED_ACTION, input.action().verdict());
        assertEquals(1, input.outputs());
    }

    @Test
    void missingAndTruncatedLogsAreInconclusive() throws Exception {
        var config = config("action: {path: /refund}");
        var log = temp.resolve(ActionCounter.FILE);
        assertEquals(TrialSummary.ActionVerdict.INCONCLUSIVE, summarize(config, log).inputs().getFirst().action().verdict());
        Files.writeString(log, """
                {"apiVersion":"streamjack.dev/action-log/v1alpha1"}
                {"at":"2026-12-20T12:00:00Z","path":"/refund","correlation":"event-1","idempotencyKey":null}
                """);
        var action = summarize(config, log).inputs().getFirst().action();
        assertEquals(new TrialSummary.ActionResult(1, TrialSummary.ActionVerdict.INCONCLUSIVE), action);
        assertFalse(ActionCounter.read(log, "/email").complete());
    }

    @Test
    void acceptsJsonFieldAndRejectsMalformedRequestsWithoutRecordingThem() throws Exception {
        var config = config("action: {path: /email, correlationField: cloudEventId}");
        var log = temp.resolve(ActionCounter.FILE);
        try (var counter = new ActionCounter(log, config.action(), Set.of("event-1"));
             var client = HttpClient.newHttpClient()) {
            counter.beginPublish("event-1");
            for (String json : List.of("{\"cloudEventId\":\"event-1\",\"cloudEventId\":\"event-1\"}",
                    "{\"cloudEventId\":\"unknown\"}", "{\"cloudEventId\":1}",
                    "{\"cloudEventId\":\"event-1\"} {}", " ".repeat(4097))) {
                assertEquals(400, sendJson(client, counter.url(), json));
            }
            assertEquals(400, sendJson(client, counter.url() + "?unexpected=1", "{\"cloudEventId\":\"event-1\"}"));
            assertEquals(204, sendJson(client, counter.url(), "{\"cloudEventId\":\"event-1\"}"));
        }
        var evidence = ActionCounter.read(log, "/email");
        assertFalse(evidence.complete());
        assertEquals(1, evidence.calls().size());
        assertNull(evidence.calls().getFirst().idempotencyKey());
    }

    @Test
    void rejectsCallForAnInputThatHasNotStartedPublishing() throws Exception {
        var config = config("action: {path: /email, correlationField: cloudEventId}");
        var log = temp.resolve(ActionCounter.FILE);
        try (var counter = new ActionCounter(log, config.action(), Set.of("earlier-input", "event-1"));
             var client = HttpClient.newHttpClient()) {
            counter.beginPublish("earlier-input");
            assertEquals(409, sendJson(client, counter.url(), "{\"cloudEventId\":\"event-1\"}"));
            assertTrue(counter.hadPrematureCall());
            counter.beginPublish("event-1");
            assertEquals(204, sendJson(client, counter.url(), "{\"cloudEventId\":\"event-1\"}"));
        }
        assertEquals(new TrialSummary.ActionResult(1, TrialSummary.ActionVerdict.INCONCLUSIVE),
                summarize(config, log).inputs().getFirst().action());
    }

    @Test
    void validatesSettingsAndCorrelatesByExactHeaderNotKafkaKey() throws Exception {
        assertThrows(IllegalArgumentException.class, () -> config("action: {path: /refund/nested}"));
        assertThrows(IllegalArgumentException.class,
                () -> config("action: {path: /refund, correlationHeader: X-Test, correlationField: id}"));
        var config = config("action: {path: /refund}");
        assertEquals("event-1", config.records().getFirst().correlation(config.correlationHeader()));
        var evidence = new DestinationEvidence("ce_id", Map.of("event-1", "key"));
        var output = new ConsumerRecord<byte[], byte[]>("out", 0, 1, new byte[0], new byte[0]);
        byte[] value = "event-1".getBytes(StandardCharsets.UTF_8);
        output.headers().add("ce_id", value);
        assertEquals("key", evidence.correlate(output));
        assertNull(evidence.correlate(output));
        assertTrue(evidence.reasons().isEmpty());
        output.headers().add("ce_id", value);
        assertNull(evidence.correlate(output));
        assertFalse(evidence.reasons().isEmpty());
    }

    @Test
    void correlationHeadersMustBePresentAndUniqueAfterExpansion() throws Exception {
        Path yaml = temp.resolve("test.yaml");
        config("action: {path: /refund}");
        String base = Files.readString(yaml);
        Files.writeString(yaml, base.replace("headers: {ce_id: event-1}", "headers: {other: event-1}"));
        assertThrows(IllegalArgumentException.class, () -> ConsumerConfig.read(yaml));
        Files.writeString(yaml, base.replace("key: key", "key: 'key-{i}', count: 2"));
        assertThrows(IllegalArgumentException.class, () -> ConsumerConfig.read(yaml));
        Files.writeString(yaml, base.replace("key: key", "key: 'key-{i}', count: 2")
                .replace("ce_id: event-1", "ce_id: 'event-{i}-${key}'"));
        assertEquals(List.of("event-1-key-1", "event-2-key-2"), ConsumerConfig.read(yaml).records().stream()
                .map(record -> record.correlation("ce_id")).toList());
    }

    private static int sendJson(HttpClient client, String url, String json) throws Exception {
        return client.send(HttpRequest.newBuilder(URI.create(url)).header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(json)).build(), HttpResponse.BodyHandlers.discarding()).statusCode();
    }

    private ConsumerConfig config(String action) throws Exception {
        Path yaml = temp.resolve("test.yaml");
        Files.writeString(yaml, """
                apiVersion: streamjack.dev/v1alpha1
                kind: ConsumerTest
                spec:
                  bootstrap: localhost:19092
                  topics: {input: in, output: out, dlq: dlq}
                  commands: {start: [test]}
                  group: {type: classic, id: group}
                  correlationHeader: ce_id
                  records: [{key: key, value: data, headers: {ce_id: event-1}}]
                  %s
                """.formatted(action));
        return ConsumerConfig.read(yaml);
    }

    private static TrialSummary summarize(ConsumerConfig config, Path log) {
        var events = new ArrayList<>(List.of(event(1, PRODUCED, "key", "producer", 0L),
                event(2, EFFECT_RECORDED, "key", "topic-observer", 0L),
                event(3, OFFSET_COMMITTED, null, "kafka-admin", 1L)));
        var reasons = new ArrayList<String>();
        ConsumerDemo.collectActions(log, config, Map.of("event-1", "key"), Map.of("key", new Coordinates("in", 0, 0L)),
                events, reasons);
        return TrialSummary.from(Histories.finish("run", events, reasons), null, true);
    }

    private static HistoryEvent event(int seq, HistoryEvent.Type type, String key, String source, long offset) {
        return new HistoryEvent(seq, type, key, source, "in", 0, offset, null, "group", null, null, null, null, null);
    }
}
