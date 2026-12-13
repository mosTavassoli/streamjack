package io.github.mostavassoli.streamjack.testkit;

import io.github.mostavassoli.streamjack.core.check.delivery.DeliveryChecks.Verdict;
import io.github.mostavassoli.streamjack.core.history.History;
import io.github.mostavassoli.streamjack.core.history.HistoryReader.HistoryException;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class HistoriesTest {

    private static final String HISTORY = """
            {
              "apiVersion": "streamjack.dev/history/v1alpha1",
              "runId": "test",
              "completeness": {"status": "COMPLETE", "reasons": []},
              "events": [
                {"sequence": 1, "type": "PRODUCED", "recordId": "id", "source": "producer",
                 "topic": "input", "partition": 0, "offset": 0},
                {"sequence": 2, "type": "OFFSET_COMMITTED", "source": "observer", "group": "group",
                 "topic": "input", "partition": 0, "offset": 1}
              ]
            }
            """;

    @Test
    void finishesWithCompleteOrPartialEvidenceAndKeepsEventOrder(@TempDir Path temp) throws IOException {
        Path file = Files.writeString(temp.resolve("delivery history.json"), HISTORY);
        try (var input = Files.newInputStream(file)) {
            var replay = Histories.replay(input, file.toString());
            assertEquals(Verdict.FAIL, replay.result().verdict());
            assertEquals(replay.result(), Histories.check(file));
            var events = replay.history().events();
            assertEquals(replay.history(), Histories.finish("test", events, List.of()));
            var partial = Histories.finish("test", events, List.of("DLQ scan timed out"));
            assertEquals(new History.Completeness(History.Status.PARTIAL, List.of("DLQ scan timed out")),
                    partial.completeness());
            assertEquals(events, partial.events());
        }
    }

    @Test
    void replayRejectsInvalidHistory(@TempDir Path temp) throws IOException {
        Path file = Files.writeString(temp.resolve("invalid.json"), HISTORY + "{}");
        assertThrows(HistoryException.class, () -> Histories.check(file));
        try (var input = Files.newInputStream(file)) {
            assertThrows(HistoryException.class, () -> Histories.replay(input, file.toString()));
        }
    }
}
