package io.github.mostavassoli.streamjack.testkit;

import io.github.mostavassoli.streamjack.core.check.delivery.DeliveryChecks;
import io.github.mostavassoli.streamjack.core.check.delivery.DeliveryChecks.Result;
import io.github.mostavassoli.streamjack.core.history.History;
import io.github.mostavassoli.streamjack.core.history.HistoryEvent;
import io.github.mostavassoli.streamjack.core.history.HistoryReader;
import java.io.InputStream;
import java.nio.file.Path;
import java.util.List;

public final class Histories {

    private Histories() {
    }

    /** Finishes a history in the supplied event order; collecting and ordering evidence is the caller's job. */
    public static History finish(String runId, List<HistoryEvent> events, List<String> reasons) {
        return new History(History.API_VERSION, runId,
                new History.Completeness(reasons.isEmpty() ? History.Status.COMPLETE : History.Status.PARTIAL, reasons),
                events);
    }

    public static Result check(Path file) {
        return DeliveryChecks.missingExpectedDestination(new HistoryReader().read(file));
    }

    /** Strictly replay an offline resource, retaining the history for fixture-specific assertions. */
    public static Replay replay(InputStream input, String name) {
        History history = new HistoryReader().read(input, name);
        return new Replay(history, DeliveryChecks.missingExpectedDestination(history));
    }

    public record Replay(History history, Result result) {
    }
}
