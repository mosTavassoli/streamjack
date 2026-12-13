package io.github.mostavassoli.streamjack.sharedlq;

import java.util.ArrayList;
import java.util.List;

/**
 * Collects the broker's log lines for one trial, before the container is torn down. Trials run one at a time on a
 * broker, so a line logged after the trial started belongs to it when it either names the trial (its group id, DLQ
 * topic or source topic are unique) or is an ERROR/WARN line: the 4.4.0 SharePartition failure line ("Failed to write
 * to DLQ, proceeding to ARCHIVED regardless.") has no log prefix naming the group. The two lines after a kept line
 * are kept for the exception message. These lines are evidence of the DLQ error mechanism, recorded separately from
 * archival.
 */
final class BrokerLog {
    static final int MAX_LINES = 80;

    private BrokerLog() {
    }

    static int lineCount(String logs) {
        return logs.isEmpty() ? 0 : logs.split("\\R", -1).length;
    }

    /** Lines logged after line {@code fromLine} that belong to this trial. */
    static List<String> correlated(String logs, int fromLine, List<String> identifiers) {
        String[] lines = logs.split("\\R", -1);
        List<String> kept = new ArrayList<>();
        for (int i = Math.max(0, fromLine); i < lines.length && kept.size() < MAX_LINES; i++) {
            String line = lines[i];
            boolean names = identifiers.stream().anyMatch(id -> id != null && !id.isEmpty() && line.contains(id));
            boolean problem = line.contains(" ERROR ") || line.contains(" WARN ");
            if (names || problem) {
                for (int j = i; j < Math.min(lines.length, i + 3) && kept.size() < MAX_LINES; j++) {
                    kept.add(lines[j]);
                }
                i += 2;
            }
        }
        return List.copyOf(kept);
    }

    /** True when a kept line reports a failed DLQ write or DLQ topic creation. */
    static boolean reportsDlqFailure(List<String> lines) {
        return lines.stream().anyMatch(line -> line.contains("Failed to write to DLQ")
                || line.contains("Unable to create DLQ topic")
                || line.contains("Exhausted max retries"));
    }
}
