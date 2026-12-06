package io.github.mostavassoli.streamjack.k8s;

import com.fasterxml.jackson.databind.JsonNode;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.regex.Pattern;

import static io.github.mostavassoli.streamjack.k8s.StudyData.*;

final class Verdict {
    enum Case {
        GRACEFUL_EARLY("early", 45, new Tuple(1, 1, 1, 2), new Tuple(1, 1, 1, 3)),
        FORCED_EARLY("early", 2, new Tuple(1, 0, 0, 1), new Tuple(2, 1, 1, 3)),
        FORCED_LATE("late", 2, new Tuple(1, 0, 1, 1), new Tuple(2, 1, 2, 3));

        final String checkpoint;
        final int grace;
        final Tuple exit;
        final Tuple recovery;

        Case(String checkpoint, int grace, Tuple exit, Tuple recovery) {
            this.checkpoint = checkpoint;
            this.grace = grace;
            this.exit = exit;
            this.recovery = recovery;
        }

        Tuple barrier() {
            return new Tuple(1, 0, checkpoint.equals("late") ? 1 : 0, 1);
        }
    }

    record Tuple(long starts, long finishes, long effects, Long next) {
        Tuple(long starts, long finishes, long effects, long next) {
            this(starts, finishes, effects, Long.valueOf(next));
        }

        @Override public String toString() {
            return "(%d, %d, %d, %s)".formatted(starts, finishes, effects, next);
        }
    }

    record Identity(String uid, String container) {
        boolean matches(Row row) {
            return uid.equals(row.podUid()) && container.equals(row.containerId());
        }
    }

    record Classification(String id, long offset, boolean processed, boolean redelivered,
                          boolean duplicated, boolean lostToGroup) {}

    static Tuple tuple(Snapshot phase, String id) {
        return new Tuple(count(phase, id, "start"), count(phase, id, "finish"), count(phase, id, "effect"), phase.next());
    }

    private static long count(Snapshot phase, String id, String stage) {
        return phase.rows().stream().filter(r -> r.id().equals(id) && r.stage().equals(stage)).count();
    }

    static List<Classification> classify(Source source, Snapshot end) {
        return source.records().stream().map(input -> {
            var rows = end.rows().stream().filter(row -> row.offset() == input.offset()
                    && Objects.equals(row.id(), input.value())).toList();
            long start = rows.stream().filter(r -> r.stage().equals("start")).count();
            long finish = rows.stream().filter(r -> r.stage().equals("finish")).count();
            long effect = rows.stream().filter(r -> r.stage().equals("effect")).count();
            return new Classification(input.value(), input.offset(), finish > 0, start > 1, effect > 1,
                    end.next() != null && end.next() > input.offset() && finish == 0 && effect == 0);
        }).toList();
    }

    static List<String> differences(Case scenario, Snapshot barrier, Snapshot exit, Snapshot end, Identity old,
                                    Identity replacement, List<Input> acks, Source source, int exitCode) {
        var differences = new ArrayList<String>();
        check(differences, "wrong target barrier tuple", scenario.barrier().equals(tuple(barrier, "target")));
        check(differences, "wrong target exit tuple", scenario.exit.equals(tuple(exit, "target")));
        check(differences, "wrong target final tuple", scenario.recovery.equals(tuple(end, "target")));
        check(differences, "unexpected container exit code", exitCode == (scenario.grace == 45 ? 0 : 137));
        var expected = List.of(new Input("primer", "primer", 0), new Input("target", "target", 1),
                new Input("tail", "tail", 2));
        check(differences, "wrong producer acknowledgements", expected.equals(acks));
        check(differences, "wrong independent partition read", source.begin() == 0 && source.end() == 3
                && expected.equals(source.records()));
        for (Snapshot phase : List.of(barrier, exit, end)) {
            boolean recovered = phase == end;
            var primer = tuple(phase, "primer");
            var tail = tuple(phase, "tail");
            check(differences, "primer must be processed exactly once", once(primer));
            check(differences, "tail touched outside replacement or not processed once",
                    recovered ? once(tail) : tail.starts == 0 && tail.finishes == 0 && tail.effects == 0);
            var seen = new HashSet<Row>();
            var starts = new java.util.HashMap<String, Row>();
            for (Row row : phase.rows()) {
                boolean original = old.matches(row);
                boolean newPod = recovered && replacement.matches(row);
                boolean expectedOwner = switch (row.id()) {
                    case "primer" -> original;
                    case "target" -> original || (scenario.grace == 2 && newPod);
                    case "tail" -> newPod;
                    default -> false;
                };
                check(differences, "unexpected owner, identity or offset: " + row,
                        expectedOwner && IDS.indexOf(row.id()) == row.offset());
                check(differences, "duplicate ledger row", seen.add(row));
                if (row.stage().equals("start")) {
                    check(differences, "reused attempt identity", starts.putIfAbsent(row.attempt(), row) == null);
                } else {
                    var start = starts.get(row.attempt());
                    check(differences, "stage without a matching start: " + row,
                            start != null && new Row("start", row.id(), row.offset(), row.attempt(), row.podUid(),
                                    row.containerId()).equals(start) && List.of("finish", "effect").contains(row.stage()));
                }
            }
        }
        check(differences, "durable rows changed or disappeared", prefix(barrier.rows(), exit.rows())
                && prefix(exit.rows(), end.rows()));
        var target = end.rows().stream().filter(r -> r.id().equals("target") && r.stage().equals("start")).toList();
        check(differences, "old did not start target once; retry not on replacement",
                !target.isEmpty() && old.matches(target.getFirst()) &&
                        (scenario.grace == 45 ? target.size() == 1
                                : target.size() == 2 && replacement.matches(target.get(1))));
        return differences.stream().distinct().toList();
    }

    private static boolean prefix(List<Row> before, List<Row> after) {
        return after.size() >= before.size() && after.subList(0, before.size()).equals(before);
    }

    private static boolean once(Tuple row) {
        return row.starts == 1 && row.finishes == 1 && row.effects == 1;
    }

    private static void check(List<String> differences, String message, boolean value) {
        if (!value) {
            differences.add(message);
        }
    }

    /**
     * The pinned containerd logs timeout immediately before its SIGKILL path.
     * Require both records from containerd, the matching SIGTERM, and chronological journal times.
     */
    static List<JsonNode> forcedEvidence(List<String> journal, String fullId) {
        var identity = Pattern.compile("Stop container \"" + Pattern.quote(fullId)
                + "\" with signal (?:15|terminated|SIGTERM)( timed out)?(?=\"|$)");
        String kill = "Kill container \"" + fullId + "\"";
        JsonNode term = null;
        JsonNode timeout = null;
        for (var line : journal) {
            try {
                var entry = JSON.readTree(line);
                if (!entry.path("_SYSTEMD_UNIT").asText().equals("containerd.service")) {
                    continue;
                }
                String message = entry.path("MESSAGE").asText().replace("\\\"", "\"");
                var match = identity.matcher(message);
                if (match.find()) {
                    if (match.group(1) != null) {
                        if (term != null && later(entry, term)) {
                            timeout = entry;
                        }
                    } else {
                        term = entry;
                        timeout = null;
                    }
                } else if (message.contains(kill) && timeout != null && later(entry, timeout)) {
                    return List.of(term, timeout, entry);
                }
            } catch (com.fasterxml.jackson.core.JsonProcessingException e) {
                // A diagnostic line is not a journal entry and cannot be termination evidence.
            }
        }
        return List.of();
    }

    private static boolean later(JsonNode current, JsonNode earlier) {
        long first = earlier.path("__MONOTONIC_TIMESTAMP").asLong(-1);
        return first >= 0 && current.path("__MONOTONIC_TIMESTAMP").asLong(-1) >= first;
    }

    private Verdict() {}
}
