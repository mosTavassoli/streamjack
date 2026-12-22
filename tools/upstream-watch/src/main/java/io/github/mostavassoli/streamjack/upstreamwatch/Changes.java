package io.github.mostavassoli.streamjack.upstreamwatch;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.function.Function;

final class Changes {
    private Changes() {
    }

    static List<String> between(Snapshot before, Snapshot after) {
        var old = index(before.items(), Snapshot.Item::id);
        var next = index(after.items(), Snapshot.Item::id);
        var ids = new TreeSet<>(old.keySet());
        ids.addAll(next.keySet());
        List<String> changes = new ArrayList<>();
        for (var id : ids) {
            var a = old.get(id);
            var b = next.get(id);
            String prefix = id + ": ";
            if (a == null) {
                changes.add(prefix + "added (" + status(b) + ")");
            } else if (b == null) {
                changes.add(prefix + "removed");
            } else if (a.unavailable() != b.unavailable()) {
                changes.add(prefix + (b.unavailable() == null ? "available again (" + status(b) + ")" : status(b)));
            } else if (a.details() != null) {
                details(changes, prefix, a.details(), b.details());
            }
        }
        return List.copyOf(changes);
    }

    private static void details(List<String> changes, String prefix, Snapshot.Details a, Snapshot.Details b) {
        if (!a.state().equals(b.state()) || !Objects.equals(a.stateReason(), b.stateReason())) {
            changes.add(prefix + "state " + state(a) + " → " + state(b));
        }
        if (!Objects.equals(a.milestone(), b.milestone())) {
            changes.add(prefix + "milestone " + plain(a.milestone()) + " → " + plain(b.milestone()));
        }
        if (!a.labels().equals(b.labels())) {
            changes.add(prefix + "labels " + labels(a) + " → " + labels(b));
        }
        if (a.commentCount() != b.commentCount()) {
            changes.add(prefix + "comments " + a.commentCount() + " → " + b.commentCount());
        }
        var comment = b.latestMaintainerComment();
        if (!Objects.equals(a.latestMaintainerComment(), comment)) {
            changes.add(prefix + (comment == null ? "no maintainer comment" : "latest maintainer comment "
                    + comment.login() + " (" + date(comment.createdAt()) + ")"));
        }
        if (b.pull() != null) {
            pull(changes, prefix, a.pull(), b.pull());
        }
    }

    private static void pull(List<String> changes, String prefix, Snapshot.Pull a, Snapshot.Pull b) {
        if (!Objects.equals(a.mergedAt(), b.mergedAt())) {
            changes.add(prefix + (b.merged() ? "merged (" + date(b.mergedAt()) + ")" : "no longer marked merged"));
        }
        var old = index(a.reviews(), Snapshot.Review::login);
        var next = index(b.reviews(), Snapshot.Review::login);
        var reviewers = new TreeSet<>(old.keySet());
        reviewers.addAll(next.keySet());
        for (var reviewer : reviewers) {
            var review = next.get(reviewer);
            if (!Objects.equals(old.get(reviewer), review)) {
                changes.add(prefix + "review " + reviewer + (review == null ? " removed"
                        : " " + review.state() + " (" + date(review.submittedAt()) + ")"));
            }
        }
    }

    private static <K extends Comparable<K>, V> Map<K, V> index(List<V> values, Function<V, K> key) {
        Map<K, V> result = new TreeMap<>();
        values.forEach(value -> result.put(key.apply(value), value));
        return result;
    }

    private static String status(Snapshot.Item item) {
        return item.unavailable() == null ? state(item.details()) : "unavailable (" + item.unavailable().description + ")";
    }

    private static String state(Snapshot.Details details) {
        return details.stateReason() == null ? details.state() : details.state() + " (" + plain(details.stateReason()) + ")";
    }

    private static String labels(Snapshot.Details details) {
        return details.labels().isEmpty() ? "none" : String.join(", ", details.labels().stream().map(Changes::plain).toList());
    }

    private static String date(String timestamp) {
        return timestamp.substring(0, timestamp.indexOf('T'));
    }

    private static String plain(String text) {
        if (text == null) {
            return "none";
        }
        // Keep upstream labels and milestone titles as plain text in GitHub Markdown, including @mentions.
        var result = new StringBuilder();
        text.codePoints().forEach(c -> {
            if ("@<>&/`*_~$|\\[]#".indexOf(c) >= 0) {
                result.append("&#").append(c).append(';');
            } else {
                result.appendCodePoint(c);
            }
        });
        return result.toString();
    }
}
