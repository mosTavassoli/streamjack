package io.github.mostavassoli.streamjack.upstreamwatch;

import java.util.List;
import java.util.TreeSet;
import java.util.regex.Pattern;

final class Reports {
    private static final Pattern HEADING = Pattern.compile("^ {0,3}#{1,6}\\s+.*");
    private static final Pattern TABLE_RULE = Pattern.compile("\\|(?:\\s*:?-{3,}:?\\s*\\|)+");
    private static final Pattern LINK = Pattern.compile(
            "(?<![\\w/])https://github\\.com/([a-z0-9-]+/[a-z0-9_.-]+)/(issues|pull)/([1-9][0-9]*)"
                    + "(?=$|[\\s)#?>\\],])", Pattern.CASE_INSENSITIVE);

    private Reports() {
    }

    static List<Snapshot.Id> items(String markdown) {
        List<String> lines = markdown.lines().map(String::strip).toList();
        int heading = lines.indexOf("## Reports");
        if (heading >= 0) {
            for (int i = heading + 1; i + 1 < lines.size() && !HEADING.matcher(lines.get(i)).matches(); i++) {
                if (lines.get(i).startsWith("|") && TABLE_RULE.matcher(lines.get(i + 1)).matches()) {
                    return rows(lines, i + 2);
                }
            }
        }
        // Do not turn a missing or renamed table into a mass removal.
        throw new IllegalArgumentException("Reports table not found in docs/upstream.md");
    }

    private static List<Snapshot.Id> rows(List<String> lines, int start) {
        var ids = new TreeSet<Snapshot.Id>();
        for (int i = start; i < lines.size() && lines.get(i).startsWith("|"); i++) {
            var matches = LINK.matcher(lines.get(i));
            while (matches.find()) {
                String repository = matches.group(1);
                if (!repository.regionMatches(true, 0, "mosTavassoli/", 0, "mosTavassoli/".length())) {
                    var kind = matches.group(2).equalsIgnoreCase("pull") ? Snapshot.Kind.PULL : Snapshot.Kind.ISSUE;
                    ids.add(new Snapshot.Id(repository, kind, Long.parseLong(matches.group(3))));
                }
            }
        }
        return List.copyOf(ids);
    }
}
