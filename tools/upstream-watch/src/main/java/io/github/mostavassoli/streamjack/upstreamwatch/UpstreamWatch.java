package io.github.mostavassoli.streamjack.upstreamwatch;

import java.io.IOException;
import java.io.PrintStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

public final class UpstreamWatch {
    private static final String REMINDER = "Update docs/upstream.md by hand "
            + "(status ladder: reported → confirmed → fix merged → fixed in a release).";

    private UpstreamWatch() {
    }

    /** Token formats change, so only reject characters that could break the Authorization header. */
    static boolean isHeaderSafe(String token) {
        return token.chars().allMatch(c -> c > 0x20 && c < 0x7f);
    }

    public static void main(String[] args) throws IOException, InterruptedException {
        boolean write = Arrays.equals(args, new String[]{"--write"});
        if (!write && args.length != 0 && !Arrays.equals(args, new String[]{"--dry-run"})) {
            throw new IllegalArgumentException("Usage: upstream-watch [--dry-run | --write]");
        }
        String repository = Snapshot.repository(System.getenv("GITHUB_REPOSITORY"));
        String token = System.getenv("GITHUB_TOKEN");
        if (token != null && !token.isBlank() && !isHeaderSafe(token)) {
            throw new IllegalArgumentException("Invalid GITHUB_TOKEN");
        }
        if (write && (token == null || token.isBlank())) {
            throw new IllegalArgumentException("--write requires GITHUB_TOKEN");
        }
        run(GitHubRestClient.connect(repository, token), Files.readString(Path.of("docs/upstream.md")), write, System.out);
    }

    static void run(GitHubClient client, String markdown, boolean write, PrintStream out)
            throws IOException, InterruptedException {
        var ids = Reports.items(markdown);
        var trackingIssue = client.trackingIssue();
        var before = trackingIssue.flatMap(issue -> Snapshot.fromIssueBody(issue.body()));
        var items = new ArrayList<Snapshot.Item>();
        for (var id : ids) {
            items.add(client.fetch(id));
        }
        var current = new Snapshot(items);
        List<String> changes = before.map(snapshot -> Changes.between(snapshot, current)).orElse(List.of());
        out.println("Upstream items: " + current.items().size());
        if (!write) {
            out.println(current.json());
            if (trackingIssue.isEmpty()) {
                out.println("no tracking issue");
            } else if (before.isEmpty()) {
                out.println("no valid tracking snapshot; would save baseline");
            } else {
                report(out, changes);
            }
        } else if (trackingIssue.isEmpty()) {
            client.ensureLabel();
            client.createIssue(current.issueBody());
            out.println("Created tracking issue with baseline");
        } else {
            long number = trackingIssue.orElseThrow().number();
            if (before.isEmpty()) {
                client.updateIssue(number, current.issueBody());
                out.println("Saved baseline in tracking issue #" + number);
            } else {
                if (!changes.isEmpty()) {
                    // Report before advancing the snapshot so a failed comment cannot silently eat changes.
                    String body = current.issueBody();
                    client.comment(number, "- " + String.join("\n- ", changes) + "\n\n" + REMINDER);
                    client.updateIssue(number, body);
                }
                report(out, changes);
            }
        }
    }

    private static void report(PrintStream out, List<String> changes) {
        if (changes.isEmpty()) {
            out.println("No changes");
        } else {
            changes.forEach(out::println);
        }
    }
}
