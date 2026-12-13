package io.github.mostavassoli.streamjack.upstreamwatch;

import org.junit.jupiter.api.Test;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

import static io.github.mostavassoli.streamjack.upstreamwatch.Snapshot.Kind.ISSUE;
import static io.github.mostavassoli.streamjack.upstreamwatch.Snapshot.Kind.PULL;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class UpstreamWatchTest {

    @Test
    void acceptsTokenFormatsButRejectsHeaderBreakingCharacters() {
        assertTrue(UpstreamWatch.isHeaderSafe("ghs_abcDEF123"));
        assertTrue(UpstreamWatch.isHeaderSafe("ghs_abc.def-ghi/jkl+mn="));
        assertFalse(UpstreamWatch.isHeaderSafe("ghs_abc\r\nX-Injected: 1"));
        assertFalse(UpstreamWatch.isHeaderSafe("ghs abc"));
        assertFalse(UpstreamWatch.isHeaderSafe("ghs_é"));
    }
    private static final String ONE_REPORT = """
            ## Reports
            | Issue |
            |---|
            | [#5012](https://github.com/spring-projects/spring-kafka/issues/5012) |
            """;
    private static final Snapshot.Id ISSUE_ID = id(ISSUE, 5012);
    private static final Snapshot.Id PULL_ID = id(PULL, 5028);
    private static final String DATE = "2026-12-11T16:12:15Z";
    private static final Snapshot.Item OPEN = item(ISSUE_ID, "open", null, null, List.of(), 0, null, null);
    private static final Snapshot.Item CLOSED = item(ISSUE_ID, "closed", "completed", null, List.of(), 0, null, null);

    @Test
    void extractsAndDeduplicatesOnlyReportsTable() {
        String markdown = """
                [outside](https://github.com/org/repo/issues/1)
                ## Reports
                Intro [not a table](https://github.com/org/repo/issues/2)

                | Issue | Fix |
                | :--- | ---: |
                | [issue](https://github.com/Spring-Projects/Spring-Kafka/issues/5012#issuecomment-42) |
                | [duplicate](https://github.com/spring-projects/spring-kafka/issues/5012) |
                | [fix](https://github.com/spring-projects/spring-kafka/pull/5028#pullrequestreview-17) |
                | [repro](https://github.com/MosTavassoli/a-reproducer/issues/7) |
                | [lookalike](https://github.com/org/repo/issues/123oops) |

                [outside the table](https://github.com/org/repo/issues/3)
                ## Contributions
                | Issue |
                | --- |
                | [outside the section](https://github.com/org/repo/issues/4) |
                """;
        assertEquals(List.of(ISSUE_ID, PULL_ID), Reports.items(markdown));
    }

    @Test
    void refusesToTreatMissingTableAsEmpty() {
        assertThrows(IllegalArgumentException.class, () -> Reports.items("## Reports\nNo table"));
    }

    @Test
    void sortsItemsLabelsAndReviews() throws Exception {
        var alpha = new Snapshot.Review("alpha", "APPROVED", DATE);
        var beta = new Snapshot.Review("beta", "COMMENTED", DATE);
        var a = item(PULL_ID, "open", null, null, List.of("z", "a", "z"), 0, null,
                new Snapshot.Pull(false, null, List.of(beta, alpha)));
        var b = item(PULL_ID, "open", null, null, List.of("a", "z"), 0, null,
                new Snapshot.Pull(false, null, List.of(alpha, beta)));
        var first = snapshot(a, OPEN);
        var second = snapshot(OPEN, b);
        assertEquals(first.json(), second.json());
        assertTrue(Changes.between(first, second).isEmpty());
    }

    @Test
    void rendersTheDiffOneLinePerChange() {
        var oldReview = new Snapshot.Review("artembilan", "APPROVED", "2026-12-10T12:00:00Z");
        var review = new Snapshot.Review("artembilan", "CHANGES_REQUESTED", DATE);
        var oldPull = item(PULL_ID, "open", null, null, List.of(), 0, null,
                new Snapshot.Pull(false, null, List.of(oldReview)));
        var nextPull = item(PULL_ID, "closed", null, null, List.of(), 1,
                new Snapshot.MaintainerComment("maintainer", DATE), new Snapshot.Pull(true, DATE, List.of(review)));
        var removed = item(id(ISSUE, 100), "open", null, null, List.of(), 0, null, null);
        var added = item(id(ISSUE, 200), "open", null, null, List.of(), 0, null, null);
        var closed = item(ISSUE_ID, "closed", "completed", "4.2.1", List.of("type: bug"), 0, null, null);
        assertEquals(List.of(
                "spring-projects/spring-kafka#100: removed",
                "spring-projects/spring-kafka#200: added (open)",
                "spring-projects/spring-kafka#5012: state open → closed (completed)",
                "spring-projects/spring-kafka#5012: milestone none → 4.2.1",
                "spring-projects/spring-kafka#5012: labels none → type: bug",
                "spring-projects/spring-kafka#5028: state open → closed",
                "spring-projects/spring-kafka#5028: comments 0 → 1",
                "spring-projects/spring-kafka#5028: latest maintainer comment maintainer (2026-12-11)",
                "spring-projects/spring-kafka#5028: merged (2026-12-11)",
                "spring-projects/spring-kafka#5028: review artembilan CHANGES_REQUESTED (2026-12-11)"),
                Changes.between(snapshot(OPEN, oldPull, removed), snapshot(closed, nextPull, added)));
    }

    @Test
    void reportsUnavailabilityAndRecovery() {
        var unavailable = snapshot(new Snapshot.Item(ISSUE_ID, null, Snapshot.Unavailable.RATE_LIMITED));
        assertEquals(List.of("spring-projects/spring-kafka#5012: unavailable (rate limited)"),
                Changes.between(snapshot(OPEN), unavailable));
        assertEquals(List.of("spring-projects/spring-kafka#5012: available again (open)"),
                Changes.between(unavailable, snapshot(OPEN)));
        assertTrue(Changes.between(unavailable, unavailable).isEmpty());
    }

    @Test
    void roundTripsHiddenSnapshotAndEscapesHtmlBoundaries() throws Exception {
        String untrusted = "--><img src=x>@someone";
        var current = snapshot(item(ISSUE_ID, "open", null, untrusted, List.of(untrusted), 0, null, null));
        String body = current.issueBody();
        assertEquals(current, Snapshot.fromIssueBody(body.replace("\n", "\r\n")).orElseThrow());
        assertFalse(body.contains("<img"));
        String changes = String.join("\n", Changes.between(snapshot(OPEN), current));
        assertFalse(changes.contains("<img"));
        assertFalse(changes.contains("@someone"));
    }

    @Test
    void ignoresMissingGarbledOrInvalidSnapshots() {
        assertTrue(Snapshot.fromIssueBody(null).isEmpty());
        assertTrue(Snapshot.fromIssueBody("none").isEmpty());
        assertTrue(Snapshot.fromIssueBody("<!-- upstream-watch-snapshot\n{bad} -->").isEmpty());
        assertTrue(Snapshot.fromIssueBody("<!-- upstream-watch-snapshot\n{\"items\":[{\"id\":null}]} -->").isEmpty());
        assertTrue(Snapshot.fromIssueBody("<!-- upstream-watch-snapshot\n{\"items\":[]}").isEmpty());
    }

    @Test
    void createsBaselineThenDoesNothingOnSameSnapshot() throws Exception {
        var client = new Fake();
        assertTrue(run(client, true).contains("Created tracking issue"));
        assertEquals(List.of("ensure label", "create issue"), client.writes);
        assertEquals(snapshot(OPEN), Snapshot.fromIssueBody(client.issue.body()).orElseThrow());
        client.writes.clear();
        assertTrue(run(client, true).contains("No changes"));
        assertTrue(client.writes.isEmpty());
    }

    @Test
    void commentsOnceAndUpdatesBodyOnChange() throws Exception {
        var client = withBaseline();
        client.item = CLOSED;
        run(client, true);
        assertEquals(List.of("comment 7", "update 7"), client.writes);
        assertTrue(client.comment.contains("#5012: state open → closed (completed)"));
        assertTrue(client.comment.contains("Update docs/upstream.md by hand "
                + "(status ladder: reported → confirmed → fix merged → fixed in a release)."));
        assertEquals(snapshot(CLOSED), Snapshot.fromIssueBody(client.issue.body()).orElseThrow());
    }

    @Test
    void replacesGarbledBaselineWithoutComment() throws Exception {
        var client = new Fake();
        client.issue = new GitHubClient.TrackingIssue(7, "<!-- upstream-watch-snapshot\n{bad} -->");
        run(client, true);
        assertEquals(List.of("update 7"), client.writes);
        assertEquals(snapshot(OPEN), Snapshot.fromIssueBody(client.issue.body()).orElseThrow());
    }

    @Test
    void dryRunPrintsSnapshotAndDiffButNeverWrites() throws Exception {
        var client = new Fake();
        assertTrue(run(client, false).contains("no tracking issue"));
        assertTrue(client.writes.isEmpty());
        client = withBaseline();
        client.item = CLOSED;
        String output = run(client, false);
        assertTrue(output.contains(snapshot(CLOSED).json()));
        assertTrue(output.contains("#5012: state open → closed (completed)"));
        assertTrue(client.writes.isEmpty());
    }

    private static Snapshot.Id id(Snapshot.Kind kind, long number) {
        return new Snapshot.Id("spring-projects/spring-kafka", kind, number);
    }

    private static Snapshot.Item item(Snapshot.Id id, String state, String reason, String milestone, List<String> labels,
                                      long comments, Snapshot.MaintainerComment maintainer, Snapshot.Pull pull) {
        return new Snapshot.Item(id, new Snapshot.Details(state, reason, milestone, labels, comments, maintainer, pull), null);
    }

    private static Snapshot snapshot(Snapshot.Item... items) {
        return new Snapshot(List.of(items));
    }

    private static String run(Fake client, boolean write) throws Exception {
        var buffer = new ByteArrayOutputStream();
        try (var out = new PrintStream(buffer, false, StandardCharsets.UTF_8)) {
            UpstreamWatch.run(client, ONE_REPORT, write, out);
        }
        return buffer.toString(StandardCharsets.UTF_8);
    }

    private static Fake withBaseline() throws Exception {
        var client = new Fake();
        client.issue = new GitHubClient.TrackingIssue(7, snapshot(OPEN).issueBody());
        return client;
    }

    private static final class Fake implements GitHubClient {
        final List<String> writes = new ArrayList<>();
        Snapshot.Item item = OPEN;
        TrackingIssue issue;
        String comment;

        @Override
        public Snapshot.Item fetch(Snapshot.Id id) {
            assertEquals(ISSUE_ID, id);
            return item;
        }

        @Override
        public Optional<TrackingIssue> trackingIssue() {
            return Optional.ofNullable(issue);
        }

        @Override
        public void ensureLabel() {
            writes.add("ensure label");
        }

        @Override
        public void createIssue(String body) {
            writes.add("create issue");
            issue = new TrackingIssue(7, body);
        }

        @Override
        public void updateIssue(long number, String body) {
            writes.add("update " + number);
            issue = new TrackingIssue(number, body);
        }

        @Override
        public void comment(long number, String body) {
            writes.add("comment " + number);
            comment = body;
        }
    }
}
