package io.github.mostavassoli.streamjack.upstreamwatch;

import org.junit.jupiter.api.Test;

import java.net.http.HttpHeaders;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertIterableEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class GitHubRestClientTest {
    private static final String REPO = "/repos/org/upstream";
    private static final String TRACKING = "/repos/org/tracking";
    private static final String QUERY = "per_page=100&page=";
    private static final Snapshot.Id PULL = new Snapshot.Id("org/upstream", Snapshot.Kind.PULL, 2);
    private static final Snapshot.Id ISSUE = new Snapshot.Id("org/upstream", Snapshot.Kind.ISSUE, 1);
    private static final Map<String, List<String>> HAS_NEXT =
            Map.of("Link", List.of("<https://untrusted.invalid/never-follow>; rel=\"next\""));

    @Test
    void selectsLatestAttributableMetadataAcrossPagesAndNeverCopiesBodies() throws Exception {
        var client = client((method, path, body, auth) -> {
            assertEquals("GET", method);
            assertTrue(auth);
            assertNull(body);
            return switch (path) {
                case REPO + "/issues/2" -> ok("""
                        {"number":2,"pull_request":{},"state":"open","state_reason":null,"milestone":{"title":"v2"},
                        "comments":3,"labels":[{"name":"bug"}],"body":"SECRET-ISSUE"}
                        """);
                case REPO + "/issues/2/comments?" + QUERY + "1" -> response(200, HAS_NEXT, """
                        [{"user":{"login":"maintainer-old"},"created_at":"2026-12-10T01:00:00Z",
                          "author_association":"OWNER","body":"SECRET-OLD"}]
                        """);
                case REPO + "/issues/2/comments?" + QUERY + "2" -> ok("""
                        [{"user":{"login":"maintainer-new"},"created_at":"2026-12-11T01:00:00Z",
                          "author_association":"COLLABORATOR","body":"SECRET-COMMENT"},
                         {"user":{"login":"outsider"},"created_at":"2026-12-12T01:00:00Z",
                          "author_association":"CONTRIBUTOR","body":"SECRET-OUTSIDE"}]
                        """);
                case REPO + "/pulls/2" -> ok("""
                        {"number":2,"merged":false,"merged_at":null,"body":"SECRET-PULL"}
                        """);
                case REPO + "/pulls/2/reviews?" + QUERY + "1" -> response(200, HAS_NEXT, """
                        [{"user":{"login":"reviewer"},"state":"COMMENTED","submitted_at":"2026-12-10T02:00:00Z",
                          "body":"SECRET-REVIEW-OLD"}]
                        """);
                case REPO + "/pulls/2/reviews?" + QUERY + "2" -> ok("""
                        [{"user":{"login":"reviewer"},"state":"CHANGES_REQUESTED","submitted_at":"2026-12-11T02:00:00Z",
                          "body":"SECRET-REVIEW"},
                         {"user":{"login":"reviewer"},"state":"PENDING","submitted_at":null,"body":"SECRET-PENDING"},
                         {"user":{"login":"other[bot]"},"state":"APPROVED","submitted_at":"2026-12-09T01:00:00Z"}]
                        """);
                default -> throw new AssertionError(path);
            };
        });
        var fetched = client.fetch(PULL);
        assertNull(fetched.unavailable());
        var details = fetched.details();
        assertEquals(new Snapshot.MaintainerComment("maintainer-new", "2026-12-11T01:00:00Z"),
                details.latestMaintainerComment());
        assertEquals(List.of(
                new Snapshot.Review("other[bot]", "APPROVED", "2026-12-09T01:00:00Z"),
                new Snapshot.Review("reviewer", "CHANGES_REQUESTED", "2026-12-11T02:00:00Z")),
                details.pull().reviews());
        assertEquals("v2", details.milestone());
        assertEquals(List.of("bug"), details.labels());
        assertEquals(3, details.commentCount());
        var snapshot = new Snapshot(List.of(fetched));
        assertFalse(snapshot.json().contains("SECRET"));
        assertFalse(snapshot.issueBody().contains("SECRET"));
        assertTrue(Changes.between(new Snapshot(List.of()), snapshot).stream().noneMatch(line -> line.contains("SECRET")));
    }

    @Test
    void recordsNotFoundForbiddenAndRateLimits() throws Exception {
        checkUnavailable(404, Map.of(), Snapshot.Unavailable.NOT_FOUND);
        checkUnavailable(403, Map.of(), Snapshot.Unavailable.FORBIDDEN);
        checkUnavailable(403, Map.of("x-ratelimit-remaining", List.of("0")), Snapshot.Unavailable.RATE_LIMITED);
        checkUnavailable(403, Map.of("Retry-After", List.of("60")), Snapshot.Unavailable.RATE_LIMITED);
        checkUnavailable(429, Map.of(), Snapshot.Unavailable.RATE_LIMITED);
    }

    @Test
    void triesAnonymousReadsWhenUpstreamPermissionsDenyTheToken() throws Exception {
        List<Boolean> authAttempts = new ArrayList<>();
        var client = client((method, path, body, auth) -> {
            assertEquals(REPO + "/issues/1", path);
            authAttempts.add(auth);
            return auth ? response(403, Map.of(), "{}") : ok("""
                    {"number":1,"state":"closed","state_reason":"completed","milestone":null,"comments":0,"labels":[]}
                    """);
        });
        assertEquals("completed", client.fetch(ISSUE).details().stateReason());
        assertEquals(List.of(true, false), authAttempts);
    }

    @Test
    void treatsMalformedMetadataAsUnavailable() throws Exception {
        var wrongType = client((method, path, body, auth) -> ok("""
                {"number":1,"state":"open","milestone":null,"comments":"0","labels":[]}
                """));
        var invalidDate = client((method, path, body, auth) -> path.endsWith("/issues/1") ? ok("""
                {"number":1,"state":"open","milestone":null,"comments":1,"labels":[]}
                """) : ok("""
                [{"user":{"login":"maintainer"},"author_association":"MEMBER","created_at":"yesterday"}]
                """));
        assertEquals(Snapshot.Unavailable.INVALID_RESPONSE, wrongType.fetch(ISSUE).unavailable());
        assertEquals(Snapshot.Unavailable.INVALID_RESPONSE, invalidDate.fetch(ISSUE).unavailable());
    }

    @Test
    void filtersTrackingIssuesByLabelAndExactTitleIgnoringPulls() throws Exception {
        String query = TRACKING + "/issues?state=all&labels=upstream-watch&" + QUERY;
        var client = client((method, path, body, auth) -> {
            assertEquals("GET", method);
            assertTrue(auth);
            return switch (path) {
                case TRACKING + "/issues?state=all&labels=upstream-watch&" + QUERY + "1" ->
                        response(200, HAS_NEXT, """
                                [{"number":1,"title":"Upstream status watch","pull_request":{}},
                                 {"number":2,"title":"Old Upstream status watch"}]
                                """);
                case TRACKING + "/issues?state=all&labels=upstream-watch&" + QUERY + "2" -> ok("""
                        [{"number":3,"title":"Upstream status watch","body":"previous snapshot"}]
                        """);
                default -> throw new AssertionError("Expected page at " + query + " but got " + path);
            };
        });
        assertEquals(new GitHubClient.TrackingIssue(3, "previous snapshot"), client.trackingIssue().orElseThrow());
    }

    @Test
    void doesNotMistakeInaccessibleTrackingRepositoryForAMissingIssue() {
        var client = client((method, path, body, auth) -> {
            assertTrue(auth);
            return response(403, Map.of(), "{}");
        });
        assertThrows(java.io.IOException.class, client::trackingIssue);
    }

    @Test
    void writesOnlyToTrackingRepositoryAndCreatesLabelOnlyIfMissing() throws Exception {
        List<String> operations = new ArrayList<>();
        var client = client((method, path, body, auth) -> {
            assertTrue(auth);
            operations.add(method + " " + path);
            return switch (method) {
                case "GET" -> response(404, Map.of(), "{}");
                case "PATCH" -> ok("{}");
                case "POST" -> response(201, Map.of(), "{}");
                default -> throw new AssertionError(method);
            };
        });
        client.ensureLabel();
        client.createIssue("baseline");
        client.comment(7, "changes");
        client.updateIssue(7, "snapshot");
        assertIterableEquals(List.of("GET " + TRACKING + "/labels/upstream-watch", "POST " + TRACKING + "/labels",
                "POST " + TRACKING + "/issues", "POST " + TRACKING + "/issues/7/comments",
                "PATCH " + TRACKING + "/issues/7"), operations);
        client((method, path, body, auth) -> {
            assertEquals("GET", method);
            return ok("{}");
        }).ensureLabel();
    }

    private static void checkUnavailable(int status, Map<String, List<String>> headers, Snapshot.Unavailable reason)
            throws InterruptedException {
        var client = client((method, path, body, auth) -> {
            if (reason == Snapshot.Unavailable.RATE_LIMITED) {
                assertTrue(auth); // Do not retry unauthenticated when rate limited.
            }
            return response(status, headers, "{}");
        });
        var item = client.fetch(ISSUE);
        assertNull(item.details());
        assertEquals(reason, item.unavailable());
    }

    private static GitHubRestClient client(GitHubRestClient.Transport transport) {
        return new GitHubRestClient("org/tracking", transport);
    }

    private static GitHubRestClient.Response ok(String body) {
        return response(200, Map.of(), body);
    }

    private static GitHubRestClient.Response response(int status, Map<String, List<String>> headers, String body) {
        return new GitHubRestClient.Response(status, HttpHeaders.of(headers, (name, value) -> true), body);
    }
}
