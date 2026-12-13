package io.github.mostavassoli.streamjack.upstreamwatch;

import com.fasterxml.jackson.databind.JsonNode;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpHeaders;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.time.Instant;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static io.github.mostavassoli.streamjack.upstreamwatch.Snapshot.JSON;

final class GitHubRestClient implements GitHubClient {
    private static final String API = "https://api.github.com";
    private static final Set<String> MAINTAINERS = Set.of("OWNER", "MEMBER", "COLLABORATOR");

    @FunctionalInterface
    interface Transport {
        Response send(String method, String path, Object body, boolean authenticated)
                throws IOException, InterruptedException;
    }

    record Response(int status, HttpHeaders headers, String body) {
        boolean hasNext() {
            return headers.allValues("Link").stream().anyMatch(link -> link.contains("; rel=\"next\""));
        }

        Snapshot.Unavailable failure() {
            if (status == 429 || (status == 403 && (headers.firstValue("X-RateLimit-Remaining").orElse("").equals("0")
                    || headers.firstValue("Retry-After").isPresent()))) {
                return Snapshot.Unavailable.RATE_LIMITED;
            }
            return switch (status) {
                case 403 -> Snapshot.Unavailable.FORBIDDEN;
                case 404 -> Snapshot.Unavailable.NOT_FOUND;
                default -> Snapshot.Unavailable.REQUEST_FAILED;
            };
        }

        void expect(int expected) throws ApiFailure {
            if (status != expected) {
                throw new ApiFailure(failure(), status);
            }
        }
    }

    private static final class ApiFailure extends IOException {
        private static final long serialVersionUID = 1L;
        private final Snapshot.Unavailable unavailable;

        ApiFailure(Snapshot.Unavailable unavailable, int status) {
            super("GitHub API: HTTP " + status + " (" + unavailable.description + ")");
            this.unavailable = unavailable;
        }
    }

    private final String trackingRepo;
    private final Transport transport;

    GitHubRestClient(String trackingRepo, Transport transport) {
        this.trackingRepo = repoPath(Snapshot.repository(trackingRepo));
        this.transport = transport;
    }

    static GitHubRestClient connect(String trackingRepo, String token) {
        var client = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(15)).build();
        return new GitHubRestClient(trackingRepo, (method, path, body, authenticated) -> {
            var request = HttpRequest.newBuilder(URI.create(API + path))
                    .timeout(Duration.ofSeconds(30))
                    .header("Accept", "application/vnd.github+json")
                    .header("X-GitHub-Api-Version", "2022-11-28")
                    .header("User-Agent", "streamjack-upstream-watch");
            if (authenticated && token != null && !token.isBlank()) {
                request.header("Authorization", "Bearer " + token);
            }
            if (body != null) {
                request.header("Content-Type", "application/json");
            }
            var response = client.send(request.method(method, body == null ? HttpRequest.BodyPublishers.noBody()
                    : HttpRequest.BodyPublishers.ofString(JSON.writeValueAsString(body))).build(),
                    HttpResponse.BodyHandlers.ofString());
            return new Response(response.statusCode(), response.headers(), response.body());
        });
    }

    @Override
    public Snapshot.Item fetch(Snapshot.Id id) throws InterruptedException {
        try {
            String repo = repoPath(id.repository());
            String path = repo + "/issues/" + id.number();
            JsonNode issue = read(path, true);
            if (number(issue, "number") != id.number() || issue.has("pull_request") != (id.kind() == Snapshot.Kind.PULL)) {
                throw invalid();
            }
            long count = number(issue, "comments");
            JsonNode milestone = required(issue, "milestone");
            List<String> labels = new ArrayList<>();
            for (JsonNode label : array(required(issue, "labels"))) {
                labels.add(text(label, "name"));
            }
            var details = new Snapshot.Details(text(issue, "state"), optionalText(issue, "state_reason"),
                    milestone.isNull() ? null : text(milestone, "title"), labels, count,
                    count == 0 ? null : latestComment(pages(path + "/comments?", true)),
                    id.kind() == Snapshot.Kind.PULL ? pull(repo + "/pulls/" + id.number(), id.number()) : null);
            return new Snapshot.Item(id, details, null);
        } catch (ApiFailure e) {
            return unavailable(id, e.unavailable);
        } catch (IllegalArgumentException | DateTimeParseException | com.fasterxml.jackson.core.JsonProcessingException e) {
            return unavailable(id, Snapshot.Unavailable.INVALID_RESPONSE);
        } catch (IOException e) {
            return unavailable(id, Snapshot.Unavailable.REQUEST_FAILED);
        }
    }

    private static Snapshot.Item unavailable(Snapshot.Id id, Snapshot.Unavailable reason) {
        return new Snapshot.Item(id, null, reason);
    }

    private Snapshot.Pull pull(String path, long number) throws IOException, InterruptedException {
        JsonNode pull = read(path, true);
        JsonNode merged = required(pull, "merged");
        if (!merged.isBoolean() || number(pull, "number") != number) {
            throw invalid();
        }
        Map<String, Snapshot.Review> latest = new HashMap<>();
        for (JsonNode node : pages(path + "/reviews?", true)) {
            String state = text(node, "state");
            JsonNode user = required(node, "user");
            if (state.equals("PENDING") || user.isNull()) {
                continue; // An unsubmitted review or a deleted account has no attributable review state.
            }
            var review = new Snapshot.Review(text(user, "login"), state, text(node, "submitted_at"));
            latest.merge(review.login(), review, (old, next) -> newer(old.submittedAt(), next.submittedAt()) ? next : old);
        }
        return new Snapshot.Pull(merged.booleanValue(), nullableText(required(pull, "merged_at")),
                List.copyOf(latest.values()));
    }

    private static Snapshot.MaintainerComment latestComment(List<JsonNode> nodes) {
        Snapshot.MaintainerComment latest = null;
        for (JsonNode node : nodes) {
            JsonNode user = required(node, "user");
            if (MAINTAINERS.contains(text(node, "author_association")) && !user.isNull()) {
                var comment = new Snapshot.MaintainerComment(text(user, "login"), text(node, "created_at"));
                if (latest == null || newer(latest.createdAt(), comment.createdAt())) {
                    latest = comment;
                }
            }
        }
        return latest;
    }

    private static boolean newer(String previous, String candidate) {
        return !Instant.parse(candidate).isBefore(Instant.parse(previous));
    }

    @Override
    public Optional<TrackingIssue> trackingIssue() throws IOException, InterruptedException {
        TrackingIssue found = null;
        try {
            for (JsonNode issue : pages(trackingRepo + "/issues?state=all&labels=" + LABEL + "&", false)) {
                if (!issue.has("pull_request") && TITLE.equals(text(issue, "title"))) {
                    if (found != null) {
                        throw new IOException("Multiple issues match the upstream-watch tracking issue");
                    }
                    found = new TrackingIssue(number(issue, "number"), nullableText(required(issue, "body")));
                    if (found.number() == 0) {
                        throw invalid();
                    }
                }
            }
        } catch (IllegalArgumentException | com.fasterxml.jackson.core.JsonProcessingException e) {
            throw new IOException("Invalid response when looking for the upstream-watch tracking issue");
        }
        return Optional.ofNullable(found);
    }

    @Override
    public void ensureLabel() throws IOException, InterruptedException {
        Response response = transport.send("GET", trackingRepo + "/labels/" + LABEL, null, true);
        if (response.status() == 404) {
            send("POST", trackingRepo + "/labels", Map.of(
                    "name", LABEL, "color", "1d76db", "description", "Weekly updates on upstream reports"), 201);
        } else {
            response.expect(200);
        }
    }

    @Override
    public void createIssue(String body) throws IOException, InterruptedException {
        send("POST", trackingRepo + "/issues", Map.of("title", TITLE, "labels", List.of(LABEL), "body", body), 201);
    }

    @Override
    public void updateIssue(long number, String body) throws IOException, InterruptedException {
        send("PATCH", trackingRepo + "/issues/" + number, Map.of("body", body), 200);
    }

    @Override
    public void comment(long number, String body) throws IOException, InterruptedException {
        send("POST", trackingRepo + "/issues/" + number + "/comments", Map.of("body", body), 201);
    }

    private void send(String method, String path, Object body, int expected) throws IOException, InterruptedException {
        transport.send(method, path, body, true).expect(expected);
    }

    private Response get(String path, boolean upstream) throws IOException, InterruptedException {
        Response response = transport.send("GET", path, null, true);
        // Actions installation tokens can lack access to other repositories. Try the public route only there.
        if (upstream && (response.failure() == Snapshot.Unavailable.FORBIDDEN || response.status() == 404)) {
            Response publicResponse = transport.send("GET", path, null, false);
            if (publicResponse.status() == 200 || publicResponse.failure() == Snapshot.Unavailable.RATE_LIMITED) {
                response = publicResponse;
            }
        }
        response.expect(200);
        return response;
    }

    private JsonNode read(String path, boolean upstream) throws IOException, InterruptedException {
        return JSON.readTree(get(path, upstream).body());
    }

    private List<JsonNode> pages(String query, boolean upstream) throws IOException, InterruptedException {
        List<JsonNode> result = new ArrayList<>();
        // Follow the pagination signal, never the URL from a response header.
        for (int page = 1; page <= 100; page++) {
            Response response = get(query + "per_page=100&page=" + page, upstream);
            array(JSON.readTree(response.body())).forEach(result::add);
            if (!response.hasNext()) {
                return result;
            }
        }
        throw new IOException("GitHub response exceeded the pagination limit");
    }

    private static String repoPath(String repo) {
        return "/repos/" + repo;
    }

    private static IllegalArgumentException invalid() {
        return new IllegalArgumentException("Invalid GitHub response");
    }

    private static JsonNode required(JsonNode object, String field) {
        if (object == null || !object.isObject() || !object.has(field)) {
            throw invalid();
        }
        return object.get(field);
    }

    private static JsonNode array(JsonNode node) {
        if (node == null || !node.isArray()) {
            throw invalid();
        }
        return node;
    }

    private static long number(JsonNode node, String field) {
        JsonNode value = required(node, field);
        if (!value.isIntegralNumber() || !value.canConvertToLong() || value.longValue() < 0) {
            throw invalid();
        }
        return value.longValue();
    }

    private static String text(JsonNode node, String field) {
        JsonNode value = required(node, field);
        if (!value.isTextual()) {
            throw invalid();
        }
        return value.textValue();
    }

    private static String optionalText(JsonNode node, String field) {
        return node.has(field) ? nullableText(node.get(field)) : null;
    }

    private static String nullableText(JsonNode value) {
        if (!value.isNull() && !value.isTextual()) {
            throw invalid();
        }
        return value.textValue();
    }
}
