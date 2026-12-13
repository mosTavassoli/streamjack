package io.github.mostavassoli.streamjack.upstreamwatch;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.MapperFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.databind.json.JsonMapper;

import java.time.Instant;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.regex.Pattern;

record Snapshot(List<Item> items) {
    static final ObjectMapper JSON = JsonMapper.builder()
            .enable(MapperFeature.SORT_PROPERTIES_ALPHABETICALLY)
            .disable(MapperFeature.ALLOW_COERCION_OF_SCALARS)
            .enable(DeserializationFeature.FAIL_ON_MISSING_CREATOR_PROPERTIES,
                    DeserializationFeature.FAIL_ON_NULL_FOR_PRIMITIVES,
                    DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
            .disable(DeserializationFeature.ACCEPT_FLOAT_AS_INT)
            .enable(SerializationFeature.INDENT_OUTPUT)
            .build();
    private static final String MARKER = "<!-- upstream-watch-snapshot\n";
    private static final Pattern REPOSITORY = Pattern.compile("[a-zA-Z0-9-]+/[a-zA-Z0-9_.-]+");
    private static final Pattern LOGIN = Pattern.compile("[a-zA-Z0-9_-]+(?:\\[bot\\])?");

    Snapshot {
        items = items.stream().sorted(Comparator.comparing(Item::id)).toList();
        distinct(items.stream().map(Item::id).toList());
    }

    String json() throws JsonProcessingException {
        return JSON.writeValueAsString(this);
    }

    String issueBody() throws JsonProcessingException {
        // Literal angle brackets cannot inject an HTML comment boundary.
        return "This issue tracks changes to the GitHub issues and pull requests in `docs/upstream.md`.\n"
                + "The weekly watch posts changes here. A human updates the table.\n\n"
                + MARKER + json().replace("<", "\\u003c").replace(">", "\\u003e") + "\n-->";
    }

    static Optional<Snapshot> fromIssueBody(String body) {
        if (body == null) {
            return Optional.empty();
        }
        String normalized = body.replace("\r\n", "\n");
        int start = normalized.indexOf(MARKER);
        if (start < 0 || normalized.indexOf(MARKER, start + MARKER.length()) >= 0) {
            return Optional.empty();
        }
        start += MARKER.length();
        int end = normalized.indexOf("-->", start);
        if (end < 0) {
            return Optional.empty();
        }
        try {
            return Optional.ofNullable(JSON.readValue(normalized.substring(start, end), Snapshot.class));
        } catch (JsonProcessingException e) {
            return Optional.empty();
        }
    }

    static String repository(String value) {
        if (value == null || !REPOSITORY.matcher(value).matches()
                || value.endsWith("/.") || value.endsWith("/..")) {
            throw new IllegalArgumentException("Expected a GitHub repository in owner/name form");
        }
        return value;
    }

    enum Kind { ISSUE, PULL }

    enum Unavailable {
        NOT_FOUND("not found"), FORBIDDEN("forbidden"), RATE_LIMITED("rate limited"),
        INVALID_RESPONSE("invalid response"), REQUEST_FAILED("request failed");

        final String description;

        Unavailable(String description) {
            this.description = description;
        }
    }

    record Id(String repository, Kind kind, long number) implements Comparable<Id> {
        Id {
            repository = Snapshot.repository(repository).toLowerCase(Locale.ROOT);
            Objects.requireNonNull(kind);
            require(number > 0);
        }

        @Override
        public int compareTo(Id other) {
            int byRepo = repository.compareTo(other.repository);
            if (byRepo != 0) {
                return byRepo;
            }
            int byNumber = Long.compare(number, other.number);
            return byNumber != 0 ? byNumber : kind.compareTo(other.kind);
        }

        @Override
        public String toString() {
            return repository + "#" + number;
        }
    }

    record MaintainerComment(String login, String createdAt) {
        MaintainerComment {
            require(LOGIN.matcher(login).matches());
            createdAt = Instant.parse(createdAt).toString();
        }
    }

    record Review(String login, String state, String submittedAt) {
        Review {
            require(LOGIN.matcher(login).matches());
            require(Set.of("APPROVED", "CHANGES_REQUESTED", "COMMENTED", "DISMISSED").contains(state));
            submittedAt = Instant.parse(submittedAt).toString();
        }
    }

    record Pull(boolean merged, String mergedAt, List<Review> reviews) {
        Pull {
            require(merged == (mergedAt != null));
            if (mergedAt != null) {
                mergedAt = Instant.parse(mergedAt).toString();
            }
            reviews = reviews.stream().sorted(Comparator.comparing(Review::login)).toList();
            distinct(reviews.stream().map(Review::login).toList());
        }
    }

    record Details(String state, String stateReason, String milestone, List<String> labels, long commentCount,
                   MaintainerComment latestMaintainerComment, Pull pull) {
        Details {
            require(Set.of("open", "closed").contains(state));
            require(commentCount >= 0);
            if (stateReason != null) {
                text(stateReason);
            }
            if (milestone != null) {
                text(milestone);
            }
            labels = labels.stream().map(Snapshot::text).distinct().sorted().toList();
        }
    }

    record Item(Id id, Details details, Unavailable unavailable) {
        Item {
            Objects.requireNonNull(id);
            require((details == null) != (unavailable == null));
            if (details != null) {
                require((id.kind() == Kind.PULL) == (details.pull() != null));
            }
        }
    }

    private static String text(String value) {
        require(!value.isBlank() && value.length() <= 1024 && value.codePoints().noneMatch(
                c -> Character.isISOControl(c) || Character.getType(c) == Character.FORMAT
                        || c == 0x2028 || c == 0x2029));
        return value;
    }

    private static void distinct(List<?> values) {
        require(new HashSet<>(values).size() == values.size());
    }

    private static void require(boolean valid) {
        if (!valid) {
            throw new IllegalArgumentException("Invalid snapshot field");
        }
    }
}
