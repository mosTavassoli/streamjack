package io.github.mostavassoli.streamjack.upstreamwatch;

import java.io.IOException;
import java.util.Optional;

interface GitHubClient {
    String TITLE = "Upstream status watch";
    String LABEL = "upstream-watch";

    record TrackingIssue(long number, String body) {
    }

    Snapshot.Item fetch(Snapshot.Id id) throws InterruptedException;

    Optional<TrackingIssue> trackingIssue() throws IOException, InterruptedException;

    void ensureLabel() throws IOException, InterruptedException;

    void createIssue(String body) throws IOException, InterruptedException;

    void updateIssue(long number, String body) throws IOException, InterruptedException;

    void comment(long number, String body) throws IOException, InterruptedException;
}
