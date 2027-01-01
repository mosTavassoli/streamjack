package io.github.mostavassoli.streamjack.ciroute;

import io.github.mostavassoli.streamjack.ciroute.CiRoute.Decision;
import io.github.mostavassoli.streamjack.ciroute.CiRoute.Event;
import io.github.mostavassoli.streamjack.ciroute.CiRoute.Mode;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Uses real Git repositories and made-up answers from GitHub. */
class CiRouteTest {
    private static final String REPO = "owner/streamjack";
    private static final String HEAD = "a".repeat(40);
    private static final String GOOD_JOBS = "route\tsuccess\nbuild\tsuccess\nexplore\tsuccess\nverified\tsuccess\n"
            + "docs\tskipped\nbenchmark-portability (macos-latest)\tcancelled\n";

    @TempDir
    Path repo;
    private String before;

    // What GitHub answers. A null means that the call fails.
    private String pulls;
    private String artifacts = "false\t77\n";
    private String run = "pull_request\t.github/workflows/ci.yml\t" + REPO + "\t" + HEAD + "\n";
    private String jobs = GOOD_JOBS;
    private String askedForTree;
    // The runs on main for the commit before the push, and the jobs of run 55.
    private String previousRuns = "55\n";
    private String previousJobs = "build\tskipped\nverified\tsuccess\n";

    @BeforeEach
    void start() throws IOException {
        git("init", "-q", "-b", "main");
        git("config", "core.autocrlf", "false");
        git("config", "user.name", "test");
        git("config", "user.email", "test@example.invalid");
        write("README.md", "old");
        write("docs/guide.md", "for 0.7.0");
        write("pom.xml", pom("0.7.0"));
        write("src/App.java", "String version = \"0.7.0\";");
        write("src/Other.java", "class Other {}");
        write(".github/workflows/ci.yml", "jobs 0.7.0");
        before = commit();
    }

    @Test
    void readmeChangesGetTheDocsCheck() throws IOException {
        write("README.md", "new");
        commit();
        assertEquals(Mode.DOCS, push().mode());

        write("openspec/changes/x/proposal.md", "why");
        commit();
        assertEquals(Mode.DOCS, push().mode());
    }

    @Test
    void aReadmePushOnAnUnverifiedMainGetsTheFullRun() throws IOException {
        write("README.md", "new");
        commit();
        for (var answer : new String[] {null, "", "garbage\tx\n"}) {
            previousRuns = answer;
            assertFull("previous runs: " + answer);
        }
        previousRuns = "55\n";
        for (var answer : new String[] {null, "", "verified\tfailure\n", "verified\tcancelled\n", "verified\t\n",
                "build\tsuccess\n"}) {
            previousJobs = answer;
            assertFull("previous jobs: " + answer);
        }
    }

    @Test
    void anythingElseNextToTheReadmeGetsTheFullRun() throws IOException {
        for (var path : List.of("docs/guide.md", "src/App.java", "agent/README.md", "openspec-tool/x", "new.md")) {
            git("reset", "-q", "--hard", before);
            write("README.md", "new");
            write(path, "changed");
            commit();
            assertEquals(Mode.FULL, push().mode(), path);
        }
    }

    @Test
    void aRenamedOrDeletedReadmeGetsTheFullRun() throws IOException {
        git("mv", "README.md", "openspec.md");
        commit();
        assertEquals(Mode.FULL, push().mode());

        git("reset", "-q", "--hard", before);
        git("rm", "-q", "README.md");
        commit();
        assertEquals(Mode.FULL, push().mode());
    }

    @Test
    void codeMovedIntoOpenspecGetsTheFullRun() throws IOException {
        write("README.md", "new");
        Files.createDirectories(repo.resolve("openspec"));
        git("mv", "src/Other.java", "openspec/Other.java");
        commit();
        assertEquals(Mode.FULL, push().mode());
    }

    @Test
    void everyCommitOfAPushCounts() throws IOException {
        write("src/Other.java", "class Other { int x; }");
        commit();
        write("README.md", "new");
        commit();
        assertEquals(Mode.FULL, push().mode());
    }

    @Test
    void aPullRequestIsComparedWithItsBase() throws IOException {
        git("switch", "-q", "-c", "topic");
        write("README.md", "new");
        commit();
        git("switch", "-q", "main");
        write("src/Other.java", "class Other { int x; }");
        commit();
        assertEquals(Mode.FULL, decide("pull_request").mode(), "no merge commit");
        git("merge", "-q", "--no-ff", "-m", "merge", "topic");
        // CI gives no token to a pull request, so GitHub cannot be asked.
        previousRuns = null;
        assertEquals(Mode.DOCS, decide("pull_request").mode());
    }

    @Test
    void aReleaseReusesTheRunOfItsPullRequest() throws IOException {
        release();
        var decision = push();
        assertEquals(Mode.REUSE, decision.mode(), decision.reason());
        assertEquals(git("rev-parse", "HEAD^{tree}").strip(), askedForTree);
    }

    @Test
    void aPullRequestNeverReusesARun() throws IOException {
        git("switch", "-q", "-c", "topic");
        release();
        git("switch", "-q", "main");
        git("merge", "-q", "--no-ff", "-m", "merge", "topic");
        assertEquals(Mode.FULL, decide("pull_request").mode());
    }

    @Test
    void aReleaseWithOtherChangesGetsTheFullRun() throws IOException {
        for (var path : List.of("src/Other.java", "src/New.java", "pom.xml", ".github/workflows/ci.yml")) {
            git("reset", "-q", "--hard", before);
            writeRelease();
            write(path, path.equals("pom.xml") ? pom("0.8.0") + "<!-- more -->"
                    : path.endsWith(".yml") ? "jobs 0.8.0" : "changed");
            merged(commit());
            assertFull(path);
        }
    }

    @Test
    void anOrdinaryMergeGetsTheFullRun() throws IOException {
        write("src/Other.java", "class Other { int x; }");
        merged(commit());
        assertFull("Not a release");
    }

    @Test
    void anythingUnclearAboutThePullRequestGetsTheFullRun() throws IOException {
        var commit = release();
        for (var answer : new String[] {null, "", "garbage\n", pull("", commit, "main", REPO), // not merged
                pull("2026", before, "main", REPO), pull("2026", commit, "other", REPO),
                pull("2026", commit, "main", "fork/streamjack"),
                pull("2026", commit, "main", REPO) + pull("2026", commit, "main", REPO)}) {
            pulls = answer;
            assertFull("pulls: " + answer);
        }
    }

    @Test
    void aMissingOrForeignProofGetsTheFullRun() throws IOException {
        release();
        for (var answer : new String[] {null, "", "true\t77\n"}) {
            artifacts = answer;
            assertFull("artifacts: " + answer);
        }
        artifacts = "false\t77\n";
        var good = run;
        for (var answer : new String[] {null, "", good.replace("pull_request", "push"),
                good.replace("ci.yml", "other.yml"), good.replace(REPO, "fork/streamjack"),
                good.replace(HEAD, "b".repeat(40))}) {
            run = answer;
            assertFull("run: " + answer);
        }
    }

    @Test
    void aRunThatDidNotTestEverythingIsNoProof() throws IOException {
        release();
        for (var answer : new String[] {null, "", GOOD_JOBS.replace("build\tsuccess", "build\tskipped"),
                GOOD_JOBS.replace("explore\tsuccess\n", ""), GOOD_JOBS.replace("explore\tsuccess", "explore\t"),
                GOOD_JOBS.replace("verified\tsuccess", "verified\tfailure"), GOOD_JOBS + "build\tfailure\n"}) {
            jobs = answer;
            assertFull("jobs: " + answer);
        }
    }

    @Test
    void anUnknownStartOfAPushGetsTheFullRun() throws IOException {
        write("README.md", "new");
        commit();
        for (var start : List.of("", "0".repeat(40), "c".repeat(40), "HEAD^", "--output=x")) {
            before = start;
            assertFull("before: " + start);
        }
        assertEquals(Mode.FULL, decide("workflow_dispatch").mode());
    }

    @Test
    void theReadmeOfThisRepositoryIsFine() throws IOException {
        assertEquals(List.of(), CiRoute.readmeProblems(Path.of("../..")));
    }

    @Test
    void findsBrokenLinksAndWrongDownloads() throws IOException {
        write("docs/guide.md", "# Find the `kill` moment!\n```\n# not a heading\n```\n# Twice\n# Twice\n<a name=\"by-hand\"></a>");
        write("README.md", """
                [a](docs/guide.md) [b](docs/guide.md#find-the-kill-moment) [c](docs/guide.md#twice-1) [d](docs/guide.md#by-hand)
                [e](https://example.com/x.md#y) [f](https://github.com/o/r/releases/latest/download/sample.yaml)
                [g](https://github.com/o/r/releases/latest/download/orders-postgres.yaml)
                java -jar streamjack-consumer-cli.jar run sample.yaml sample-run --disposable-kafka
                java -jar streamjack-consumer-cli.jar run orders-postgres.yaml orders-1 --disposable-kafka
                """);
        assertEquals(List.of(), CiRoute.readmeProblems(repo));

        write("README.md", """
                [a](docs/missing.md) [b](docs/guide.md#not-a-heading) [c](../outside.md) <img src="logo.svg">
                [f](https://github.com/o/r/releases/latest/download/old.jar)
                java -jar other.jar
                java -jar streamjack-consumer-cli.jar run \tsmaple.yaml sample-run
                java -jar streamjack-consumer-cli.jar run streamjack-kafka-all.jar sample-run
                java -jar streamjack-kafka-all.jar run sample.yaml sample-run
                """);
        assertEquals(9, CiRoute.readmeProblems(repo).size(), () -> "every one of them is wrong");
    }

    private void assertFull(String what) {
        var decision = push();
        assertEquals(Mode.FULL, decision.mode(), what + " -> " + decision.reason());
    }

    private String release() throws IOException {
        writeRelease();
        var commit = commit();
        merged(commit);
        return commit;
    }

    private void writeRelease() throws IOException {
        write("pom.xml", pom("0.8.0"));
        write("src/App.java", "String version = \"0.8.0\";");
        write("docs/guide.md", "for 0.8.0, with new words");
        write("openspec/changes/release/proposal.md", "why");
    }

    private void merged(String commit) {
        pulls = pull("2026", commit, "main", REPO);
    }

    private static String pull(String mergedAt, String commit, String base, String from) {
        return String.join("\t", mergedAt, commit, base, from, HEAD) + "\n";
    }

    private static String pom(String version) {
        return "<artifactId>streamjack-parent</artifactId>\n    <version>" + version + "</version>\n";
    }

    private Decision push() {
        return decide("push");
    }

    private Decision decide(String event) {
        return new CiRoute(this::answer).decide(new Event(event, REPO, before));
    }

    private String answer(String... command) throws IOException {
        if (command[0].equals("git")) {
            return git(List.of(command).subList(1, command.length).toArray(String[]::new));
        }
        assertEquals(List.of("gh", "api"), List.of(command).subList(0, 2));
        var path = command[2];
        String answer;
        if (path.endsWith("/pulls")) {
            answer = pulls;
        } else if (path.contains("/actions/artifacts?")) {
            askedForTree = path.substring(path.indexOf("full-ci-") + "full-ci-".length());
            answer = artifacts;
        } else if (path.contains("/actions/workflows/ci.yml/runs?")) {
            assertTrue(path.endsWith("?event=push&branch=main&head_sha=" + before), path);
            answer = previousRuns;
        } else if (path.contains("/actions/runs/55/jobs?")) {
            answer = previousJobs;
        } else if (path.contains("/actions/runs/77/jobs?")) {
            answer = jobs;
        } else {
            assertTrue(path.endsWith("/actions/runs/77"), path);
            answer = run;
        }
        if (answer == null) {
            throw new IOException("GitHub does not answer");
        }
        return answer;
    }

    private void write(String path, String text) throws IOException {
        var file = repo.resolve(path);
        Files.createDirectories(file.getParent());
        Files.writeString(file, text);
    }

    private String commit() throws IOException {
        git("add", "-A");
        git("commit", "-q", "-m", "change");
        return git("rev-parse", "HEAD").strip();
    }

    private String git(String... arguments) throws IOException {
        var command = new ArrayList<>(List.of("git", "-C", repo.toString(), "-c", "commit.gpgsign=false"));
        command.addAll(List.of(arguments));
        return CiRoute.execute(command.toArray(String[]::new));
    }
}
