package io.github.mostavassoli.streamjack.consumer;

import static org.junit.jupiter.api.Assertions.*;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.mostavassoli.streamjack.consumer.CommitTrial.Outcome;
import io.github.mostavassoli.streamjack.consumer.CommitTrial.Status;
import io.github.mostavassoli.streamjack.core.history.History;
import java.io.ByteArrayOutputStream;
import java.io.OutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** The order of the trials and the verdict, without Kafka. */
class ExplorerTest {
    private static final PrintStream NOWHERE = new PrintStream(OutputStream.nullOutputStream());

    @TempDir
    private Path folder;

    @Test
    void usesOnlyCommitsThatMovedForward() {
        assertEquals(List.of(1L, 3L, 4L), Explorer.advances(List.of(0L, 1L, 1L, 3L, 2L, 4L, 5L), 3));
        assertEquals(List.of(), Explorer.advances(List.of(0L), 5));
    }

    @Test
    void repeatsOnlyTheMomentWithAProblem() throws Exception {
        var report = explore((moment, target) -> target != null && !target.before() && target.offset() == 2
                ? outcome(Status.COUNTED, 0) : outcome(Status.COUNTED, 1));
        assertEquals(Explorer.Result.PROBLEM_FOUND, report.result());
        assertEquals(1, report.exitCode());
        // Two without a kill, four moments, three repeats.
        assertEquals(9, report.trials().size());
        assertEquals(4, report.trials().stream().filter(trial -> trial.moment().equals("after commit 2")).count());
        String text = Explorer.text(report);
        assertTrue(text.contains("a (4x)"), text);
        assertTrue(text.contains("1 of 4 kill moments possibly lost a record. 4 of 4 kill moments could be tested."), text);
        var saved = new ObjectMapper().readTree(folder.resolve(Explorer.FILE).toFile());
        assertEquals("PROBLEM_FOUND", saved.path("result").asText());
        assertEquals(9, saved.path("trials").size());
        assertTrue(Files.exists(folder.resolve("06-after-commit-2/summary.json")));
    }

    @Test
    void saysThatRepeatsAloneAreOftenNormal() throws Exception {
        var report = explore((moment, target) -> outcome(Status.COUNTED, target != null && target.before() ? 2 : 1));
        assertEquals(Explorer.Result.PROBLEM_FOUND, report.result());
        assertTrue(report.message().contains("2 of 4 kill moments repeated a record, and none lost one."), report.message());
    }

    @Test
    void doesNotSayNothingFoundWhenTooLittleWasTested() throws Exception {
        var report = explore((moment, target) -> target != null && target.before()
                ? outcome(Status.NOT_REACHED, 0) : outcome(Status.COUNTED, 1));
        assertEquals(Explorer.Result.NOT_VERIFIED, report.result());
        assertEquals(5, report.exitCode());
        assertTrue(report.message().contains("2 of 4 kill moments could be tested"), report.message());
        // A trial that does not count must never name a lost record.
        assertTrue(report.trials().stream().allMatch(trial -> trial.lost().isEmpty()));
        assertTrue(Explorer.text(report).contains("0/1"));
    }

    @Test
    void acceptsThreeInFourMoments() throws Exception {
        var report = explore((moment, target) -> target != null && target.before() && target.offset() == 1
                ? outcome(Status.WRONG_MOMENT, 0) : outcome(Status.COUNTED, 1));
        assertEquals(Explorer.Result.NOTHING_FOUND, report.result());
        assertTrue(report.message().contains("3 of 4 kill moments could be tested"), report.message());
    }

    @Test
    void countsTheSameCommitOnlyOnce() throws Exception {
        // Each trial commits both records at once, so nothing ever happens at the commit of offset 1.
        var report = explore((moment, target) -> new Outcome(Status.COUNTED, List.of(),
                target == null ? null : new CommitTrial.Kill(2, 0, target.before() ? 0L : 2L), List.of(1L, 2L), summary(1), history()));
        assertEquals(Explorer.Result.NOT_VERIFIED, report.result());
        assertTrue(report.message().contains("2 of 4 kill moments could be tested"), report.message());
    }

    @Test
    void countsAProblemAtTheSameCommitOnlyOnce() throws Exception {
        var report = explore((moment, target) -> new Outcome(Status.COUNTED, List.of(),
                target == null ? null : new CommitTrial.Kill(2, 0, target.before() ? 0L : 2L), List.of(1L, 2L),
                summary(target != null && !target.before() ? 0 : 1), history()));
        assertTrue(report.message().contains("1 of 4 kill moments possibly lost a record. 2 of 4"), report.message());
    }

    /** As with an app that commits on a timer. */
    @Test
    void countsRepeatsAtOtherCommitsAsTheSameMoment() throws Exception {
        var offset = new java.util.concurrent.atomic.AtomicLong();
        var report = explore((moment, target) -> new Outcome(Status.COUNTED, List.of(), target == null ? null
                : new CommitTrial.Kill(target.offset() * 10 + offset.getAndIncrement() % 4, 0, 0L), List.of(1L, 2L),
                summary(target != null && !target.before() ? 0 : 1), history()));
        assertEquals(12, report.trials().size());
        assertTrue(report.message().contains("2 of 4 kill moments possibly lost a record. 4 of 4"), report.message());
    }

    @Test
    void doesNotDenyALikelyLossBecauseOfRepeats() throws Exception {
        var report = explore((moment, target) -> target == null ? outcome(Status.COUNTED, 1)
                : target.before() ? outcome(Status.COUNTED, 2)
                : new Outcome(Status.INCOMPLETE, List.of(ConsumerDemo.TAIL_OPEN), null, List.of(), summary(0), history()));
        assertEquals(Explorer.Result.PROBLEM_FOUND, report.result());
        assertTrue(report.message().contains("none certainly lost one"), report.message());
        assertTrue(report.message().contains("A record looks lost in a trial that does not count."), report.message());
    }

    @Test
    void neverSaysNothingFoundIfARecordLooksLostInATrialThatDoesNotCount() throws Exception {
        var report = explore((moment, target) -> target != null && !target.before() && target.offset() == 1
                ? new Outcome(Status.INCOMPLETE, List.of(ConsumerDemo.TAIL_OPEN), null, List.of(), summary(0), history())
                : outcome(Status.COUNTED, 1));
        assertEquals(Explorer.Result.NOT_VERIFIED, report.result());
        assertTrue(report.message().contains("A record looks lost"), report.message());
        assertEquals(4, report.trials().stream().filter(trial -> List.of("a").equals(trial.suspected())).count());
        assertTrue(report.trials().stream().allMatch(trial -> trial.lost().isEmpty()));
    }

    @Test
    void doesNotBlameTheAppForAProblemThatOnlyTheProxyShows() throws Exception {
        var report = new Explorer(folder, NOWHERE, (trial, viaProxy, target) -> outcome(Status.COUNTED, viaProxy ? 0 : 1)).run(2);
        assertEquals(Explorer.Result.NOT_VERIFIED, report.result());
        assertEquals(2, report.trials().size());
        assertTrue(report.message().contains("right without the commit proxy but not with it"), report.message());
    }

    @Test
    void listsATrialThatCouldNotRun() throws Exception {
        var report = explore((moment, target) -> {
            if (target != null && !target.before()) {
                throw new TrialPreflight.Rejected("Kafka did not start");
            }
            return outcome(Status.COUNTED, 1);
        });
        assertEquals(Explorer.Result.NOT_VERIFIED, report.result());
        assertEquals(List.of("The trial could not run: Kafka did not start"), report.trials().get(3).reasons());

        // Anything else can mean that the app is still running, so nothing more is started.
        assertThrows(IllegalStateException.class, () -> explore((moment, target) -> {
            if (target != null) {
                throw new IllegalStateException("still running");
            }
            return outcome(Status.COUNTED, 1);
        }));
        var saved = new ObjectMapper().readTree(folder.resolve(Explorer.FILE).toFile());
        assertEquals("UNFINISHED", saved.path("result").asText());
        assertTrue(saved.path("trials").path(2).path("reasons").path(0).asText().contains("still running"));
    }

    @Test
    void stopsBeforeAnyKillIfTheAppIsNotRightWithoutOne() throws Exception {
        var report = explore((moment, target) -> outcome(Status.COUNTED, 2));
        assertEquals(Explorer.Result.PROBLEM_FOUND, report.result());
        assertEquals(1, report.trials().size());

        var unknown = explore((moment, target) -> outcome(Status.INCOMPLETE, 0));
        assertEquals(Explorer.Result.NOT_VERIFIED, unknown.result());
        assertEquals(1, unknown.trials().size());
    }

    @Test
    void saysThatNothingWasTestedWithoutACommit() throws Exception {
        var report = new Explorer(folder, NOWHERE, (trial, viaProxy, target) -> new Outcome(Status.COUNTED, List.of(), null,
                List.of(), summary(1), history())).run(2);
        assertEquals(Explorer.Result.NOT_VERIFIED, report.result());
        assertTrue(report.message().contains("nothing was tested"), report.message());
    }

    @Test
    void rejectsWhatItCannotDoBeforeAnyTrial() throws Exception {
        String config = """
                apiVersion: streamjack.dev/v1alpha1
                kind: ConsumerTest
                spec:
                  bootstrap: '127.0.0.1:9092'
                  topics: {input: in}
                  group: {type: classic, id: group}
                  commands: {start: [app]}
                  results: {command: [psql]}
                  records: [{key: a, value: a}]
                """;
        assertRejected("explore needs --disposable-kafka", config);
        assertRejected("spec.results also needs spec.reset.command", config, "--disposable-kafka");
        assertRejected("--commits must be a number", config, "--disposable-kafka", "--commits", "0");
        assertRejected("--commits must be a number", config, "--disposable-kafka", "--commits");
        String topics = config.replace("{input: in}", "{input: in, output: out, dlq: dlq}").replace("  results: {command: [psql]}\n", "");
        assertRejected("spec.stop.command", topics.replace("  records:", "  stop: {command: [stop]}\n  records:"), "--disposable-kafka");
        assertRejected("spec.action", topics.replace("  records:", "  action: {path: /pay}\n  records:"), "--disposable-kafka");
    }

    private void assertRejected(String message, String config, String... options) throws Exception {
        var file = Files.writeString(folder.resolve("test.yaml"), config);
        var arguments = new java.util.ArrayList<>(List.of("explore", file.toString(), folder.resolve("out").toString()));
        arguments.addAll(List.of(options));
        var err = new ByteArrayOutputStream();
        int exit = ConsumerTestCli.execute(arguments.toArray(String[]::new), NOWHERE,
                new PrintStream(err, false, StandardCharsets.UTF_8), (ignored, log) -> fail("must not run a trial"));
        assertEquals(2, exit);
        assertTrue(err.toString(StandardCharsets.UTF_8).contains(message), err.toString(StandardCharsets.UTF_8));
        assertFalse(Files.exists(folder.resolve("out")));
    }

    private interface Answer {
        Outcome of(Path trial, CommitProxy.Target target) throws Exception;
    }

    private Explorer.Report explore(Answer answer) throws Exception {
        return new Explorer(folder, NOWHERE, (trial, viaProxy, target) -> answer.of(trial, target)).run(2);
    }

    private static Outcome outcome(Status status, int outputs) {
        return new Outcome(status, status == Status.COUNTED ? List.of() : List.of("a reason"), null, List.of(1L, 2L, 3L),
                summary(outputs), history());
    }

    private static TrialSummary summary(int outputs) {
        return new TrialSummary("run", TrialSummary.Status.CLEAN, List.of(), history().completeness(),
                List.of(new TrialSummary.Input("a", true, outputs, 0, false, List.of())), null, null, null, null, null);
    }

    private static History history() {
        return new History(History.API_VERSION, "run", new History.Completeness(History.Status.COMPLETE, List.of()), List.of());
    }
}
