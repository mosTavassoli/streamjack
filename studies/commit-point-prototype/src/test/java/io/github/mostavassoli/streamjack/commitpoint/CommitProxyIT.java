package io.github.mostavassoli.streamjack.commitpoint;

import static org.junit.jupiter.api.Assertions.assertEquals;

import io.github.mostavassoli.streamjack.commitpoint.CommitProxy.Commit;
import io.github.mostavassoli.streamjack.commitpoint.CommitProxy.When;
import io.github.mostavassoli.streamjack.commitpoint.Harness.Point;
import io.github.mostavassoli.streamjack.commitpoint.Harness.Status;
import java.nio.file.Path;
import java.util.List;
import org.junit.jupiter.api.Test;

/** Short check that runs in every full build. The experiment itself is {@link CommitPointStudyIT}. */
class CommitProxyIT {
    @Test
    void passesTrafficOnAndKillsOnTheChosenSideOfACommit() throws Exception {
        try (var harness = new Harness(Path.of(System.getProperty("commit.point.out"), "smoke"))) {
            var observed = harness.observe(Apps.SAFE);
            assertEquals(Status.COUNTED, observed.status(), observed::toString);
            assertEquals(List.of(1L, 2L, 3L), observed.commits().stream().map(Commit::offset).toList());
            assertEquals(List.of(), observed.lost());
            assertEquals(List.of(), observed.duplicated());

            var second = observed.commits().get(1);
            var before = harness.run(Apps.SAFE, new Point(second, When.BEFORE));
            assertEquals(Status.COUNTED, before.status(), before::toString);
            assertEquals(1L, before.storedAfterKill());

            var after = harness.run(Apps.SAFE, new Point(second, When.AFTER));
            assertEquals(Status.COUNTED, after.status(), after::toString);
            assertEquals(2L, after.storedAfterKill());
        }
    }
}
