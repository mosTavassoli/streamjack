package io.github.mostavassoli.streamjack.commitpoint;

import io.github.mostavassoli.streamjack.commitpoint.Harness.App;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;

final class Apps {
    static final App SAFE = sample("safe");
    static final App EARLY = sample("early");
    static final App SMALLRYE_CONCURRENT = smallRye("smallrye-concurrent", "par");
    static final App SMALLRYE_SEQUENTIAL = smallRye("smallrye-sequential", "seq");
    private static final String JAVA = Path.of(System.getProperty("java.home"), "bin", "java").toString();

    private Apps() {
    }

    private static App sample(String mode) {
        return new App(mode, names -> List.of(JAVA, "-cp",
                System.getProperty("surefire.test.class.path", System.getProperty("java.class.path")),
                SampleApp.class.getName(), mode, names.bootstrap(), names.input(), names.output(), names.group()),
                List.of("r1", "r2", "r3"), Duration.ofSeconds(5), Duration.ofSeconds(25));
    }

    /** The loss-fuzzer app with the settings of its BlackBoxParityIT. Its slowest record takes about 12 s. */
    private static App smallRye(String name, String channel) {
        String p = "-Dmp.messaging.incoming." + channel + ".";
        return new App(name, names -> List.of(JAVA,
                "-Dkafka.bootstrap.servers=" + names.bootstrap(), p + "enabled=true", p + "topic=" + names.input(),
                p + "group.id=" + names.group(), p + "failure-strategy=delayed-retry-topic",
                p + "delayed-retry-topic.topics=" + names.retry(), p + "delayed-retry-topic.max-retries=1",
                p + "dead-letter-queue.topic=" + names.dlq(),
                p + "session.timeout.ms=6000", p + "heartbeat.interval.ms=1000",
                "-Dloss.output.topic=" + names.output(),
                "-Dloss.history.file=" + Path.of(System.getProperty("commit.point.out"),
                        name + "-" + names.id() + ".jsonl").toAbsolutePath(),
                "-Dloss.history.source=commit-point",
                "-jar", Path.of(System.getProperty("commit.point.smallrye.jar")).toAbsolutePath().toString()),
                List.of("fail-slow", "fail-fast", "fast-ok", "slow-ok"), Duration.ofSeconds(20), Duration.ofSeconds(70));
    }
}
