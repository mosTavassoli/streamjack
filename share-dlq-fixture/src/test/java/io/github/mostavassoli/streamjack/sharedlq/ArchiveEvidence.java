package io.github.mostavassoli.streamjack.sharedlq;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.ListShareGroupOffsetsSpec;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.common.TopicPartition;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/**
 * Step 5a: the plan's evidence rule for archival. With one record at offset 0 (log start 0, end 1), a fresh group and
 * a successful explicit REJECT, the share coordinator's lag (end - start - delivery-complete count) reaching 0 means
 * the record reached ARCHIVED. ARCHIVING does not count as delivery-complete. This is inferred from coordinator
 * state, not directly observed, and is not independent proof of durable persistence.
 */
final class ArchiveEvidence {
    private ArchiveEvidence() {
    }

    /** Polls once a second until lag is 0 or {@code timeout} passes. Every reading is kept. */
    static Result await(Admin admin, String group, ShareRejector.Source source, Duration timeout) throws Exception {
        var partition = new TopicPartition(source.topic(), source.partition());
        List<Reading> readings = new ArrayList<>();
        long started = System.nanoTime();
        long deadline = started + timeout.toNanos();
        while (true) {
            readings.add(read(admin, group, partition, started));
            Reading last = readings.getLast();
            if (!last.preconditionsHold()) {
                return new Result(Verdict.PRECONDITION_FAILED, List.copyOf(readings));
            }
            if (last.lag() != null && last.lag() == 0) {
                return new Result(Verdict.ARCHIVED_INFERRED, List.copyOf(readings));
            }
            if (System.nanoTime() > deadline) {
                return new Result(Verdict.INCONCLUSIVE, List.copyOf(readings));
            }
            Thread.sleep(1000);
        }
    }

    private static Reading read(Admin admin, String group, TopicPartition partition, long started) throws Exception {
        var info = admin.listShareGroupOffsets(Map.of(group, new ListShareGroupOffsetsSpec()
                        .topicPartitions(List.of(partition))))
                .partitionsToOffsetInfo(group).get(25, TimeUnit.SECONDS).get(partition);
        long logStart = admin.listOffsets(Map.of(partition, OffsetSpec.earliest())).partitionResult(partition)
                .get(25, TimeUnit.SECONDS).offset();
        long logEnd = admin.listOffsets(Map.of(partition, OffsetSpec.latest())).partitionResult(partition)
                .get(25, TimeUnit.SECONDS).offset();
        long elapsedMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started);
        return new Reading(elapsedMillis, logStart, logEnd, info == null ? null : info.startOffset(),
                info == null ? null : info.lag().orElse(null));
    }

    enum Verdict { ARCHIVED_INFERRED, INCONCLUSIVE, PRECONDITION_FAILED }

    /** {@code shareStartOffset}/{@code lag} are null when the coordinator reported nothing for the partition. */
    record Reading(long elapsedMillis, long logStart, long logEnd, Long shareStartOffset, Long lag) {
        /** The rule only holds for a log that is exactly the single study record. */
        boolean preconditionsHold() {
            return logStart == 0 && logEnd == 1;
        }
    }

    record Result(Verdict verdict, List<Reading> readings) {
    }
}
