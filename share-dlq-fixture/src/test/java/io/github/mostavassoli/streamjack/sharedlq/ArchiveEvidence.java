package io.github.mostavassoli.streamjack.sharedlq;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.ListShareGroupOffsetsSpec;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.TopicPartition;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * Step 5a: the plan's evidence rule for archival. With one record at offset 0 (log start 0, end 1), a fresh group and
 * a successful explicit REJECT, the share coordinator's lag (end - start - delivery-complete count) reaching 0 means
 * the record reached ARCHIVED. ARCHIVING does not count as delivery-complete. This is inferred from coordinator
 * state, not directly observed, and is not independent proof of durable persistence.
 *
 * <p>The timeout is a hard bound: every Admin wait is capped by the remaining time, and a reading that completes
 * after the deadline does not count.
 */
final class ArchiveEvidence {
    private ArchiveEvidence() {
    }

    static Result await(Admin admin, String group, ShareRejector.Source source, Duration timeout) throws Exception {
        var partition = new TopicPartition(source.topic(), source.partition());
        List<Reading> readings = new ArrayList<>();
        long started = System.nanoTime();
        long deadline = started + timeout.toNanos();
        while (true) {
            final Reading reading;
            try {
                reading = read(admin, group, partition, started, deadline);
            } catch (TimeoutException late) {
                return new Result(Verdict.INCONCLUSIVE, List.copyOf(readings));
            }
            if (System.nanoTime() > deadline) {
                // Completed, but after the bound: not evidence.
                return new Result(Verdict.INCONCLUSIVE, List.copyOf(readings));
            }
            readings.add(reading);
            if (!reading.preconditionsHold()) {
                return new Result(Verdict.PRECONDITION_FAILED, List.copyOf(readings));
            }
            if (reading.lag() != null && reading.lag() == 0) {
                return new Result(Verdict.ARCHIVED_INFERRED, List.copyOf(readings));
            }
            long sleep = Math.min(1000, TimeUnit.NANOSECONDS.toMillis(deadline - System.nanoTime()));
            if (sleep <= 0) {
                return new Result(Verdict.INCONCLUSIVE, List.copyOf(readings));
            }
            Thread.sleep(sleep);
        }
    }

    private static Reading read(Admin admin, String group, TopicPartition partition, long started, long deadline)
            throws Exception {
        var info = within(admin.listShareGroupOffsets(Map.of(group, new ListShareGroupOffsetsSpec()
                .topicPartitions(List.of(partition)))).partitionsToOffsetInfo(group), deadline).get(partition);
        long logStart = within(admin.listOffsets(Map.of(partition, OffsetSpec.earliest()))
                .partitionResult(partition), deadline).offset();
        long logEnd = within(admin.listOffsets(Map.of(partition, OffsetSpec.latest()))
                .partitionResult(partition), deadline).offset();
        long elapsedMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started);
        return new Reading(elapsedMillis, logStart, logEnd, info == null ? null : info.startOffset(),
                info == null ? null : info.lag().orElse(null));
    }

    static <T> T within(KafkaFuture<T> future, long deadline) throws Exception {
        long remaining = deadline - System.nanoTime();
        if (remaining <= 0) {
            throw new TimeoutException("deadline passed");
        }
        return future.get(remaining, TimeUnit.NANOSECONDS);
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
