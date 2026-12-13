package io.github.mostavassoli.streamjack.consumer;

import java.time.Duration;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeoutException;
import java.util.function.LongConsumer;
import org.apache.kafka.common.TopicPartition;

/** Recovery, quiet, and drain are separately observable; quiet alone cannot prove a complete read. */
final class EvidenceBarrier {
    static final String DRAIN_DEADLINE = "Read-committed drain deadline expired before the read-uncommitted broker ends";
    static final String DRAIN_ERROR = "Read-committed reader failed while draining destination topics";
    private static final long POLL_INTERVAL = Duration.ofMillis(100).toNanos();
    private static final long MAX_LOOKUP = Duration.ofSeconds(5).toNanos();
    private static final long DRAIN_ALLOWANCE = Duration.ofSeconds(5).toNanos();

    private EvidenceBarrier() {
    }

    static boolean observeRecovery(long requiredNextOffset, Duration recovery, MonotonicClock clock,
                                   CommitLookup lookup, LongConsumer observe) throws InterruptedException {
        long deadline = clock.now() + recovery.toNanos();
        Long latest = null;
        boolean covered = false;
        long remaining;
        while ((remaining = deadline - clock.now()) > 0) {
            try {
                var committed = lookup.read(Duration.ofNanos(Math.min(MAX_LOOKUP, remaining)));
                if (committed != null && !Objects.equals(committed, latest)) {
                    observe.accept(committed);
                    latest = committed;
                }
                if (committed != null && committed >= requiredNextOffset && deadline - clock.now() >= 0) {
                    covered = true;
                }
            } catch (ExecutionException | TimeoutException failed) {
                // Retry within the recovery budget; a failed lookup is not evidence of settlement.
            }
            sleep(clock, deadline);
        }
        return covered;
    }

    /** Returns null only when quiet ends were drained and rechecked within the hard budget. */
    static String quietAndDrain(Duration quiet, MonotonicClock clock, Map<TopicPartition, Long> baseline,
                                EndLookup lookup, Drain drain) throws InterruptedException {
        long deadline = clock.now() + 2 * quiet.toNanos() + DRAIN_ALLOWANCE;
        Map<TopicPartition, Long> ends = baseline;
        try {
            ends = sample(clock, deadline, lookup, ends);
            long quietSince = clock.now();
            while (deadline - clock.now() > 0) {
                boolean quietElapsed = clock.now() - quietSince >= quiet.toNanos();
                if (quietElapsed) {
                    var drained = drain.through(ends, deadline);
                    if (drained != DrainResult.REACHED) {
                        return drained == DrainResult.DEADLINE ? DRAIN_DEADLINE : DRAIN_ERROR;
                    }
                } else {
                    sleep(clock, deadline);
                }
                if (deadline - clock.now() <= 0) {
                    break;
                }
                var current = sample(clock, deadline, lookup, ends);
                if (!current.equals(ends)) {
                    ends = current;
                    quietSince = clock.now();
                } else if (quietElapsed && deadline - clock.now() > 0) {
                    return null;
                }
            }
            return "Quiet/drain deadline expired before the observed ends could be confirmed";
        } catch (TrialPreflight.Rejected failure) {
            return failure.getMessage();
        } catch (ExecutionException | TimeoutException failed) {
            return "Could not verify broker end offsets within the observation window";
        }
    }

    private static Map<TopicPartition, Long> sample(MonotonicClock clock, long deadline, EndLookup lookup,
                                                   Map<TopicPartition, Long> previous)
            throws InterruptedException, TrialPreflight.Rejected, ExecutionException, TimeoutException {
        long remaining = deadline - clock.now();
        if (remaining <= 0) {
            throw new TimeoutException("Evidence deadline reached");
        }
        var current = lookup.read(Duration.ofNanos(Math.min(MAX_LOOKUP, remaining)));
        for (var entry : previous.entrySet()) {
            Long offset = current.get(entry.getKey());
            if (offset == null || offset < entry.getValue()) {
                throw new TrialPreflight.Rejected("Broker end offset regressed or disappeared: " + entry.getKey());
            }
        }
        return current;
    }

    private static void sleep(MonotonicClock clock, long deadline) throws InterruptedException {
        long remaining = deadline - clock.now();
        if (remaining > 0) {
            clock.sleep(Math.min(POLL_INTERVAL, remaining));
        }
    }

    @FunctionalInterface
    interface CommitLookup {
        Long read(Duration wait) throws InterruptedException, ExecutionException, TimeoutException;
    }

    @FunctionalInterface
    interface EndLookup {
        Map<TopicPartition, Long> read(Duration wait)
                throws InterruptedException, TrialPreflight.Rejected, ExecutionException, TimeoutException;
    }

    @FunctionalInterface
    interface Drain {
        DrainResult through(Map<TopicPartition, Long> ends, long deadline) throws InterruptedException;
    }

    enum DrainResult { REACHED, DEADLINE, READER_ERROR }
}
