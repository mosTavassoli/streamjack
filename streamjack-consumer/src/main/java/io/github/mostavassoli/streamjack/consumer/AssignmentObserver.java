package io.github.mostavassoli.streamjack.consumer;

import java.time.Duration;
import java.util.List;
import java.util.Set;
import java.util.concurrent.TimeoutException;
import java.util.function.BooleanSupplier;

/** Waits for a single owner different from the one seen before the stop. */
final class AssignmentObserver {
    private static final long POLL_INTERVAL = Duration.ofMillis(100).toNanos();
    private static final long MAX_LOOKUP = Duration.ofSeconds(5).toNanos();

    private AssignmentObserver() {
    }

    static Result await(Owners owners, Set<String> previousOwners, BooleanSupplier alive, Duration timeout,
                        MonotonicClock clock) throws Exception {
        long start = clock.now();
        long remaining;
        while ((remaining = timeout.toNanos() - (clock.now() - start)) > 0) {
            if (!alive.getAsBoolean()) {
                return new Result(null, true);
            }
            List<String> found;
            try {
                found = owners.find(Duration.ofNanos(Math.min(remaining, MAX_LOOKUP)));
            } catch (TimeoutException slow) {
                found = List.of();
            } catch (Exception failed) {
                if (!(failed instanceof InterruptedException) && !alive.getAsBoolean()) {
                    return new Result(null, true);
                }
                throw failed;
            }
            if (!alive.getAsBoolean()) {
                return new Result(null, true);
            }
            remaining = timeout.toNanos() - (clock.now() - start);
            if (remaining > 0 && found.size() == 1 && !previousOwners.contains(found.getFirst())) {
                return new Result(found.getFirst(), false);
            }
            if (remaining > 0) {
                clock.sleep(Math.min(remaining, POLL_INTERVAL));
            }
        }
        return new Result(null, !alive.getAsBoolean());
    }

    @FunctionalInterface
    interface Owners {
        List<String> find(Duration wait) throws Exception;
    }

    record Result(String owner, boolean appExited) {
    }
}
