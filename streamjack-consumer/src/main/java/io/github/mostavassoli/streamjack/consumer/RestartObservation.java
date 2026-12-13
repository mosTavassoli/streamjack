package io.github.mostavassoli.streamjack.consumer;

import java.io.IOException;
import java.time.Duration;
import java.util.List;

/** Recovery needs a confirmed shutdown and a member not seen during the first process lifetime. */
final class RestartObservation {
    private RestartObservation() {
    }

    static String run(TimedStop.Result stopped, ProcessController processes, List<String> start,
                      AssignmentObserver.Owners owners, Duration timeout, MonotonicClock clock,
                      List<String> reasons, OnAssignment observe) throws Exception {
        if (!stopped.targetShutdownConfirmed()) {
            return null;
        }
        final ProcessController.Child replacement;
        try {
            replacement = processes.start(start);
        } catch (IOException | RuntimeException failed) {
            reasons.add(TimedStop.MISSED_PREFIX + "Could not launch replacement app");
            return null;
        }

        String owner = null;
        try {
            final AssignmentObserver.Result assignment;
            try {
                assignment = AssignmentObserver.await(owners, stopped.preStopMemberIds(), replacement::alive,
                        timeout, clock);
            } catch (InterruptedException interrupted) {
                throw interrupted;
            } catch (Exception failed) {
                reasons.add(TimedStop.MISSED_PREFIX + "Could not verify replacement assignment");
                return null;
            }
            owner = assignment.owner();
            if (owner == null) {
                reasons.add(TimedStop.MISSED_PREFIX + (assignment.appExited()
                        ? "Replacement app exited before reassignment"
                        : "Timed out waiting for a different group owner"));
                return null;
            }
            try {
                observe.run(owner);
            } catch (Exception failed) {
                if (failed instanceof InterruptedException || replacement.alive()) {
                    throw failed;
                }
                // Cleanup observes the exit and marks this attempted recovery as a missed window.
            }
            return owner;
        } finally {
            var cleanup = processes.stop();
            if (owner != null && !cleanup.wasAlive()) {
                reasons.add(TimedStop.MISSED_PREFIX + "Replacement app exited before observation completed");
            }
            reasons.addAll(cleanup.issues());
        }
    }

    @FunctionalInterface
    interface OnAssignment {
        void run(String owner) throws Exception;
    }
}
