package io.github.mostavassoli.streamjack.sample.action;

import io.quarkus.arc.DefaultBean;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.inject.Produces;

/**
 * Named points in follow-up processing, for the crash-recovery tests in studies/follow-up-crash/follow-up-crash-plan.md. The production
 * implementation does nothing and has no switch; only a separate, unpublished test application replaces it. Every
 * call carries the Kafka coordinates of the record being processed.
 */
public interface FollowUpCheckpoint {

    /** The coordinates of one delivered record. */
    record Delivery(String topic, int partition, long offset) {
    }

    /** A ticket record was received, before anything else happened to it. */
    default void delivered(Delivery delivery) {
    }

    /** C1: the callback row was inserted and its transaction is still open. */
    default void afterInsert(Delivery delivery) {
    }

    /** C2: the callback row was created and committed; nothing after it has run, and the record is not acknowledged. */
    default void afterCreated(Delivery delivery) {
    }

    /** B1: in the in-memory mode, a {@code createFollowUp} audit was actually sent (not suppressed). */
    default void afterAuditedFollowUp(Delivery delivery) {
    }

    /** Supplies the no-op checkpoint unless the application provides another one. */
    @ApplicationScoped
    final class NoOpProducer {

        @Produces
        @DefaultBean
        @ApplicationScoped
        FollowUpCheckpoint none() {
            return new FollowUpCheckpoint() {
            };
        }
    }
}
