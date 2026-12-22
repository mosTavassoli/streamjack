package io.github.mostavassoli.streamjack.sample.action;

/**
 * The follow-up outcome could not be recorded: the store failed permanently, stayed unavailable through the retry
 * budget, or its audit evidence could not be sent. The input record must be nacked, not acknowledged.
 */
public final class FollowUpUnavailableException extends RuntimeException {

    private static final long serialVersionUID = 1L;

    public FollowUpUnavailableException(String message, Throwable cause) {
        super(message, cause);
    }
}
