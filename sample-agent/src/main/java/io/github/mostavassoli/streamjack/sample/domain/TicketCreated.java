package io.github.mostavassoli.streamjack.sample.domain;

import java.util.regex.Pattern;

/**
 * A ticket event. {@code messageId} is optional: the ticket system's id for the customer message, persisted before its
 * first publish and reused on any resend. It identifies a callback request in the durable follow-up mode and is never
 * shown to the model. On the wire it must be a JSON string; JSON {@code null} or a missing field means absent.
 */
public record TicketCreated(
        String ticketId,
        String customerId,
        String subject,
        String body,
        @com.fasterxml.jackson.databind.annotation.JsonDeserialize(using = StrictStringDeserializer.class)
        String messageId) {

    private static final Pattern TICKET_ID = Pattern.compile("T-[0-9]{1,12}");
    private static final Pattern CUSTOMER_ID = Pattern.compile("C-[0-9]{1,12}");
    private static final Pattern MESSAGE_ID = Pattern.compile("[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}");

    public TicketCreated {
        if (ticketId == null || !TICKET_ID.matcher(ticketId).matches()) {
            throw new IllegalArgumentException("ticketId must match T-N");
        }
        if (customerId == null || !CUSTOMER_ID.matcher(customerId).matches()) {
            throw new IllegalArgumentException("customerId must match C-N");
        }
        subject = requiredWithin(subject, "subject", 500);
        body = requiredWithin(body, "body", 10_000);
        if (messageId != null && !MESSAGE_ID.matcher(messageId).matches()) {
            throw new IllegalArgumentException("messageId must be 1 to 128 ASCII identifier characters");
        }
    }

    /** A ticket without a message id, as every producer sent before the field existed. */
    public TicketCreated(String ticketId, String customerId, String subject, String body) {
        this(ticketId, customerId, subject, body, null);
    }

    private static String requiredWithin(String value, String name, int maxLength) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(name + " is required");
        }
        if (value.length() > maxLength) {
            throw new IllegalArgumentException(name + " exceeds " + maxLength + " characters");
        }
        return value;
    }
}
