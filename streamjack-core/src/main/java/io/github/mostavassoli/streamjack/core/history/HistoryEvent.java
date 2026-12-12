package io.github.mostavassoli.streamjack.core.history;

public record HistoryEvent(
        Integer sequence,
        Type type,
        String recordId,
        String source,
        String topic,
        Integer partition,
        Long offset,
        Coordinates retryCoordinates,
        String group,
        Integer attempt,
        Long monotonicNanos,
        String phase,
        Outcome outcome,
        AckType ackType) {

    public HistoryEvent {
        if (sequence == null) {
            throw new IllegalArgumentException("sequence is required");
        }
        if (type == null) {
            throw new IllegalArgumentException("type is required");
        }
        if (type != Type.OFFSET_COMMITTED || recordId != null) {
            requireText(recordId, "recordId");
        }
        requireText(source, "source");
        if (group != null) {
            requireText(group, "group");
        }
        if (phase != null) {
            requireText(phase, "phase");
        }
        if (attempt != null && attempt < 1) {
            throw new IllegalArgumentException("attempt must be positive");
        }
        if (topic != null || partition != null || offset != null) {
            new Coordinates(topic, partition, offset);
        }
        if (type == Type.OFFSET_COMMITTED && (topic == null || group == null || retryCoordinates != null)) {
            throw new IllegalArgumentException(
                    "OFFSET_COMMITTED requires topic, partition, offset and group; no retryCoordinates");
        }
        if ((type == Type.HANDLER_FINISHED) != (outcome != null)) {
            throw new IllegalArgumentException("outcome is required and only allowed for HANDLER_FINISHED");
        }
        if ((type == Type.SHARE_ACK) != (ackType != null)) {
            throw new IllegalArgumentException("ackType is required and only allowed for SHARE_ACK");
        }
    }

    public Coordinates coordinates() {
        return topic == null ? null : new Coordinates(topic, partition, offset);
    }

    static void requireText(String value, String field) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(field + " must be a nonblank string");
        }
    }

    public record Coordinates(String topic, Integer partition, Long offset) {

        public Coordinates {
            requireText(topic, "topic (required with partition and offset)");
            if (partition == null || partition < 0 || offset == null || offset < 0) {
                throw new IllegalArgumentException("partition and offset must be nonnegative integers when topic is set");
            }
        }
    }

    public enum Type {
        PRODUCED, HANDLER_STARTED, HANDLER_FINISHED, EFFECT_RECORDED, DLQ_OBSERVED, OFFSET_COMMITTED,
        SHARE_ACK, STOPPED, RESTARTED, REDELIVERED
    }

    public enum Outcome { SUCCESS, FAILURE }

    public enum AckType { ACCEPT, RELEASE, REJECT, RENEW }
}
