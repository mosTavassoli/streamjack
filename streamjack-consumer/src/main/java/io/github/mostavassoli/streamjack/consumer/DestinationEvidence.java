package io.github.mostavassoli.streamjack.consumer;

import io.github.mostavassoli.streamjack.core.history.HistoryEvent.Coordinates;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import org.apache.kafka.clients.consumer.ConsumerRecord;

/** Project each distinct Kafka append into at most one history event, before the position is discarded. */
final class DestinationEvidence {
    private final HashMap<ByteBuffer, String> inputIds = new HashMap<>();
    private final HashMap<Coordinates, ByteBuffer> seen = new HashMap<>();
    private final LinkedHashSet<String> reasons = new LinkedHashSet<>();
    private final String header;

    DestinationEvidence(Iterable<String> inputKeys) {
        this(null, Map.of());
        inputKeys.forEach(key -> register(key, key));
    }

    DestinationEvidence(String header, Map<String, String> correlationToId) {
        this.header = header;
        correlationToId.forEach(this::register);
    }

    private void register(String value, String id) {
        inputIds.put(ByteBuffer.wrap(value.getBytes(StandardCharsets.UTF_8)), id);
    }

    /** Returns the matching input ID only on the first observation of this append. */
    String correlate(ConsumerRecord<byte[], byte[]> record) {
        var position = new Coordinates(record.topic(), record.partition(), record.offset());
        byte[] value = record.key();
        if (header != null) {
            var matches = record.headers().headers(header).iterator();
            value = matches.hasNext() ? matches.next().value() : null;
            if (value == null || value.length == 0 || matches.hasNext()) {
                reasons.add("Missing, empty or repeated correlation header on " + record.topic());
                return null;
            }
        }
        var key = value == null ? ByteBuffer.allocate(0) : ByteBuffer.wrap(value);
        var firstKey = seen.get(position);
        if (firstKey != null) {
            if (!firstKey.equals(key)) {
                reasons.add("Conflicting " + label() + "s at one append position on " + record.topic());
            }
            return null;
        }
        seen.put(position, ByteBuffer.wrap(key.array().clone()));
        String input = inputIds.get(key);
        if (input == null) {
            reasons.add("Unexpected " + label() + " on " + record.topic());
        }
        return input;
    }

    private String label() {
        return header == null ? "key" : "correlation header";
    }

    List<String> reasons() {
        return List.copyOf(reasons);
    }
}
