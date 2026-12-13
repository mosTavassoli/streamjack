package io.github.mostavassoli.streamjack.consumer;

import io.github.mostavassoli.streamjack.core.history.HistoryEvent.Coordinates;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import org.apache.kafka.clients.consumer.ConsumerRecord;

/** Project each distinct Kafka append into at most one history event, before the position is discarded. */
final class DestinationEvidence {
    private final HashMap<ByteBuffer, String> inputIds = new HashMap<>();
    private final HashMap<Coordinates, ByteBuffer> seen = new HashMap<>();
    private final LinkedHashSet<String> reasons = new LinkedHashSet<>();

    DestinationEvidence(Iterable<String> inputKeys) {
        inputKeys.forEach(key -> inputIds.put(ByteBuffer.wrap(key.getBytes(StandardCharsets.UTF_8)), key));
    }

    /** Returns the matching input ID only on the first observation of this append. */
    String correlate(ConsumerRecord<byte[], byte[]> record) {
        var position = new Coordinates(record.topic(), record.partition(), record.offset());
        var key = record.key() == null ? ByteBuffer.allocate(0) : ByteBuffer.wrap(record.key());
        var firstKey = seen.get(position);
        if (firstKey != null) {
            if (!firstKey.equals(key)) {
                reasons.add("Conflicting keys at one append position on " + record.topic());
            }
            return null;
        }
        seen.put(position, ByteBuffer.wrap(key.array().clone()));
        String input = inputIds.get(key);
        if (input == null) {
            reasons.add("Unexpected key on " + record.topic());
        }
        return input;
    }

    List<String> reasons() {
        return List.copyOf(reasons);
    }
}
