package io.github.mostavassoli.streamjack.consumer;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.dataformat.yaml.YAMLFactory;
import java.io.IOException;
import java.nio.file.Path;
import java.util.List;
import java.util.Set;

/** Temporary config for the trusted walking-skeleton example, not the public ConsumerTest schema. */
record DemoConfig(String bootstrap, String input, String output, String dlq, String group, List<String> start) {

    DemoConfig {
        if (blank(bootstrap) || blank(input) || blank(output) || blank(dlq) || blank(group)
                || input.equals(output) || input.equals(dlq) || output.equals(dlq)
                || start == null || start.isEmpty() || start.stream().anyMatch(DemoConfig::blank)) {
            throw new IllegalArgumentException("Expected broker, three distinct topics, group and start argv");
        }
        start = List.copyOf(start);
    }

    static DemoConfig read(Path file) throws IOException {
        return new ObjectMapper(new YAMLFactory()).readValue(file.toFile(), DemoConfig.class);
    }

    Set<String> topics() {
        return Set.of(input, output, dlq);
    }

    private static boolean blank(String text) {
        return text == null || text.isBlank();
    }
}
