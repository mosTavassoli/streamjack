package io.github.mostavassoli.streamjack.consumer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.fasterxml.jackson.databind.JsonMappingException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class DemoConfigTest {
    private static final String CONFIG = """
            bootstrap: localhost:9092
            input: demo-input
            output: demo-output
            dlq: demo-dlq
            group: demo-group
            start: ['a path with spaces/java', '-cp', 'one argument with spaces', 'DemoConsumer']
            """;

    @Test
    void preservesArgvBoundaries(@TempDir Path temp) throws Exception {
        var config = DemoConfig.read(Files.writeString(temp.resolve("demo.yaml"), CONFIG));
        assertEquals(List.of("a path with spaces/java", "-cp", "one argument with spaces", "DemoConsumer"),
                config.start());
        assertEquals("demo-group", config.group());
    }

    @Test
    void rejectsOverlappingTopicsBeforeLaunch(@TempDir Path temp) throws Exception {
        var config = Files.writeString(temp.resolve("demo.yaml"), CONFIG.replace("demo-output", "demo-input"));
        assertThrows(JsonMappingException.class, () -> DemoConfig.read(config));
    }
}
