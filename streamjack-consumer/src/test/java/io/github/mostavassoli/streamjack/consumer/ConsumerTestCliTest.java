package io.github.mostavassoli.streamjack.consumer;

import static org.junit.jupiter.api.Assertions.*;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import org.junit.jupiter.api.Test;

class ConsumerTestCliTest {
    @Test
    void helpDoesNotLaunchAndListsTheExitCodes() {
        var out = new ByteArrayOutputStream();
        int exit = ConsumerTestCli.execute(new String[]{"--help"}, new PrintStream(out, false, StandardCharsets.UTF_8),
                System.err, (ignored, log) -> fail("help must not collect"));
        assertEquals(0, exit);
        String text = out.toString(StandardCharsets.UTF_8);
        for (String line : new String[]{"run <config.yaml> [output-folder] [--disposable-kafka]", "0  CLEAN or help",
                "1  NOT_CLEAN with complete evidence", "2  Invalid config or arguments",
                "3  Runtime failure", "4  Preflight rejected", "5  MISSED_WINDOW or PARTIAL evidence"}) {
            assertTrue(text.contains(line), text);
        }
    }

    @Test
    void badArgumentsNeverCollect() {
        var err = new ByteArrayOutputStream();
        int exit = ConsumerTestCli.execute(new String[]{"other", "config.yaml"}, System.out,
                new PrintStream(err, false, StandardCharsets.UTF_8), (ignored, log) -> fail("invalid args must not collect"));
        assertEquals(2, exit);
        assertTrue(err.toString(StandardCharsets.UTF_8).contains("Usage:"));
    }
}
