package io.github.mostavassoli.streamjack.consumer;

import static org.junit.jupiter.api.Assertions.*;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class ResetCommandTest {
    @TempDir
    private Path folder;

    @Test
    void runsTheCommandAndKeepsWhatItPrints() throws Exception {
        var file = Files.writeString(folder.resolve("rows"), "old");
        var log = folder.resolve(ResetCommand.FILE);
        ResetCommand.run(java(Clear.class.getName(), file.toString()), log);
        assertFalse(Files.exists(file));
        assertTrue(Files.readString(log).contains("cleared"));

        Files.writeString(file, "old");
        ResetCommand.run(java(Clear.class.getName(), file.toString()), null);
        assertFalse(Files.exists(file));
    }

    @Test
    void rejectsTheTrialIfTheCommandFails() {
        var log = folder.resolve(ResetCommand.FILE);
        var failed = assertThrows(TrialPreflight.Rejected.class, () -> ResetCommand.run(java("no.such.Class"), log));
        assertTrue(failed.getMessage().contains("exited with code 1"), failed.getMessage());
        var missing = assertThrows(TrialPreflight.Rejected.class,
                () -> ResetCommand.run(List.of("streamjack-no-such-command"), log));
        assertTrue(missing.getMessage().contains("could not be started"), missing.getMessage());
    }

    private static List<String> java(String... arguments) {
        var command = new ArrayList<>(List.of(ProcessHandle.current().info().command().orElseThrow(), "-cp",
                System.getProperty("java.class.path")));
        command.addAll(List.of(arguments));
        return command;
    }

    public static final class Clear {
        private Clear() {
        }

        public static void main(String[] args) throws Exception {
            Files.delete(Path.of(args[0]));
            System.out.println("cleared");
        }
    }
}
