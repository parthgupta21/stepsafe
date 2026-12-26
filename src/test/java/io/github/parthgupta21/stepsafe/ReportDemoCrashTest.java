package io.github.parthgupta21.stepsafe;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class ReportDemoCrashTest {

    @TempDir Path dir;

    @Test
    void killedAfterStepTwoContinuesWithStepThree() throws Exception {
        assertEquals(List.of("running search", "running summarize"), runDemo(1, "summarize"));
        assertEquals(List.of("running email", "done"), runDemo(0));
        assertEquals(List.of("done"), runDemo(0));
    }

    private List<String> runDemo(int expectedExitCode, String... args) throws Exception {
        List<String> command = new ArrayList<>(List.of(
                Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "-cp", System.getProperty("java.class.path"), ReportDemo.class.getName()));
        command.addAll(List.of(args));
        Process process = new ProcessBuilder(command).directory(dir.toFile()).redirectErrorStream(true).start();
        List<String> output = process.inputReader().lines().toList();
        assertEquals(expectedExitCode, process.waitFor(), () -> String.join("\n", output));
        return output;
    }
}
