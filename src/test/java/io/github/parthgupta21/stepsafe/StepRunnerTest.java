package io.github.parthgupta21.stepsafe;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.fail;

import java.nio.file.Path;
import java.util.List;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class StepRunnerTest {

    record Findings(List<String> links) {}

    @TempDir Path dir;
    Path file;

    @BeforeEach
    void setUp() {
        file = dir.resolve("run.json");
    }

    @Test
    void savedStepReturnsItsResultWithoutRunningAgain() throws Exception {
        Findings findings = new Findings(List.of("a.com", "b.com"));
        new StepRunner(file).step("search", Findings.class, () -> findings);

        Findings replayed = new StepRunner(file).step("search", Findings.class, () -> fail("ran again"));

        assertEquals(findings, replayed);
    }

    @Test
    void stepWithNoResultDoesNotRunAgain() throws Exception {
        new StepRunner(file).step("email", Void.class, () -> null);

        assertNull(new StepRunner(file).step("email", Void.class, () -> fail("ran again")));
    }

    @Test
    void failedStepRunsAgainAndKeepsEarlierSteps() throws Exception {
        StepRunner first = new StepRunner(file);
        first.step("search", String.class, () -> "10 links");
        assertThrows(IllegalStateException.class, () -> first.step("summarize", String.class, () -> {
            throw new IllegalStateException("AI is down");
        }));

        StepRunner second = new StepRunner(file);

        assertEquals("10 links", second.step("search", String.class, () -> fail("ran again")));
        assertEquals("report", second.step("summarize", String.class, () -> "report"));
    }

    @Test
    void sameNameTwiceInOneRunIsRejected() throws Exception {
        StepRunner runner = new StepRunner(file);
        runner.step("summarize", String.class, () -> "page 1");

        assertThrows(IllegalArgumentException.class,
                () -> runner.step("summarize", String.class, () -> "page 2"));
    }
}
