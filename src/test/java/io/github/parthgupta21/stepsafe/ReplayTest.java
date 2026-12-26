package io.github.parthgupta21.stepsafe;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import java.util.UUID;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class ReplayTest extends IntegrationTest {

    @BeforeEach
    void reset() {
        TestWorkflows.crash = false;
        TestWorkflows.changed = false;
    }

    @Test
    void crashedRunContinuesWithoutRepeatingSavedSteps() throws Exception {
        TestWorkflows.crash = true;
        UUID run = startRun("twenty-steps", "\"x\"");
        awaitSavedSteps(run, 10);

        TestWorkflows.crash = false;

        awaitStatus(run, "COMPLETED");
        for (int i = 1; i <= 20; i++) {
            assertThat(TestWorkflows.CALLS).containsEntry(run + ":step-" + i, 1);
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"renamed-step", "removed-step"})
    void changedStepOrderFailsTheRun(String workflow) throws Exception {
        TestWorkflows.crash = true;
        UUID run = startRun(workflow, "\"x\"");
        awaitSavedSteps(run, 1);

        TestWorkflows.changed = true;
        TestWorkflows.crash = false;

        awaitStatus(run, "FAILED");
        assertThat(get("/v1/runs/" + run).body().get("error").asString())
                .contains("Non-deterministic workflow");
    }

    @Test
    void workflowCannotSwallowAChangedStep() throws Exception {
        TestWorkflows.crash = true;
        UUID run = startRun("swallows-exceptions", "\"x\"");
        awaitSavedSteps(run, 1);
        TestWorkflows.changed = true;
        TestWorkflows.crash = false;

        awaitStatus(run, "FAILED");
        assertThat(TestWorkflows.CALLS).doesNotContainKey(run + ":later");
    }

    @Test
    void mapsKeepTheirOrderAfterReplay() throws Exception {
        awaitStatus(startRun("one-step-per-key", "\"x\""), "COMPLETED");
    }

    @Test
    void errorInWorkflowCodeKeepsItsReason() throws Exception {
        UUID run = startRun("broken-code", "\"x\"");

        awaitStatus(run, "FAILED");
        assertThat(get("/v1/runs/" + run).body().get("error").asString()).contains("StackOverflowError", "real reason");
    }

    @Test
    void amountsKeepEveryDigitAfterReplay() throws Exception {
        UUID run = startRun("odd-results", "\"12345678901234567.123456789\"");

        awaitStatus(run, "COMPLETED");
        assertThat(get("/v1/runs/" + run).body().get("output").asString()).isEqualTo("12345678901234567.123456789");
    }

    private void awaitSavedSteps(UUID run, int expected) {
        await().dontCatchUncaughtExceptions().until(() -> jdbc.sql("SELECT count(*) FROM workflow_step WHERE run_id = ?")
                .param(run).query(Integer.class).single() == expected);
    }
}
