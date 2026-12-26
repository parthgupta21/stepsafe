package io.github.parthgupta21.stepsafe;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import io.github.parthgupta21.stepsafe.engine.RunRepository;
import java.util.UUID;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.beans.factory.annotation.Autowired;

class ReplayTest extends IntegrationTest {

    @Autowired RunRepository runs;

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

        restart();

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
        restart();

        awaitStatus(run, "FAILED");
        assertThat(get("/v1/runs/" + run).body().get("error").asString())
                .contains("NonDeterministicWorkflowException");
    }

    @Test
    void failedStepFailsTheRunWithItsReason() throws Exception {
        UUID run = startRun("failing", "\"x\"");

        awaitStatus(run, "FAILED");
        assertThat(get("/v1/runs/" + run).body().get("error").asString()).contains("call", "service is down");
    }

    private void awaitSavedSteps(UUID run, int expected) {
        await().until(() -> jdbc.sql("SELECT count(*) FROM workflow_step WHERE run_id = ?")
                .param(run).query(Integer.class).single() == expected);
    }

    private void restart() {
        TestWorkflows.crash = false;
        runs.makeInterruptedRunsReady();
    }
}
