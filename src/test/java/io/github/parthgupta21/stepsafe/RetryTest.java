package io.github.parthgupta21.stepsafe;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import tools.jackson.databind.JsonNode;

@ExtendWith(OutputCaptureExtension.class)
class RetryTest extends IntegrationTest {

    @Test
    void stepThatFailsTwiceSucceedsOnTheThirdAttempt() throws Exception {
        UUID run = startRun("fails-twice", "\"x\"");

        awaitStatus(run, "COMPLETED");
        assertThat(TestWorkflows.CALLS).containsEntry(run + ":call", 3);
        assertThat(firstStep(run).get("attempts").asInt()).isEqualTo(3);
    }

    @Test
    void failedRunContinuesAfterAnOperatorRetries() throws Exception {
        TestWorkflows.outage = true;
        UUID run = startRun("failing", "\"x\"");
        awaitStatus(run, "FAILED");
        assertThat(TestWorkflows.CALLS).containsEntry(run + ":call", 3);
        assertThat(get("/v1/runs/" + run).body().get("error").asString()).contains("call", "service is down");

        TestWorkflows.outage = false;
        assertThat(post("/v1/runs/" + run + "/retry", "").status()).isEqualTo(202);

        awaitStatus(run, "COMPLETED");
        assertThat(TestWorkflows.CALLS).containsEntry(run + ":call", 4);
        assertThat(post("/v1/runs/" + run + "/retry", "").status()).isEqualTo(409);
    }

    @ParameterizedTest
    @CsvSource({"huge, 1, 256 KB", "slow, 3, took longer", "a planted-secret, 1, NonRetryable"})
    void badStepFailsWithAClearError(String kind, int attempts, String error, CapturedOutput output) throws Exception {
        UUID run = startRun("bad-step", json.writeValueAsString(kind));

        awaitStatus(run, "FAILED");
        assertThat(TestWorkflows.CALLS).containsEntry(run + ":call", attempts);
        assertThat(get("/v1/runs/" + run).body().get("error").asString()).contains(error);
        assertThat(output).doesNotContain("planted-secret");
    }

    @ParameterizedTest
    @CsvSource({"error, 3, real reason", "nul, 1, NUL character", "unreadable, 1, cannot be read back as Runnable"})
    void stepWithAnUnusableOutcomeKeepsItsReason(String kind, int attempts, String error) throws Exception {
        UUID run = startRun("odd-results", json.writeValueAsString(kind));

        awaitStatus(run, "FAILED");
        assertThat(TestWorkflows.CALLS).containsEntry(run + ":call", attempts);
        assertThat(get("/v1/runs/" + run).body().get("error").asString()).contains(error);
        assertThat(firstStep(run).get("status").asString()).isEqualTo("FAILED");
    }

    @Test
    void stepNameThatCannotBeUsedInAUrlFailsTheRun() throws Exception {
        UUID run = startRun("odd-results", "\"bad-name\"");

        awaitStatus(run, "FAILED");
        assertThat(get("/v1/runs/" + run).body().get("error").asString()).contains("Step names", "legal/ok");
    }

    private JsonNode firstStep(UUID run) throws Exception {
        return get("/v1/runs/" + run).body().get("steps").get(0);
    }
}
