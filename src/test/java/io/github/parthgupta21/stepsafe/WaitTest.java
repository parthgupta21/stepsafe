package io.github.parthgupta21.stepsafe;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.test.context.TestPropertySource;

@TestPropertySource(properties = "stepsafe.worker.threads=1")
class WaitTest extends IntegrationTest {

    @Test
    void sleepingRunContinuesWithoutRepeatingEarlierSteps() throws Exception {
        UUID run = startRun("sleeping", "\"PT1S\"");

        awaitStatus(run, "COMPLETED");
        assertThat(TestWorkflows.CALLS).containsEntry(run + ":before", 1).containsEntry(run + ":after", 1);
    }

    @Test
    void waitingRunsDoNotHoldTheOnlyThread() throws Exception {
        for (int i = 0; i < 5; i++) {
            startRun("sleeping", "\"P3D\"");
            awaitStatus(startRun("approval", "\"x\""), "WAITING");
        }

        awaitStatus(startRun("twenty-steps", "\"x\""), "COMPLETED");
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void decisionReachesTheWorkflow(boolean approved) throws Exception {
        UUID run = startRun("approval", "\"x\"");
        awaitStatus(run, "WAITING");

        assertThat(decide(run, "manager-ok", approved).status()).isEqualTo(200);

        awaitStatus(run, "COMPLETED");
        assertThat(get("/v1/runs/" + run).body().get("output").asString()).isEqualTo(approved + ":fine");
        assertThat(TestWorkflows.CALLS).containsEntry(run + ":before", 1);
    }

    @Test
    void onlyOneOfManyDecisionsCounts() throws Exception {
        UUID run = startRun("approval", "\"x\"");
        awaitStatus(run, "WAITING");
        List<Callable<Integer>> decisions = IntStream.range(0, 20)
                .mapToObj(i -> (Callable<Integer>) () -> decide(run, "manager-ok", i % 2 == 0).status()).toList();

        try (ExecutorService pool = Executors.newFixedThreadPool(20)) {
            List<Integer> statuses = new ArrayList<>();
            for (var result : pool.invokeAll(decisions)) {
                statuses.add(result.get());
            }
            assertThat(statuses).containsOnlyOnce(200).containsOnly(200, 409);
        }
    }

    @Test
    void wrongDecisionsAreRejected() throws Exception {
        UUID run = startRun("approval", "\"x\"");
        awaitStatus(run, "WAITING");

        assertThat(decide(run, "before", true).status()).isEqualTo(409);
        assertThat(decide(run, "no-such-step", true).status()).isEqualTo(409);
        assertThat(decide(UUID.randomUUID(), "manager-ok", true).status()).isEqualTo(404);
        assertThat(post("/v1/runs/" + run + "/approvals/manager-ok", "{}").status()).isEqualTo(400);
        assertThat(post("/v1/runs/" + run + "/approvals/manager-ok",
                "{\"approved\": true, \"comment\": \"a\\u0000b\"}").status()).isEqualTo(400);
        assertThat(post("/v1/runs/" + run + "/approvals/manager-ok",
                "{\"approved\": true, \"comment\": \"" + "x".repeat(300_000) + "\"}").status()).isEqualTo(400);
        assertThat(status(run)).isEqualTo("WAITING");
    }

    private Response decide(UUID run, String step, boolean approved) throws Exception {
        return post("/v1/runs/" + run + "/approvals/" + step,
                "{\"approved\": " + approved + ", \"comment\": \"fine\"}");
    }
}
