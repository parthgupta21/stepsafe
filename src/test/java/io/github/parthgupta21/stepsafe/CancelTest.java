package io.github.parthgupta21.stepsafe;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import java.util.UUID;
import org.junit.jupiter.api.Test;

class CancelTest extends IntegrationTest {

    @Test
    void waitingRunIsCancelledAtOnce() throws Exception {
        UUID run = startRun("approval", "\"x\"");
        awaitStatus(run, "WAITING");

        assertThat(cancel(run)).isEqualTo(202);

        assertThat(status(run)).isEqualTo("CANCELLED");
        assertThat(cancel(run)).isEqualTo(409);
        assertThat(post("/v1/runs/" + run + "/approvals/manager-ok", "{\"approved\": true}").status()).isEqualTo(409);
    }

    @Test
    void runningRunStopsAfterItsCurrentStep() throws Exception {
        jdbc.sql("DROP TABLE IF EXISTS effect, gate").update();
        jdbc.sql("CREATE TABLE effect (key text NOT NULL)").update();
        jdbc.sql("CREATE TABLE gate AS SELECT false AS open").update();
        UUID run = startRun("three-effects", "\"x\"");
        await().until(() -> effects(run) == 1);

        assertThat(cancel(run)).isEqualTo(202);
        assertThat(status(run)).isEqualTo("RUNNING");
        jdbc.sql("UPDATE gate SET open = true").update();

        awaitStatus(run, "CANCELLED");
        assertThat(effects(run)).isEqualTo(1);
    }

    @Test
    void finishedAndUnknownRunsCannotBeCancelled() throws Exception {
        UUID run = startRun("twenty-steps", "\"x\"");
        awaitStatus(run, "COMPLETED");

        assertThat(cancel(run)).isEqualTo(409);
        assertThat(cancel(UUID.randomUUID())).isEqualTo(404);
    }

    @Test
    void listIsPagedAndFiltered() throws Exception {
        for (int i = 0; i < 51; i++) {
            startRun("sleeping", "\"P1D\"");
        }
        var first = get("/v1/runs").body();
        assertThat(first).hasSize(50);
        var second = get("/v1/runs?cursor=" + first.get(49).get("runId").asString()).body();
        assertThat(second).isNotEmpty();
        assertThat(second.findValuesAsString("runId")).doesNotContainAnyElementsOf(first.findValuesAsString("runId"));
        assertThat(get("/v1/runs?status=CANCELLED").body().findValuesAsString("status")).allMatch("CANCELLED"::equals);
        assertThat(get("/v1/runs?cursor=" + UUID.randomUUID()).status()).isEqualTo(400);
        assertThat(get("/v1/runs?status=nonsense").status()).isEqualTo(400);
    }

    private int cancel(UUID run) throws Exception {
        return post("/v1/runs/" + run + "/cancel", "").status();
    }

    private int effects(UUID run) {
        return jdbc.sql("SELECT count(*) FROM effect WHERE key LIKE ? || '%'")
                .param(run.toString()).query(Integer.class).single();
    }
}
