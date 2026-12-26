package io.github.parthgupta21.stepsafe.engine;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.parthgupta21.stepsafe.IntegrationTest;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.stream.IntStream;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.TestPropertySource;
import tools.jackson.databind.node.StringNode;

@ActiveProfiles(profiles = "api", inheritProfiles = false)
@TestPropertySource(properties = "spring.datasource.hikari.maximum-pool-size=20")
class FencingTest extends IntegrationTest {

    private static final Duration LEASE = Duration.ofHours(1);

    @Autowired RunRepository runs;
    @Autowired WorkflowRegistry registry;

    @BeforeEach
    void removeOldRuns() {
        jdbc.sql("DELETE FROM workflow_run").update();
    }

    @Test
    void oldOwnerCannotSaveAfterTakeover() throws Exception {
        startRun("twenty-steps", "\"x\"");
        Run old = claimOne("worker-a");
        expireLeases();
        Run current = claimOne("worker-b");

        assertThat(current.leaseToken()).isEqualTo(old.leaseToken() + 1);
        assertThatThrownBy(() -> runs.saveStep(old, step("from A"))).isInstanceOf(StopRun.class);
        assertThatThrownBy(() -> runs.complete(old, StringNode.valueOf("from A"))).isInstanceOf(StopRun.class);
        runs.release(old.id(), old.leaseToken());

        runs.saveStep(current, step("from B"));
        assertThat(runs.savedSteps(current.id())).containsExactly(step("from B"));
        assertThat(status(current.id())).isEqualTo("RUNNING");
    }

    @Test
    void oldOwnerCannotRenewALostLease() throws Exception {
        startRun("twenty-steps", "\"x\"");
        Run old = claimOne("worker-a");
        expireLeases();
        Run current = claimOne("worker-b");
        expireLeases();

        runs.renewLeases(Map.of(old.id(), old.leaseToken()), LEASE);
        assertThat(claimOne("worker-c").leaseToken()).isEqualTo(current.leaseToken() + 1);
    }

    @Test
    void renewedLeaseIsNotTakenOver() throws Exception {
        startRun("twenty-steps", "\"x\"");
        Run run = claimOne("worker-a");
        expireLeases();
        runs.renewLeases(Map.of(run.id(), run.leaseToken()), LEASE);

        assertThat(runs.claim("worker-b", LEASE, 1, registry)).isEmpty();
    }

    @Test
    void twentyWorkersNeverShareARun() throws Exception {
        int total = 10_000;
        jdbc.sql("""
                INSERT INTO workflow_run (id, workflow_name, workflow_version, idempotency_key, input, ready_at)
                SELECT gen_random_uuid(), 'twenty-steps', 1, 'claim-' || n, '"x"', now() - interval '1 hour'
                FROM generate_series(1, ?) n
                """).param(total).update();

        assertThat(claimWithTwentyWorkers()).hasSize(total).allMatch(claim -> claim.endsWith(":1"));
        expireLeases();
        assertThat(claimWithTwentyWorkers()).hasSize(total).allMatch(claim -> claim.endsWith(":2"));
    }

    @Test
    void runThatKeepsCrashingWorkersFails() throws Exception {
        UUID run = startRun("twenty-steps", "\"x\"");
        for (int crash = 0; crash < 6; crash++) {
            claimOne("worker");
            expireLeases();
        }

        assertThat(runs.claim("worker", LEASE, 1, registry)).isEmpty();
        assertThat(status(run)).isEqualTo("FAILED");
    }

    @Test
    void savingAStepAgainAfterALostReplyAddsNoSecondEvent() throws Exception {
        startRun("twenty-steps", "\"x\"");
        Run run = claimOne("worker");
        runs.saveStep(run, step("done"));
        runs.saveStep(run, step("done"));

        assertThat(jdbc.sql("SELECT count(*) FROM outbox_event WHERE run_id = ? AND type = 'StepCompleted'")
                .param(run.id()).query(Integer.class).single()).isEqualTo(1);
    }

    @Test
    void cleanupDeletesOnlyOldFinishedRuns() throws Exception {
        for (int i = 0; i < 3; i++) {
            startRun("twenty-steps", "\"x\"");
            runs.complete(claimOne("worker"), StringNode.valueOf("done"));
        }
        UUID unfinished = startRun("twenty-steps", "\"x\"");

        assertThat(runs.deleteFinishedBefore(Duration.ofDays(1), 2)).isZero();
        jdbc.sql("UPDATE workflow_run SET updated_at = now() - interval '2 days'").update();
        assertThat(runs.deleteFinishedBefore(Duration.ofDays(1), 2)).isEqualTo(2);
        assertThat(runs.deleteFinishedBefore(Duration.ofDays(1), 2)).isEqualTo(1);
        assertThat(status(unfinished)).isEqualTo("READY");
    }

    private Set<String> claimWithTwentyWorkers() throws Exception {
        try (ExecutorService pool = Executors.newFixedThreadPool(20)) {
            Set<String> claims = new HashSet<>();
            for (Future<List<Run>> worker : pool.invokeAll(IntStream.range(0, 20).mapToObj(this::claimEverything).toList())) {
                for (Run run : worker.get()) {
                    assertThat(claims.add(run.id() + ":" + run.leaseToken())).as("claimed twice").isTrue();
                }
            }
            return claims;
        }
    }

    private Callable<List<Run>> claimEverything(int worker) {
        return () -> {
            List<Run> mine = new ArrayList<>();
            List<Run> batch;
            do {
                batch = runs.claim("worker-" + worker, LEASE, 50, registry);
                mine.addAll(batch);
            } while (!batch.isEmpty());
            return mine;
        };
    }

    private Run claimOne(String worker) {
        jdbc.sql("UPDATE workflow_run SET ready_at = now() - interval '1 hour'").update();
        return runs.claim(worker, LEASE, 1, registry).getFirst();
    }

    private void expireLeases() {
        jdbc.sql("UPDATE workflow_run SET lease_until = now() - interval '1 hour' WHERE status = 'RUNNING'").update();
    }

    private SavedStep step(String result) {
        return new SavedStep(0, "step-1", true, 1, StringNode.valueOf(result));
    }
}
