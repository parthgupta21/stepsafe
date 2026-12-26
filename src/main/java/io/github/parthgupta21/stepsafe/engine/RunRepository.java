package io.github.parthgupta21.stepsafe.engine;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.locks.LockSupport;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.dao.TransientDataAccessException;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.TransactionException;
import org.springframework.transaction.support.TransactionOperations;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

@Repository
public class RunRepository {

    private static final int MAX_RECOVERIES = 5;
    private static final Duration DATABASE_RETRY = Duration.ofSeconds(20);

    private final JdbcClient jdbc;
    private final TransactionOperations transaction;
    private final JsonMapper json;

    RunRepository(JdbcClient jdbc, TransactionOperations transaction, JsonMapper json) {
        this.jdbc = jdbc;
        this.transaction = transaction;
        this.json = json;
    }

    public boolean create(UUID id, Workflow<?, ?> workflow, String idempotencyKey, JsonNode input) {
        return jdbc.sql("""
                INSERT INTO workflow_run (id, workflow_name, workflow_version, idempotency_key, input)
                VALUES (:id, :name, :version, :key, :input::jsonb)
                ON CONFLICT (workflow_name, idempotency_key) DO NOTHING
                """)
                .param("id", id)
                .param("name", workflow.name())
                .param("version", workflow.version())
                .param("key", idempotencyKey)
                .param("input", input.toString())
                .update() == 1;
    }

    public List<Run> claim(String worker, Duration lease, int limit, WorkflowRegistry registry) {
        failRunsThatKeepCrashing();
        List<Run> claimed = new ArrayList<>(claim(worker, lease, limit, registry, """
                status = 'RUNNING' AND lease_until < now()""", "lease_until", 1));
        if (claimed.size() < limit) {
            claimed.addAll(claim(worker, lease, limit - claimed.size(), registry, """
                    status = 'READY' AND ready_at <= now()""", "ready_at", 0));
        }
        return claimed;
    }

    private List<Run> claim(String worker, Duration lease, int limit, WorkflowRegistry registry,
            String condition, String order, int recoveries) {
        return jdbc.sql("""
                WITH picked AS MATERIALIZED (
                    SELECT id FROM workflow_run
                    WHERE %s AND (workflow_name, workflow_version) IN (:registered)
                    ORDER BY %s LIMIT :limit
                    FOR UPDATE SKIP LOCKED
                )
                UPDATE workflow_run r
                SET status = 'RUNNING', lease_owner = :worker, lease_token = r.lease_token + 1,
                    lease_until = now() + :lease * interval '1 millisecond',
                    recovery_count = r.recovery_count + :recoveries, updated_at = now()
                FROM picked WHERE r.id = picked.id
                RETURNING r.*
                """.formatted(condition, order))
                .param("registered", registry.namesAndVersions())
                .param("limit", limit)
                .param("worker", worker)
                .param("lease", lease.toMillis())
                .param("recoveries", recoveries)
                .query(this::toRun)
                .list();
    }

    private void failRunsThatKeepCrashing() {
        jdbc.sql("""
                UPDATE workflow_run
                SET status = 'FAILED', error = 'Workers crashed repeatedly without saving a step', updated_at = now()
                WHERE status = 'RUNNING' AND lease_until < now() AND recovery_count >= :max
                """)
                .param("max", MAX_RECOVERIES)
                .update();
    }

    public void renewLeases(Map<UUID, Long> tokensByRun, Duration lease) {
        jdbc.sql("""
                UPDATE workflow_run SET lease_until = now() + :lease * interval '1 millisecond'
                WHERE (id, lease_token) IN (:owned) AND status = 'RUNNING'
                """)
                .param("lease", lease.toMillis())
                .param("owned", tokensByRun.entrySet().stream()
                        .map(e -> new Object[] {e.getKey(), e.getValue()}).toList())
                .update();
    }

    public void release(UUID runId, long leaseToken) {
        jdbc.sql("""
                UPDATE workflow_run SET status = 'READY', ready_at = now(), updated_at = now()
                WHERE id = :id AND lease_token = :token AND status = 'RUNNING'
                """)
                .param("id", runId)
                .param("token", leaseToken)
                .update();
    }

    List<SavedStep> savedSteps(UUID runId) {
        return jdbc.sql("SELECT * FROM workflow_step WHERE run_id = :id ORDER BY position")
                .param("id", runId)
                .query((row, n) -> new SavedStep(
                        row.getInt("position"), row.getString("name"), json.readTree(row.getString("result"))))
                .list();
    }

    void saveStep(Run run, SavedStep step) {
        whileOwned(run, () -> {
            jdbc.sql("""
                    INSERT INTO workflow_step (run_id, position, name, result)
                    VALUES (:run, :position, :name, :result::jsonb)
                    ON CONFLICT (run_id, position) DO NOTHING
                    """)
                    .param("run", run.id())
                    .param("position", step.position())
                    .param("name", step.name())
                    .param("result", step.result().toString())
                    .update();
            jdbc.sql("UPDATE workflow_run SET recovery_count = 0, updated_at = now() WHERE id = :id")
                    .param("id", run.id())
                    .update();
        });
    }

    void complete(Run run, JsonNode output) {
        finish(run, "COMPLETED", output.toString(), null);
    }

    void fail(Run run, Exception e) {
        finish(run, "FAILED", null, e.toString());
    }

    private void finish(Run run, String status, String output, String error) {
        whileOwned(run, () -> jdbc.sql("""
                UPDATE workflow_run
                SET status = :status, output = :output::jsonb, error = :error, updated_at = now()
                WHERE id = :id
                """)
                .param("status", status)
                .param("output", output)
                .param("error", error)
                .param("id", run.id())
                .update());
    }

    // The row lock and token check must share the transaction with the change. Checked separately,
    // another worker could take the run over between the check and the write.
    private void whileOwned(Run run, Runnable change) {
        long deadline = System.nanoTime() + DATABASE_RETRY.toNanos();
        while (true) {
            try {
                transaction.executeWithoutResult(status -> {
                    lockIfOwned(run);
                    change.run();
                });
                return;
            } catch (TransientDataAccessException | DataAccessResourceFailureException | TransactionException e) {
                if (System.nanoTime() > deadline) {
                    throw new StopRun("Database is unavailable");
                }
                LockSupport.parkNanos(Duration.ofMillis(500).toNanos());
            }
        }
    }

    private void lockIfOwned(Run run) {
        jdbc.sql("""
                SELECT 1 FROM workflow_run
                WHERE id = :id AND lease_token = :token AND status = 'RUNNING'
                FOR UPDATE
                """)
                .param("id", run.id())
                .param("token", run.leaseToken())
                .query(Integer.class)
                .optional()
                .orElseThrow(() -> new StopRun("Another worker owns the run"));
    }

    private Run toRun(ResultSet row, int n) throws SQLException {
        return new Run(
                row.getObject("id", UUID.class),
                row.getString("workflow_name"),
                row.getInt("workflow_version"),
                json.readTree(row.getString("input")),
                row.getLong("lease_token"));
    }
}
