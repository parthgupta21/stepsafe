package io.github.parthgupta21.stepsafe.engine;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.locks.LockSupport;
import java.util.function.Supplier;
import org.springframework.dao.DataAccessException;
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
    private static final int MAX_ERROR_LENGTH = 1000;
    private static final Duration DATABASE_RETRY = Duration.ofSeconds(20);
    /** Shorter than a lease. A healthy save never pauses this long, because it makes no outside calls. */
    private static final Duration MAX_FREEZE = Duration.ofSeconds(10);
    private static final String FROZEN_TOO_LONG = "25P03";

    private final JdbcClient jdbc;
    private final TransactionOperations transaction;
    private final JsonMapper json;
    private final EngineMetrics metrics;
    private final RunTracing tracing;

    RunRepository(JdbcClient jdbc, TransactionOperations transaction, JsonMapper json, EngineMetrics metrics,
            RunTracing tracing) {
        this.jdbc = jdbc;
        this.transaction = transaction;
        this.json = json;
        this.metrics = metrics;
        this.tracing = tracing;
    }

    public boolean create(UUID id, Workflow<?, ?> workflow, String idempotencyKey, JsonNode input) {
        return jdbc.sql("""
                WITH created AS (
                    INSERT INTO workflow_run (id, workflow_name, workflow_version, idempotency_key, input, trace_parent)
                    VALUES (:id, :name, :version, :key, :input::jsonb, :trace)
                    ON CONFLICT (workflow_name, idempotency_key) DO NOTHING
                    RETURNING id
                )
                INSERT INTO outbox_event (run_id, type) SELECT id, 'RunStarted' FROM created
                """)
                .param("id", id)
                .param("name", workflow.name())
                .param("version", workflow.version())
                .param("key", idempotencyKey)
                .param("input", input.toString())
                .param("trace", tracing.currentTraceParent())
                .update() == 1;
    }

    public List<Run> claim(String worker, Duration lease, int limit, WorkflowRegistry registry) {
        closeRunsThatMustNotContinue();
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
                ), claimed AS (
                UPDATE workflow_run r
                SET status = 'RUNNING', lease_owner = :worker, lease_token = r.lease_token + 1,
                    lease_until = now() + :lease * interval '1 millisecond',
                    recovery_count = r.recovery_count + :recoveries, updated_at = now()
                FROM picked WHERE r.id = picked.id
                RETURNING r.*, extract(epoch FROM now() - r.ready_at) * 1000 AS waited
                ), recovered AS (
                    INSERT INTO outbox_event (run_id, type)
                    SELECT id, 'RunRecovered' FROM claimed WHERE :recoveries > 0
                )
                SELECT * FROM claimed
                """.formatted(condition, order))
                .param("registered", registry.namesAndVersions())
                .param("limit", limit)
                .param("worker", worker)
                .param("lease", lease.toMillis())
                .param("recoveries", recoveries)
                .query((row, n) -> {
                    if (recoveries > 0) {
                        metrics.recovered();
                    } else {
                        metrics.pickedUp(Duration.ofMillis(row.getLong("waited")));
                    }
                    return toRun(row);
                })
                .list();
    }

    // Skips locked rows, because every claim runs this first and one frozen worker would stop them all.
    private void closeRunsThatMustNotContinue() {
        jdbc.sql("""
                WITH picked AS MATERIALIZED (
                    SELECT id FROM workflow_run
                    WHERE status = 'RUNNING' AND lease_until < now() AND (cancel_requested OR recovery_count >= :max)
                    FOR UPDATE SKIP LOCKED
                ), closed AS (
                UPDATE workflow_run r
                SET status = CASE WHEN cancel_requested THEN 'CANCELLED' ELSE 'FAILED' END,
                    error = CASE WHEN cancel_requested THEN NULL
                                 ELSE 'Workers crashed repeatedly without saving a step' END,
                    updated_at = now()
                FROM picked WHERE r.id = picked.id
                RETURNING r.id, r.status
                )
                INSERT INTO outbox_event (run_id, type)
                SELECT id, CASE status WHEN 'CANCELLED' THEN 'RunCancelled' ELSE 'RunFailed' END FROM closed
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
                WITH released AS (
                UPDATE workflow_run
                SET status = CASE WHEN cancel_requested THEN 'CANCELLED' ELSE 'READY' END,
                    ready_at = now(), updated_at = now()
                WHERE id = :id AND lease_token = :token AND status = 'RUNNING'
                RETURNING id, status
                )
                INSERT INTO outbox_event (run_id, type)
                SELECT id, 'RunCancelled' FROM released WHERE status = 'CANCELLED'
                """)
                .param("id", runId)
                .param("token", leaseToken)
                .update();
    }

    List<SavedStep> savedSteps(UUID runId) {
        return jdbc.sql("SELECT * FROM workflow_step WHERE run_id = :id ORDER BY position")
                .param("id", runId)
                .query((row, n) -> new SavedStep(
                        row.getInt("position"),
                        row.getString("name"),
                        row.getString("status").equals("COMPLETED"),
                        row.getInt("attempts"),
                        row.getString("result") == null ? null : json.readTree(row.getString("result"))))
                .list();
    }

    void saveStep(Run run, SavedStep step) {
        String status = whileOwned(run, () -> {
            // False when the first commit worked but its reply was lost, and this is the second try.
            if (writeStep(run, step.position(), step.name(), "COMPLETED", step.attempts(), step.result().toString(), null)) {
                addEvent(run.id(), "StepCompleted", step.name(), step.attempts());
            }
            String newStatus = jdbc.sql("""
                    UPDATE workflow_run
                    SET recovery_count = 0, updated_at = now(),
                        status = CASE WHEN cancel_requested THEN 'CANCELLED' ELSE status END
                    WHERE id = :id RETURNING status
                    """)
                    .param("id", run.id())
                    .query(String.class)
                    .single();
            if (newStatus.equals("CANCELLED")) {
                addEvent(run.id(), "RunCancelled", null, null);
            }
            return newStatus;
        });
        if (status.equals("CANCELLED")) {
            throw new StopRun("Cancelled");
        }
    }

    void saveFailedAttempt(Run run, int position, String name, int attempt, Throwable e, Duration retryDelay) {
        boolean retry = retryDelay != null;
        whileOwned(run, () -> {
            writeStep(run, position, name, retry ? "RETRYING" : "FAILED", attempt, null, describe(e));
            if (retry) {
                addEvent(run.id(), "StepRetryScheduled", name, attempt);
            }
            return retry
                    ? moveTo(run, "READY", retryDelay, null, null)
                    : moveTo(run, "FAILED", Duration.ZERO, null, "Step '" + name + "' failed: " + describe(e));
        });
    }

    void sleep(Run run, int position, String name, Duration duration) {
        whileOwned(run, () -> {
            writeStep(run, position, name, "WAITING", 0, null, null);
            addEvent(run.id(), "RunWaiting", name, null);
            return moveTo(run, "READY", duration, null, null);
        });
    }

    void waitForApproval(Run run, int position, String name) {
        whileOwned(run, () -> {
            writeStep(run, position, name, "WAITING", 0, null, null);
            addEvent(run.id(), "RunWaiting", name, null);
            return moveTo(run, "WAITING", Duration.ZERO, null, null);
        });
    }

    void complete(Run run, JsonNode output) {
        whileOwned(run, () -> moveTo(run, "COMPLETED", Duration.ZERO, output.toString(), null));
    }

    void fail(Run run, Throwable e) {
        whileOwned(run, () -> moveTo(run, "FAILED", Duration.ZERO, null, describe(e)));
    }

    public boolean cancel(UUID runId) {
        return jdbc.sql("""
                WITH cancelled AS (
                UPDATE workflow_run
                SET cancel_requested = true, updated_at = now(),
                    status = CASE WHEN status = 'RUNNING' THEN status ELSE 'CANCELLED' END
                WHERE id = :id AND status IN ('READY', 'RUNNING', 'WAITING')
                RETURNING id, status
                ), event AS (
                    INSERT INTO outbox_event (run_id, type)
                    SELECT id, 'RunCancelled' FROM cancelled WHERE status = 'CANCELLED'
                )
                SELECT count(*) FROM cancelled
                """)
                .param("id", runId)
                .query(Integer.class)
                .single() == 1;
    }

    public boolean retry(UUID runId) {
        return Boolean.TRUE.equals(transaction.execute(status -> {
            boolean wasFailed = jdbc.sql("""
                    UPDATE workflow_run
                    SET status = 'READY', ready_at = now(), error = NULL, recovery_count = 0, updated_at = now()
                    WHERE id = :id AND status = 'FAILED'
                    """)
                    .param("id", runId)
                    .update() == 1;
            jdbc.sql("""
                    UPDATE workflow_step SET status = 'RETRYING', attempts = 0
                    WHERE run_id = :id AND status = 'FAILED'
                    """)
                    .param("id", runId)
                    .update();
            if (wasFailed) {
                addEvent(runId, "RunRetried", null, null);
            }
            return wasFailed;
        }));
    }

    public boolean decide(UUID runId, String step, Decision decision) {
        return Boolean.TRUE.equals(transaction.execute(status -> {
            boolean waiting = jdbc.sql("""
                    UPDATE workflow_run r SET status = 'READY', ready_at = now(), updated_at = now()
                    WHERE id = :id AND status = 'WAITING' AND EXISTS (
                        SELECT 1 FROM workflow_step
                        WHERE run_id = r.id AND name = :step AND status = 'WAITING')
                    """)
                    .param("id", runId)
                    .param("step", step)
                    .update() == 1;
            if (waiting) {
                jdbc.sql("""
                        UPDATE workflow_step
                        SET status = 'COMPLETED', attempts = 1, result = :decision::json, completed_at = now()
                        WHERE run_id = :id AND name = :step
                        """)
                        .param("decision", json.writeValueAsString(decision))
                        .param("id", runId)
                        .param("step", step)
                        .update();
                addEvent(runId, "StepCompleted", step, 1);
            }
            return waiting;
        }));
    }

    public int deleteFinishedBefore(Duration age, int limit) {
        return jdbc.sql("""
                WITH old AS MATERIALIZED (
                    SELECT id FROM workflow_run
                    WHERE status IN ('COMPLETED', 'FAILED', 'CANCELLED')
                      AND updated_at < now() - :age * interval '1 millisecond'
                    LIMIT :limit FOR UPDATE SKIP LOCKED
                )
                DELETE FROM workflow_run WHERE id IN (SELECT id FROM old)
                """)
                .param("limit", limit)
                .param("age", age.toMillis())
                .update();
    }

    private boolean writeStep(Run run, int position, String name, String status, int attempts, String result,
            String error) {
        return jdbc.sql("""
                INSERT INTO workflow_step (run_id, position, name, status, attempts, result, error, completed_at)
                VALUES (:run, :position, :name, :status, :attempts, :result::json, :error,
                        CASE WHEN :status = 'COMPLETED' THEN now() END)
                ON CONFLICT (run_id, position) DO UPDATE
                SET status = excluded.status, attempts = excluded.attempts, result = excluded.result,
                    error = excluded.error, completed_at = excluded.completed_at
                WHERE workflow_step.status <> 'COMPLETED'
                """)
                .param("run", run.id())
                .param("position", position)
                .param("name", name)
                .param("status", status)
                .param("attempts", attempts)
                .param("result", result)
                .param("error", error)
                .update() == 1;
    }

    private void addEvent(UUID runId, String type, String step, Integer attempt) {
        jdbc.sql("INSERT INTO outbox_event (run_id, type, step, attempt) VALUES (:run, :type, :step, :attempt)")
                .param("run", runId)
                .param("type", type)
                .param("step", step)
                .param("attempt", attempt)
                .update();
    }

    private String moveTo(Run run, String status, Duration delay, String output, String error) {
        String newStatus = jdbc.sql("""
                UPDATE workflow_run
                SET status = CASE WHEN cancel_requested THEN 'CANCELLED' ELSE :status END,
                    ready_at = now() + :delay * interval '1 millisecond',
                    output = :output::jsonb, error = :error, updated_at = now()
                WHERE id = :id RETURNING status
                """)
                .param("status", status)
                .param("delay", delay.toMillis())
                .param("output", output)
                .param("error", error)
                .param("id", run.id())
                .query(String.class)
                .single();
        switch (newStatus) {
            case "COMPLETED" -> addEvent(run.id(), "RunCompleted", null, null);
            case "FAILED" -> addEvent(run.id(), "RunFailed", null, null);
            case "CANCELLED" -> addEvent(run.id(), "RunCancelled", null, null);
            default -> { }
        }
        return newStatus;
    }

    private String describe(Throwable e) {
        String text = e.toString().replace("\0", "");
        return text.substring(0, Math.min(text.length(), MAX_ERROR_LENGTH));
    }

    // The row lock and token check must share the transaction with the change. Checked separately,
    // another worker could take the run over between the check and the write.
    private <T> T whileOwned(Run run, Supplier<T> change) {
        long deadline = System.nanoTime() + DATABASE_RETRY.toNanos();
        while (true) {
            try {
                return transaction.execute(status -> {
                    lockIfOwned(run);
                    return change.get();
                });
            } catch (DataAccessException | TransactionException e) {
                if (e instanceof DataAccessException failure && !mayWorkLater(failure)) {
                    throw new EngineFailure("Could not save the run: " + e.getClass().getSimpleName());
                }
                if (System.nanoTime() > deadline) {
                    throw new StopRun("Database is unavailable");
                }
                LockSupport.parkNanos(Duration.ofMillis(500).toNanos());
            }
        }
    }

    private static boolean mayWorkLater(DataAccessException e) {
        return e instanceof TransientDataAccessException || e instanceof DataAccessResourceFailureException
                || e.getRootCause() instanceof SQLException sql && FROZEN_TOO_LONG.equals(sql.getSQLState());
    }

    // The idle limit ends the transaction of a worker that freezes here. Otherwise it would keep the row lock,
    // and no other worker could take the run over.
    private void lockIfOwned(Run run) {
        jdbc.sql("""
                SELECT set_config('idle_in_transaction_session_timeout', :freeze, true) FROM workflow_run
                WHERE id = :id AND lease_token = :token AND status = 'RUNNING'
                FOR UPDATE
                """)
                .param("id", run.id())
                .param("token", run.leaseToken())
                .param("freeze", String.valueOf(MAX_FREEZE.toMillis()))
                .query(String.class)
                .optional()
                .orElseThrow(() -> {
                    metrics.rejectedWrite();
                    return new StopRun("Another worker owns the run");
                });
    }

    private Run toRun(ResultSet row) throws SQLException {
        return new Run(
                row.getObject("id", UUID.class),
                row.getString("workflow_name"),
                row.getInt("workflow_version"),
                json.readTree(row.getString("input")),
                row.getLong("lease_token"),
                row.getString("trace_parent"));
    }
}
