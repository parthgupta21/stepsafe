package io.github.parthgupta21.stepsafe.engine;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

@Repository
public class RunRepository {

    private final JdbcClient jdbc;
    private final JsonMapper json;

    RunRepository(JdbcClient jdbc, JsonMapper json) {
        this.jdbc = jdbc;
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

    public int makeInterruptedRunsReady() {
        return jdbc.sql("UPDATE workflow_run SET status = 'READY' WHERE status = 'RUNNING'").update();
    }

    public Optional<Run> claim(WorkflowRegistry registry) {
        return jdbc.sql("""
                UPDATE workflow_run SET status = 'RUNNING', updated_at = now()
                WHERE id = (SELECT id FROM workflow_run
                            WHERE status = 'READY' AND ready_at <= now()
                              AND (workflow_name, workflow_version) IN (:registered)
                            ORDER BY ready_at LIMIT 1)
                RETURNING *
                """)
                .param("registered", registry.namesAndVersions())
                .query(this::toRun)
                .optional();
    }

    List<SavedStep> savedSteps(UUID runId) {
        return jdbc.sql("SELECT * FROM workflow_step WHERE run_id = :id ORDER BY position")
                .param("id", runId)
                .query((row, n) -> new SavedStep(
                        row.getInt("position"), row.getString("name"), json.readTree(row.getString("result"))))
                .list();
    }

    void saveStep(Run run, SavedStep step) {
        jdbc.sql("""
                INSERT INTO workflow_step (run_id, position, name, result)
                VALUES (:run, :position, :name, :result::jsonb)
                """)
                .param("run", run.id())
                .param("position", step.position())
                .param("name", step.name())
                .param("result", step.result().toString())
                .update();
    }

    void complete(Run run, JsonNode output) {
        finish(run, "COMPLETED", output.toString(), null);
    }

    void fail(Run run, Exception e) {
        finish(run, "FAILED", null, e.toString());
    }

    private void finish(Run run, String status, String output, String error) {
        jdbc.sql("""
                UPDATE workflow_run
                SET status = :status, output = :output::jsonb, error = :error, updated_at = now()
                WHERE id = :id
                """)
                .param("status", status)
                .param("output", output)
                .param("error", error)
                .param("id", run.id())
                .update();
    }

    private Run toRun(ResultSet row, int n) throws SQLException {
        return new Run(
                row.getObject("id", UUID.class),
                row.getString("workflow_name"),
                row.getInt("workflow_version"),
                json.readTree(row.getString("input")));
    }
}
