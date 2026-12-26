package io.github.parthgupta21.stepsafe.api;

import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

@Repository
class RunQueries {

    record Existing(UUID runId, String status, boolean sameInput) {}

    private final JdbcClient jdbc;
    private final JsonMapper json;

    RunQueries(JdbcClient jdbc, JsonMapper json) {
        this.jdbc = jdbc;
        this.json = json;
    }

    Optional<Existing> byIdempotencyKey(String workflow, String key, JsonNode input) {
        return jdbc.sql("""
                SELECT id AS run_id, status, input = :input::jsonb AS same_input
                FROM workflow_run WHERE workflow_name = :name AND idempotency_key = :key
                """)
                .param("input", input.toString())
                .param("name", workflow)
                .param("key", key)
                .query(Existing.class)
                .optional();
    }

    Optional<RunView> byId(UUID id) {
        return jdbc.sql("SELECT * FROM workflow_run WHERE id = :id")
                .param("id", id)
                .query((row, n) -> new RunView(id, row.getString("workflow_name"), row.getInt("workflow_version"),
                        row.getString("status"), parse(row.getString("input")), parse(row.getString("output")),
                        row.getString("error"), row.getTimestamp("created_at").toInstant(), List.of()))
                .optional()
                .map(run -> run.withSteps(steps(id)));
    }

    // Read after the run, so a run shown as COMPLETED always has all its steps.
    private List<RunView.StepView> steps(UUID id) {
        return jdbc.sql("""
                SELECT position, name, status, attempts, error, completed_at
                FROM workflow_step WHERE run_id = :id ORDER BY position
                """)
                .param("id", id)
                .query(RunView.StepView.class)
                .list();
    }

    List<RunView.Summary> newest(String status, UUID after, int limit) {
        return jdbc.sql("""
                SELECT id AS run_id, workflow_name AS workflow, status, created_at FROM workflow_run
                WHERE (:status::text IS NULL OR status = :status)
                  AND (:after::uuid IS NULL
                       OR (created_at, id) < (SELECT created_at, id FROM workflow_run WHERE id = :after))
                ORDER BY created_at DESC, id DESC LIMIT :limit
                """)
                .param("status", status)
                .param("after", after)
                .param("limit", limit)
                .query(RunView.Summary.class)
                .list();
    }

    private JsonNode parse(String value) {
        return value == null ? null : json.readTree(value);
    }
}
