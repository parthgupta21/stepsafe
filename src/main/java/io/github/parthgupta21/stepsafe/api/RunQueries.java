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

    Existing byIdempotencyKey(String workflow, String key, JsonNode input) {
        return jdbc.sql("""
                SELECT id AS run_id, status, input = :input::jsonb AS same_input
                FROM workflow_run WHERE workflow_name = :name AND idempotency_key = :key
                """)
                .param("input", input.toString())
                .param("name", workflow)
                .param("key", key)
                .query(Existing.class)
                .single();
    }

    Optional<RunView> byId(UUID id) {
        List<RunView.StepView> steps = jdbc.sql("""
                SELECT position, name, completed_at FROM workflow_step WHERE run_id = :id ORDER BY position
                """)
                .param("id", id)
                .query((row, n) -> new RunView.StepView(row.getInt("position"), row.getString("name"),
                        row.getTimestamp("completed_at").toInstant()))
                .list();
        return jdbc.sql("SELECT * FROM workflow_run WHERE id = :id")
                .param("id", id)
                .query((row, n) -> new RunView(id, row.getString("workflow_name"), row.getInt("workflow_version"),
                        row.getString("status"), parse(row.getString("input")), parse(row.getString("output")),
                        row.getString("error"), row.getTimestamp("created_at").toInstant(), steps))
                .optional();
    }

    private JsonNode parse(String value) {
        return value == null ? null : json.readTree(value);
    }
}
