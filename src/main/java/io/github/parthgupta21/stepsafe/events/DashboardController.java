package io.github.parthgupta21.stepsafe.events;

import java.time.Instant;
import java.util.List;
import java.util.UUID;
import org.springframework.context.annotation.Profile;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@Profile("dashboard")
class DashboardController {

    record RunProgress(UUID runId, String lastEvent, String lastStep, int stepsCompleted, int recoveries,
            Instant updatedAt) {}

    private final JdbcClient jdbc;

    DashboardController(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    @GetMapping("/v1/dashboard")
    List<RunProgress> newest() {
        return jdbc.sql("""
                WITH recent AS (
                    SELECT run_id, max(received_id) AS last_id
                    FROM (SELECT run_id, received_id FROM dashboard_event ORDER BY received_id DESC LIMIT 2000) e
                    GROUP BY run_id ORDER BY last_id DESC LIMIT 30
                )
                SELECT r.run_id, last.type AS last_event, last.step AS last_step, last.occurred_at AS updated_at,
                       count(*) FILTER (WHERE e.type = 'StepCompleted') AS steps_completed,
                       count(*) FILTER (WHERE e.type = 'RunRecovered') AS recoveries
                FROM recent r
                JOIN dashboard_event last ON last.run_id = r.run_id AND last.received_id = r.last_id
                JOIN dashboard_event e ON e.run_id = r.run_id
                GROUP BY r.run_id, r.last_id, last.type, last.step, last.occurred_at
                ORDER BY r.last_id DESC
                """).query(RunProgress.class).list();
    }
}
