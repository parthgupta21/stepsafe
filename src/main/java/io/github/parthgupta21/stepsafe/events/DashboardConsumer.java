package io.github.parthgupta21.stepsafe.events;

import java.sql.Timestamp;
import org.springframework.context.annotation.Profile;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import tools.jackson.databind.json.JsonMapper;

@Component
@Profile("dashboard")
class DashboardConsumer {

    private final JdbcClient jdbc;
    private final JsonMapper json;

    DashboardConsumer(JdbcClient jdbc, JsonMapper json) {
        this.jdbc = jdbc;
        this.json = json;
    }

    @KafkaListener(topics = RunEvent.TOPIC)
    void receive(String message) {
        RunEvent event = json.readValue(message, RunEvent.class);
        jdbc.sql("""
                INSERT INTO dashboard_event (event_id, run_id, type, step, occurred_at)
                VALUES (:event, :run, :type, :step, :occurredAt)
                ON CONFLICT (event_id) DO NOTHING
                """)
                .param("event", event.eventId())
                .param("run", event.runId())
                .param("type", event.type())
                .param("step", event.step())
                .param("occurredAt", Timestamp.from(event.occurredAt()))
                .update();
    }
}
