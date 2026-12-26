package io.github.parthgupta21.stepsafe.events;

import java.sql.Timestamp;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Profile;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.listener.BatchListenerFailedException;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionOperations;
import tools.jackson.databind.json.JsonMapper;

@Component
@Profile("dashboard")
class DashboardConsumer {

    private static final int CLEANUP_BATCH = 5000;
    private static final String INSERT = """
            INSERT INTO dashboard_event (event_id, run_id, type, step, occurred_at) VALUES (?, ?, ?, ?, ?)
            ON CONFLICT (event_id) DO NOTHING
            """;

    private final JdbcTemplate jdbc;
    private final TransactionOperations transaction;
    private final JsonMapper json;
    private final Duration retention;

    DashboardConsumer(JdbcTemplate jdbc, TransactionOperations transaction, JsonMapper json,
            @Value("${stepsafe.worker.retention:7d}") Duration retention) {
        this.jdbc = jdbc;
        this.transaction = transaction;
        this.json = json;
        this.retention = retention;
    }

    @KafkaListener(topics = RunEvent.TOPIC, batch = "true")
    void receive(List<String> messages) {
        List<Object[]> rows = new ArrayList<>();
        for (String message : messages) {
            try {
                rows.add(toRow(json.readValue(message, RunEvent.class)));
            } catch (RuntimeException unreadable) {
                save(rows);
                throw new BatchListenerFailedException("Unreadable event", unreadable, rows.size());
            }
        }
        save(rows);
    }

    @Scheduled(fixedDelay = 3_600_000)
    void deleteOldEvents() {
        int deleted;
        do {
            deleted = jdbc.update("""
                    DELETE FROM dashboard_event WHERE event_id IN (
                        SELECT event_id FROM dashboard_event
                        WHERE occurred_at < now() - ? * interval '1 millisecond' LIMIT ?)
                    """, retention.toMillis(), CLEANUP_BATCH);
        } while (deleted == CLEANUP_BATCH);
    }

    private void save(List<Object[]> rows) {
        try {
            transaction.executeWithoutResult(status -> jdbc.batchUpdate(INSERT, rows));
        } catch (DataIntegrityViolationException e) {
            saveOneByOne(rows);
        } catch (RuntimeException e) {
            throw new BatchListenerFailedException("Could not save events", e, 0);
        }
    }

    private void saveOneByOne(List<Object[]> rows) {
        for (int i = 0; i < rows.size(); i++) {
            try {
                jdbc.update(INSERT, rows.get(i));
            } catch (RuntimeException e) {
                throw new BatchListenerFailedException("Could not save event", e, i);
            }
        }
    }

    private Object[] toRow(RunEvent event) {
        return new Object[] {event.eventId(), event.runId(), event.type(), event.step(),
                Timestamp.from(event.occurredAt())};
    }
}
