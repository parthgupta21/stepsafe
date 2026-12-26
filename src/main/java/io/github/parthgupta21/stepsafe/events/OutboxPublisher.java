package io.github.parthgupta21.stepsafe.events;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Profile;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionOperations;
import tools.jackson.databind.json.JsonMapper;

@Component
@Profile("publisher")
class OutboxPublisher {

    private static final Logger log = LoggerFactory.getLogger(OutboxPublisher.class);
    private static final int BATCH_SIZE = 500;
    private static final int CLEANUP_BATCH = 5000;
    private static final long PUBLISHER_LOCK = 7_283_001;

    private final JdbcClient jdbc;
    private final TransactionOperations transaction;
    private final KafkaTemplate<String, String> kafka;
    private final JsonMapper json;
    private final Duration retention;

    OutboxPublisher(JdbcClient jdbc, TransactionOperations transaction, KafkaTemplate<String, String> kafka,
            JsonMapper json, @Value("${stepsafe.worker.retention:7d}") Duration retention) {
        this.jdbc = jdbc;
        this.transaction = transaction;
        this.kafka = kafka;
        this.json = json;
        this.retention = retention;
    }

    @Scheduled(fixedDelay = 200)
    void publish() {
        try {
            while (Boolean.TRUE.equals(transaction.execute(status -> publishBatch()))) {
                log.debug("Published a full batch");
            }
        } catch (RuntimeException e) {
            log.warn("Could not publish events, will try again: {}", e.getClass().getSimpleName());
        }
    }

    @Scheduled(fixedDelay = 3_600_000)
    void deleteOldEvents() {
        int deleted;
        do {
            deleted = jdbc.sql("""
                    DELETE FROM outbox_event WHERE id IN (
                        SELECT id FROM outbox_event
                        WHERE published_at < now() - :age * interval '1 millisecond' LIMIT :limit)
                    """)
                    .param("age", retention.toMillis())
                    .param("limit", CLEANUP_BATCH)
                    .update();
        } while (deleted == CLEANUP_BATCH);
    }

    private boolean publishBatch() {
        boolean onlyPublisher = jdbc.sql("SELECT pg_try_advisory_xact_lock(?)")
                .param(PUBLISHER_LOCK).query(Boolean.class).single();
        if (!onlyPublisher) {
            return false;
        }
        List<Long> ids = jdbc.sql("SELECT id FROM outbox_event WHERE published_at IS NULL ORDER BY id LIMIT ?")
                .param(BATCH_SIZE).query(Long.class).list();
        if (ids.isEmpty()) {
            return false;
        }
        send(jdbc.sql("""
                SELECT event_id, type, 1 AS version, run_id, step, attempt, occurred_at
                FROM outbox_event WHERE id IN (:ids) ORDER BY id
                """).param("ids", ids).query(RunEvent.class).list());
        jdbc.sql("UPDATE outbox_event SET published_at = now() WHERE id IN (:ids)").param("ids", ids).update();
        return ids.size() == BATCH_SIZE;
    }

    // One Kafka transaction per batch. Without it, a failed send followed by a successful one for the same
    // run would show consumers the later event first.
    private void send(List<RunEvent> events) {
        kafka.executeInTransaction(producer -> {
            CompletableFuture<?>[] sends = events.stream()
                    .map(e -> producer.send(RunEvent.TOPIC, e.runId().toString(), json.writeValueAsString(e)))
                    .toArray(CompletableFuture[]::new);
            producer.flush();
            CompletableFuture.allOf(sends).join();
            return null;
        });
    }
}
