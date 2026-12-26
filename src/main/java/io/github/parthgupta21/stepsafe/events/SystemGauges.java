package io.github.parthgupta21.stepsafe.events;

import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.MultiGauge;
import io.micrometer.core.instrument.Tags;
import java.util.List;
import org.springframework.context.annotation.Profile;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

@Component
@Profile("publisher")
class SystemGauges {

    record StatusCount(String status, long runs) {}

    record Ages(double oldestReady, double oldestUnsent, long unsent) {}

    private final JdbcClient jdbc;
    private final MultiGauge runs;
    private volatile Ages ages = new Ages(0, 0, 0);

    SystemGauges(JdbcClient jdbc, MeterRegistry registry) {
        this.jdbc = jdbc;
        this.runs = MultiGauge.builder("stepsafe.runs").register(registry);
        registry.gauge("stepsafe.ready.oldest.seconds", this, g -> g.ages.oldestReady());
        registry.gauge("stepsafe.outbox.oldest.seconds", this, g -> g.ages.oldestUnsent());
        registry.gauge("stepsafe.outbox.unsent", this, g -> g.ages.unsent());
    }

    @Scheduled(fixedDelay = 10_000)
    void refresh() {
        List<StatusCount> counts = jdbc.sql("SELECT status, count(*) AS runs FROM workflow_run GROUP BY status")
                .query(StatusCount.class).list();
        runs.register(counts.stream()
                .map(c -> MultiGauge.Row.of(Tags.of("status", c.status()), c.runs())).toList(), true);
        ages = jdbc.sql("""
                SELECT (SELECT coalesce(extract(epoch FROM now() - min(ready_at)), 0) FROM workflow_run
                        WHERE status = 'READY' AND ready_at <= now()) AS oldest_ready,
                       coalesce(extract(epoch FROM now() - min(occurred_at)), 0) AS oldest_unsent,
                       count(*) AS unsent
                FROM outbox_event WHERE published_at IS NULL
                """).query(Ages.class).single();
    }
}
