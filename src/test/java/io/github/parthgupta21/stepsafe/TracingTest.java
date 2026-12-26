package io.github.parthgupta21.stepsafe;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.sdk.testing.exporter.InMemorySpanExporter;
import io.opentelemetry.sdk.trace.data.SpanData;
import java.time.Duration;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.micrometer.tracing.test.autoconfigure.AutoConfigureTracing;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;

@AutoConfigureTracing
@Import(TracingTest.Spans.class)
class TracingTest extends IntegrationTest {

    @TestConfiguration
    static class Spans {

        @Bean
        InMemorySpanExporter spanExporter() {
            return InMemorySpanExporter.create();
        }
    }

    @Autowired InMemorySpanExporter spans;

    @Test
    void oneTraceCoversBothOwnersOfARecoveredRun() throws Exception {
        TestWorkflows.crash = true;
        UUID run = startRun("twenty-steps", "\"x\"");
        await().dontCatchUncaughtExceptions().until(() -> jdbc.sql(
                "SELECT count(*) FROM workflow_step WHERE run_id = ?").param(run).query(Integer.class).single() == 10);
        TestWorkflows.crash = false;
        awaitStatus(run, "COMPLETED");

        await().atMost(Duration.ofSeconds(15)).until(() -> runSpans(run).size() == 2);
        assertThat(runSpans(run)).extracting(SpanData::getTraceId).containsOnly(runSpans(run).getFirst().getTraceId());
        assertThat(runSpans(run)).extracting(s -> s.getAttributes().get(AttributeKey.stringKey("lease.token")))
                .containsExactlyInAnyOrder("1", "2");
        assertThat(spans.getFinishedSpanItems().stream()
                .filter(s -> s.getTraceId().equals(runSpans(run).getFirst().getTraceId()))
                .filter(s -> s.getName().startsWith("step "))).hasSize(20);
    }

    private List<SpanData> runSpans(UUID run) {
        return spans.getFinishedSpanItems().stream()
                .filter(s -> run.toString().equals(s.getAttributes().get(AttributeKey.stringKey("run.id")))).toList();
    }
}
