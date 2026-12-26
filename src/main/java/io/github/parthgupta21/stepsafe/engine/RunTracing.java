package io.github.parthgupta21.stepsafe.engine;

import io.micrometer.tracing.CurrentTraceContext;
import io.micrometer.tracing.Span;
import io.micrometer.tracing.TraceContext;
import io.micrometer.tracing.Tracer;
import java.util.Map;
import java.util.concurrent.Callable;
import org.slf4j.MDC;
import org.springframework.stereotype.Component;

/** Keeps one trace per run, even when several workers process it on different days. */
@Component
public class RunTracing {

    private final Tracer tracer;
    private final CurrentTraceContext currentTrace;

    RunTracing(Tracer tracer, CurrentTraceContext currentTrace) {
        this.tracer = tracer;
        this.currentTrace = currentTrace;
    }

    public String currentTraceParent() {
        TraceContext context = currentTrace.context();
        if (context == null) {
            return null;
        }
        return "00-" + context.traceId() + "-" + context.spanId() + (Boolean.TRUE.equals(context.sampled()) ? "-01" : "-00");
    }

    void insideRun(Run run, Runnable work) {
        Span span = startRunSpan(run);
        try (Tracer.SpanInScope scope = tracer.withSpan(span);
                MDC.MDCCloseable id = MDC.putCloseable("runId", run.id().toString());
                MDC.MDCCloseable token = MDC.putCloseable("leaseToken", String.valueOf(run.leaseToken()))) {
            work.run();
        } finally {
            span.end();
        }
    }

    <T> Callable<T> insideStep(String name, int attempt, Callable<T> work) {
        Span parent = tracer.currentSpan();
        Map<String, String> logFields = MDC.getCopyOfContextMap();
        return () -> {
            Span span = tracer.nextSpan(parent).name("step " + name).tag("attempt", String.valueOf(attempt)).start();
            if (logFields != null) {
                MDC.setContextMap(logFields);
            }
            try (Tracer.SpanInScope scope = tracer.withSpan(span);
                    MDC.MDCCloseable step = MDC.putCloseable("step", name)) {
                return work.call();
            } catch (Exception e) {
                span.tag("error.type", e.getClass().getSimpleName());
                throw e;
            } finally {
                span.end();
            }
        };
    }

    private Span startRunSpan(Run run) {
        Span.Builder span = tracer.spanBuilder().name("run " + run.workflowName())
                .tag("run.id", run.id().toString())
                .tag("lease.token", String.valueOf(run.leaseToken()));
        if (run.traceParent() != null) {
            String[] parts = run.traceParent().split("-");
            span.setParent(tracer.traceContextBuilder()
                    .traceId(parts[1]).spanId(parts[2]).sampled(parts[3].equals("01")).build());
        }
        return span.start();
    }
}
