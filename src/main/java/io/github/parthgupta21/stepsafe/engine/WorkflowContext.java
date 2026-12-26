package io.github.parthgupta21.stepsafe.engine;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

public class WorkflowContext {

    private static final int MAX_RESULT_BYTES = 256 * 1024;
    private static final ExecutorService STEP_THREADS = Executors.newVirtualThreadPerTaskExecutor();

    private final Run run;
    private final List<SavedStep> savedSteps;
    private final RunRepository runs;
    private final JsonMapper json;
    private final EngineMetrics metrics;
    private final RunTracing tracing;
    private final Set<String> namesUsed = new HashSet<>();
    private int position = -1;

    WorkflowContext(Run run, RunRepository runs, JsonMapper json, EngineMetrics metrics, RunTracing tracing) {
        this.run = run;
        this.savedSteps = runs.savedSteps(run.id());
        this.runs = runs;
        this.json = json;
        this.metrics = metrics;
        this.tracing = tracing;
    }

    public <T> T step(String name, Class<T> resultType, StepWork<T> work) {
        return step(name, resultType, StepOptions.DEFAULT, work);
    }

    public <T> T step(String name, Class<T> resultType, StepOptions options, StepWork<T> work) {
        SavedStep saved = nextStep(name);
        if (saved != null && saved.completed()) {
            return json.treeToValue(saved.result(), resultType);
        }
        int attempt = saved == null ? 1 : saved.attempts() + 1;
        long started = System.nanoTime();
        T result;
        JsonNode resultJson;
        try {
            result = runWithTimeout(name, attempt, options.timeout(), work);
            resultJson = json.valueToTree(result);
            requireAllowedSize(resultJson);
        } catch (Exception e) {
            boolean retry = attempt < options.maxAttempts() && !(e instanceof NonRetryableException);
            runs.saveFailedAttempt(run, position, name, attempt, e, retry ? options.delayAfter(attempt) : null);
            metrics.step(retry ? "retry" : "failed", Duration.ofNanos(System.nanoTime() - started));
            throw new StopRun(retry ? "Step will be retried" : "Step failed");
        }
        runs.saveStep(run, new SavedStep(position, name, true, attempt, resultJson));
        metrics.step("completed", Duration.ofNanos(System.nanoTime() - started));
        return result;
    }

    public void sleep(String name, Duration duration) {
        SavedStep saved = nextStep(name);
        if (saved == null) {
            runs.sleep(run, position, name, duration);
            throw new StopRun("Sleeping");
        }
        if (!saved.completed()) {
            runs.saveStep(run, new SavedStep(position, name, true, 1, json.nullNode()));
        }
    }

    public Decision waitForApproval(String name) {
        SavedStep saved = nextStep(name);
        if (saved == null) {
            runs.waitForApproval(run, position, name);
            throw new StopRun("Waiting for approval");
        }
        return json.treeToValue(saved.result(), Decision.class);
    }

    void requireAllSavedStepsUsed() {
        if (position + 1 < savedSteps.size()) {
            requireSameName(savedSteps.get(position + 1), "end of workflow");
        }
    }

    private SavedStep nextStep(String name) {
        if (!namesUsed.add(name)) {
            throw new IllegalArgumentException("Step name used twice in one run: " + name);
        }
        position++;
        if (position >= savedSteps.size()) {
            return null;
        }
        SavedStep saved = savedSteps.get(position);
        requireSameName(saved, name);
        return saved;
    }

    private void requireSameName(SavedStep saved, String name) {
        if (!saved.name().equals(name)) {
            throw new NonDeterministicWorkflowException(saved.position(), saved.name(), name);
        }
    }

    private <T> T runWithTimeout(String name, int attempt, Duration timeout, StepWork<T> work) throws Exception {
        String idempotencyKey = run.id() + ":" + name;
        Future<T> result = STEP_THREADS.submit(tracing.insideStep(name, attempt, () -> work.run(idempotencyKey)));
        try {
            return result.get(timeout.toMillis(), TimeUnit.MILLISECONDS);
        } catch (TimeoutException e) {
            result.cancel(true);
            throw new TimeoutException("Step took longer than " + timeout);
        } catch (ExecutionException e) {
            if (e.getCause() instanceof Exception cause) {
                throw cause;
            }
            throw (Error) e.getCause();
        }
    }

    private void requireAllowedSize(JsonNode result) {
        if (result.toString().getBytes(StandardCharsets.UTF_8).length > MAX_RESULT_BYTES) {
            throw new NonRetryableException("Step result is larger than 256 KB. Save the data elsewhere and return a link");
        }
    }
}
