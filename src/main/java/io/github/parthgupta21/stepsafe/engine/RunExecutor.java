package io.github.parthgupta21.stepsafe.engine;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

@Component
public class RunExecutor {

    private static final Logger log = LoggerFactory.getLogger(RunExecutor.class);

    private final WorkflowRegistry registry;
    private final RunRepository runs;
    private final JsonMapper json;
    private final EngineMetrics metrics;
    private final RunTracing tracing;

    RunExecutor(WorkflowRegistry registry, RunRepository runs, JsonMapper json, EngineMetrics metrics,
            RunTracing tracing) {
        this.registry = registry;
        this.runs = runs;
        this.json = json;
        this.metrics = metrics;
        this.tracing = tracing;
    }

    public void execute(Run run) {
        tracing.insideRun(run, () -> execute(run, registry.get(run.workflowName(), run.workflowVersion())));
    }

    private void fail(Run run, Throwable e) {
        try {
            runs.fail(run, e);
            log.warn("Run {} failed: {}", run.id(), e.getClass().getSimpleName());
        } catch (StopRun stop) {
            log.info("Stopped working on run {}: {}", run.id(), stop.getMessage());
        }
    }

    private <I> void execute(Run run, Workflow<I, ?> workflow) {
        WorkflowContext ctx = new WorkflowContext(run, runs, json, metrics, tracing);
        try {
            Object output = workflow.run(ctx, json.treeToValue(run.input(), workflow.inputType()));
            ctx.requireAllSavedStepsUsed();
            JsonNode outputJson = json.valueToTree(output);
            StorableJson.check("Workflow output", outputJson);
            runs.complete(run, outputJson);
            log.info("Run {} completed", run.id());
        } catch (StopRun stop) {
            log.info("Stopped working on run {}: {}", run.id(), stop.getMessage());
        } catch (Exception | EngineFailure e) {
            fail(run, e);
        }
    }
}
