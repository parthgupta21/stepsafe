package io.github.parthgupta21.stepsafe.engine;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;
import tools.jackson.databind.json.JsonMapper;

@Component
public class RunExecutor {

    private static final Logger log = LoggerFactory.getLogger(RunExecutor.class);

    private final WorkflowRegistry registry;
    private final RunRepository runs;
    private final JsonMapper json;

    RunExecutor(WorkflowRegistry registry, RunRepository runs, JsonMapper json) {
        this.registry = registry;
        this.runs = runs;
        this.json = json;
    }

    public void execute(Run run) {
        execute(run, registry.get(run.workflowName(), run.workflowVersion()));
    }

    private <I> void execute(Run run, Workflow<I, ?> workflow) {
        try {
            WorkflowContext ctx = new WorkflowContext(run, runs, json);
            Object output = workflow.run(ctx, json.treeToValue(run.input(), workflow.inputType()));
            ctx.requireAllSavedStepsUsed();
            runs.complete(run, json.valueToTree(output));
            log.info("Run {} completed", run.id());
        } catch (Exception e) {
            runs.fail(run, e);
            log.warn("Run {} failed: {}", run.id(), e.getClass().getSimpleName());
        }
    }
}
