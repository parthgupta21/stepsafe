package io.github.parthgupta21.stepsafe.engine;

import java.util.HashSet;
import java.util.List;
import java.util.Set;
import tools.jackson.databind.json.JsonMapper;

public class WorkflowContext {

    private final Run run;
    private final List<SavedStep> savedSteps;
    private final RunRepository runs;
    private final JsonMapper json;
    private final Set<String> namesUsed = new HashSet<>();
    private int position;

    WorkflowContext(Run run, RunRepository runs, JsonMapper json) {
        this.run = run;
        this.savedSteps = runs.savedSteps(run.id());
        this.runs = runs;
        this.json = json;
    }

    public <T> T step(String name, Class<T> resultType, StepWork<T> work) {
        if (!namesUsed.add(name)) {
            throw new IllegalArgumentException("Step name used twice in one run: " + name);
        }
        int current = position++;
        if (current < savedSteps.size()) {
            SavedStep saved = savedSteps.get(current);
            requireSameName(saved, name);
            return json.treeToValue(saved.result(), resultType);
        }
        T result;
        try {
            result = work.run(run.id() + ":" + name);
        } catch (Exception e) {
            throw new StepFailedException(name, e);
        }
        runs.saveStep(run, new SavedStep(current, name, json.valueToTree(result)));
        return result;
    }

    void requireAllSavedStepsUsed() {
        if (position < savedSteps.size()) {
            requireSameName(savedSteps.get(position), "end of workflow");
        }
    }

    private void requireSameName(SavedStep saved, String name) {
        if (!saved.name().equals(name)) {
            throw new NonDeterministicWorkflowException(saved.position(), saved.name(), name);
        }
    }
}
