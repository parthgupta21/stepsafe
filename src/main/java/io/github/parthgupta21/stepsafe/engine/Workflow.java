package io.github.parthgupta21.stepsafe.engine;

public interface Workflow<I, O> {

    String name();

    default int version() {
        return 1;
    }

    Class<I> inputType();

    O run(WorkflowContext ctx, I input);
}
