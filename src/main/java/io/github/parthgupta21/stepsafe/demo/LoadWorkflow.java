package io.github.parthgupta21.stepsafe.demo;

import io.github.parthgupta21.stepsafe.engine.Workflow;
import io.github.parthgupta21.stepsafe.engine.WorkflowContext;
import java.time.Duration;
import java.util.concurrent.ThreadLocalRandom;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Component;

@Component
@Profile("demo")
class LoadWorkflow implements Workflow<LoadWorkflow.Input, String> {

    /** With maxStepMillis 0 the steps are empty, which measures the engine alone. */
    record Input(int steps, int maxStepMillis) {

        Input {
            if (steps < 1 || steps > 1000 || maxStepMillis < 0 || maxStepMillis > 60_000) {
                throw new IllegalArgumentException("steps must be 1 to 1000 and maxStepMillis 0 to 60000");
            }
        }
    }

    private final FakeServices services;

    LoadWorkflow(FakeServices services) {
        this.services = services;
    }

    @Override
    public String name() {
        return "load";
    }

    @Override
    public Class<Input> inputType() {
        return Input.class;
    }

    @Override
    public String run(WorkflowContext ctx, Input input) {
        for (int i = 1; i <= input.steps(); i++) {
            ctx.step("step-" + i, String.class, key -> input.maxStepMillis() == 0 ? key : slowCall(key, input));
        }
        return "done";
    }

    private String slowCall(String key, Input input) throws InterruptedException {
        int millis = ThreadLocalRandom.current().nextInt(input.maxStepMillis());
        return services.call(key, Duration.ofMillis(millis), key);
    }
}
