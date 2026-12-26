package io.github.parthgupta21.stepsafe.demo;

import io.github.parthgupta21.stepsafe.engine.Decision;
import io.github.parthgupta21.stepsafe.engine.Workflow;
import io.github.parthgupta21.stepsafe.engine.WorkflowContext;
import java.time.Duration;
import java.util.Objects;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Component;

@Component
@Profile("demo")
class ResearchReport implements Workflow<ResearchReport.Input, String> {

    record Input(String topic, String email) {

        Input {
            Objects.requireNonNull(topic);
            Objects.requireNonNull(email);
        }
    }

    private final FakeServices services;

    ResearchReport(FakeServices services) {
        this.services = services;
    }

    @Override
    public String name() {
        return "research-report";
    }

    @Override
    public Class<Input> inputType() {
        return Input.class;
    }

    @Override
    public String run(WorkflowContext ctx, Input input) {
        String links = ctx.step("search", String.class, 
                key -> services.call(key, Duration.ofSeconds(1), "10 links about " + input.topic()));
        String report = ctx.step("summarize", String.class, 
                key -> services.call(key, Duration.ofSeconds(5), "Report from " + links));
        Decision decision = ctx.waitForApproval("manager-ok");
        if (!decision.approved()) {
            return "Rejected: " + decision.comment();
        }
        return ctx.step("email", String.class, 
                key -> services.call(key, Duration.ofMillis(200), "Sent '" + report + "' to " + input.email()));
    }
}
