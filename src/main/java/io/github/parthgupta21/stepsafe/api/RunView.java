package io.github.parthgupta21.stepsafe.api;

import java.time.Instant;
import java.util.List;
import java.util.UUID;
import tools.jackson.databind.JsonNode;

record RunView(UUID runId, String workflow, int version, String status, JsonNode input, JsonNode output,
        String error, Instant createdAt, List<StepView> steps) {

    record StepView(int position, String name, String status, int attempts, String error, Instant completedAt) {}

    RunView withSteps(List<StepView> newSteps) {
        return new RunView(runId, workflow, version, status, input, output, error, createdAt, newSteps);
    }

    record Summary(UUID runId, String workflow, String status, Instant createdAt) {}
}
