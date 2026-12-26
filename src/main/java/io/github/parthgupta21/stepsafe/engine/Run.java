package io.github.parthgupta21.stepsafe.engine;

import java.util.UUID;
import tools.jackson.databind.JsonNode;

public record Run(UUID id, String workflowName, int workflowVersion, JsonNode input, long leaseToken,
        String traceParent) {}
