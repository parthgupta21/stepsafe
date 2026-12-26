package io.github.parthgupta21.stepsafe.api;

import io.github.parthgupta21.stepsafe.engine.RunRepository;
import io.github.parthgupta21.stepsafe.engine.Workflow;
import io.github.parthgupta21.stepsafe.engine.WorkflowRegistry;
import java.util.UUID;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.context.annotation.Profile;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

@RestController
@Profile("api")
class RunController {

    private static final int MAX_KEY_LENGTH = 200;

    record StartedRun(UUID runId, String status) {}

    private final WorkflowRegistry registry;
    private final RunRepository runs;
    private final RunQueries queries;
    private final JsonMapper json;

    RunController(WorkflowRegistry registry, RunRepository runs, RunQueries queries, JsonMapper json) {
        this.registry = registry;
        this.runs = runs;
        this.queries = queries;
        this.json = json;
    }

    @PostMapping("/v1/workflows/{name}/runs")
    ResponseEntity<StartedRun> start(@PathVariable String name, @RequestHeader("Idempotency-Key") String key,
            @RequestBody JsonNode input) {
        Workflow<?, ?> workflow = registry.latest(name)
                .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND, "Unknown workflow"));
        if (key.isBlank() || key.length() > MAX_KEY_LENGTH) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Idempotency-Key must have 1 to 200 characters");
        }
        requireValidInput(workflow, input);

        UUID id = UUID.randomUUID();
        if (create(id, workflow, key, input)) {
            return ResponseEntity.status(HttpStatus.CREATED).body(new StartedRun(id, "READY"));
        }
        RunQueries.Existing existing = queries.byIdempotencyKey(name, key, input);
        if (!existing.sameInput()) {
            throw new ResponseStatusException(HttpStatus.CONFLICT, "Idempotency-Key was used with a different input");
        }
        return ResponseEntity.ok(new StartedRun(existing.runId(), existing.status()));
    }

    @GetMapping("/v1/runs/{id}")
    RunView view(@PathVariable UUID id) {
        return queries.byId(id).orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND, "Unknown run"));
    }

    private boolean create(UUID id, Workflow<?, ?> workflow, String key, JsonNode input) {
        try {
            return runs.create(id, workflow, key, input);
        } catch (DataIntegrityViolationException e) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Input has characters that cannot be stored");
        }
    }

    private void requireValidInput(Workflow<?, ?> workflow, JsonNode input) {
        if (input.isNull()) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Input is required");
        }
        try {
            json.treeToValue(input, workflow.inputType());
        } catch (JacksonException e) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Input does not match the workflow");
        }
    }
}
