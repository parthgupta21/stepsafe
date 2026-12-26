package io.github.parthgupta21.stepsafe.api;

import io.github.parthgupta21.stepsafe.engine.Decision;
import io.github.parthgupta21.stepsafe.engine.NonRetryableException;
import io.github.parthgupta21.stepsafe.engine.RunRepository;
import io.github.parthgupta21.stepsafe.engine.StorableJson;
import io.github.parthgupta21.stepsafe.engine.Workflow;
import io.github.parthgupta21.stepsafe.engine.WorkflowRegistry;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.springframework.context.annotation.Profile;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.http.HttpStatus;
import org.springframework.http.ProblemDetail;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

@RestController
@Profile("api")
class RunController {

    private static final int MAX_KEY_LENGTH = 200;

    private static final int PAGE_SIZE = 50;

    enum Status { READY, RUNNING, WAITING, COMPLETED, FAILED, CANCELLED }

    record StartedRun(UUID runId, String status) {}

    record ApprovalRequest(Boolean approved, String comment) {}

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
        requireStorable("Input", input);
        Optional<RunQueries.Existing> existing = queries.byIdempotencyKey(name, key, input);
        if (existing.isPresent()) {
            return sameRun(existing.get());
        }
        requireValidInput(workflow, input);

        UUID id = UUID.randomUUID();
        if (runs.create(id, workflow, key, input)) {
            return ResponseEntity.status(HttpStatus.CREATED).body(new StartedRun(id, "READY"));
        }
        return sameRun(queries.byIdempotencyKey(name, key, input).orElseThrow());
    }

    private ResponseEntity<StartedRun> sameRun(RunQueries.Existing existing) {
        if (!existing.sameInput()) {
            throw new ResponseStatusException(HttpStatus.CONFLICT, "Idempotency-Key was used with a different input");
        }
        return ResponseEntity.ok(new StartedRun(existing.runId(), existing.status()));
    }

    @GetMapping("/v1/runs/{id}")
    RunView view(@PathVariable UUID id) {
        return queries.byId(id).orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND, "Unknown run"));
    }

    @GetMapping("/v1/runs")
    List<RunView.Summary> list(@RequestParam(required = false) Status status,
            @RequestParam(required = false) UUID cursor) {
        if (cursor != null && queries.byId(cursor).isEmpty()) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Unknown cursor");
        }
        return queries.newest(status == null ? null : status.name(), cursor, PAGE_SIZE);
    }

    @PostMapping("/v1/runs/{id}/cancel")
    @ResponseStatus(HttpStatus.ACCEPTED)
    void cancel(@PathVariable UUID id) {
        view(id);
        requireAccepted(runs.cancel(id), "The run has already finished");
    }

    @PostMapping("/v1/runs/{id}/retry")
    @ResponseStatus(HttpStatus.ACCEPTED)
    void retry(@PathVariable UUID id) {
        view(id);
        requireAccepted(runs.retry(id), "Only a failed run can be retried");
    }

    @PostMapping("/v1/runs/{id}/approvals/{step}")
    void decide(@PathVariable UUID id, @PathVariable String step, @RequestBody ApprovalRequest request) {
        if (request.approved() == null) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "'approved' must be true or false");
        }
        Decision decision = new Decision(request.approved(), request.comment());
        requireStorable("Decision", json.valueToTree(decision));
        view(id);
        requireAccepted(runs.decide(id, step, decision),
                "The run is not waiting for this approval");
    }

    private void requireAccepted(boolean accepted, String reason) {
        if (!accepted) {
            throw new ResponseStatusException(HttpStatus.CONFLICT, reason);
        }
    }

    @ExceptionHandler
    ProblemDetail valueThatPostgresCannotStore(DataIntegrityViolationException e) {
        return ProblemDetail.forStatusAndDetail(HttpStatus.BAD_REQUEST, "The request has a value that cannot be stored");
    }

    private void requireStorable(String what, JsonNode value) {
        try {
            StorableJson.check(what, value);
        } catch (NonRetryableException e) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, e.getMessage());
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
