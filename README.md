# StepSafe

A Java engine for long jobs. It saves the result of every step, so a job that crashes continues from the last saved step instead of starting again.

## Status

Phase 3: many workers share the runs, take over from dead workers, retry failed steps, and can wait for days. Kafka events and monitoring come next.

## How a crash is handled

1. A worker claims a run and owns it for 30 seconds. It renews this lease every 10 seconds.
2. If the worker dies, the lease ends and another worker claims the run.
3. The new worker runs the workflow code from the top. Saved steps return their stored result and do not run again.
4. Each claim raises the run's token. PostgreSQL rejects a save that carries an old token, so a worker that wakes up late cannot overwrite the new owner.

## Writing a workflow

```java
public String run(WorkflowContext ctx, Input input) {
    String links = ctx.step("search", String.class, key -> search(input.topic()));
    String report = ctx.step("summarize", String.class, key -> summarize(links));

    Decision decision = ctx.waitForApproval("manager-ok");
    if (!decision.approved()) {
        return "Rejected: " + decision.comment();
    }
    return ctx.step("email", String.class, key -> send(input.email(), report, key));
}
```

- Put every outside call, random value and clock read inside a step.
- Give each step in a run its own name.
- Pass `key` to any service that changes something. It stays the same when the step is retried.
- Raise `version()` when you change the order of steps, and keep the old version until its runs finish.

A failed step is tried 5 times by default, with growing delays. Throw `NonRetryableException` when trying again cannot help. `ctx.sleep` and `ctx.waitForApproval` do not hold a thread.

## API

Every call needs an `X-API-Key` header.

| Call | Purpose |
|---|---|
| `POST /v1/workflows/{name}/runs` | Start a run. Needs an `Idempotency-Key` header |
| `GET /v1/runs/{id}` | Show a run and its steps |
| `GET /v1/runs?status=&cursor=` | List runs, newest first, 50 per page |
| `POST /v1/runs/{id}/approvals/{step}` | Approve or reject |
| `POST /v1/runs/{id}/cancel` | Stop at the next step |
| `POST /v1/runs/{id}/retry` | Continue a failed run |

## Run it

You need Java 21, Maven and Docker.

```
docker run -d --name stepsafe-db -p 5432:5432 -e POSTGRES_USER=stepsafe -e POSTGRES_PASSWORD=stepsafe -e POSTGRES_DB=stepsafe postgres:16
STEPSAFE_API_KEY=local-development-key-0123456789abc mvn spring-boot:run
```

```
curl -X POST localhost:8080/v1/workflows/research-report/runs -H "Content-Type: application/json" -H "X-API-Key: local-development-key-0123456789abc" -H "Idempotency-Key: first" -d "{\"topic\": \"electric buses\", \"email\": \"reader@example.com\"}"
curl -H "X-API-Key: local-development-key-0123456789abc" localhost:8080/v1/runs/RUN_ID
```

## Test it

`mvn test` starts its own PostgreSQL in Docker.

## Known limits

A step runs again if the program dies after the step's work but before its result is saved. Each step gets an idempotency key, so the called service can ignore the repeat.

A step result can be up to 256 KB. Finished runs are deleted after 7 days.

Leases use the database clock. If that clock jumps, a run can be picked up early or late. The token still protects the saved data.
