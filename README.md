# StepSafe

A Java engine for long jobs. It saves the result of every step, so a job that crashes continues from the last saved step instead of starting again.

## Status

Phase 4: many workers share the runs, take over from dead workers, retry failed steps, and can wait for days. Every change is sent to Kafka and shown on a dashboard. Load tests and long crash tests come next.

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

## Events

Every change to a run is saved in an outbox table in the same transaction, then sent to the Kafka topic `stepsafe.run-events`. Events of one run stay in order. If Kafka is down, runs continue and the events wait.

An event can arrive twice, so consumers must ignore an `eventId` they have already seen. The dashboard does this, and moves a message it cannot read to `stepsafe.run-events.dlq` after 3 attempts. Events never contain step results.

## Monitoring

Port 8081 serves `/actuator/health` and `/actuator/prometheus`. Do not publish this port, because it needs no API key. Useful metrics: `stepsafe_steps_seconds`, `stepsafe_pickup_delay_seconds`, `stepsafe_recoveries_total`, `stepsafe_rejected_writes_total` and `stepsafe_outbox_unsent`.

Each run has one trace, even when several workers process it.

## Run it

You need Java 21, Maven and Docker.

```
docker run -d --name stepsafe-db -p 5432:5432 -e POSTGRES_USER=stepsafe -e POSTGRES_PASSWORD=stepsafe -e POSTGRES_DB=stepsafe postgres:16
docker run -d --name stepsafe-kafka -p 9092:9092 apache/kafka:4.1.0
STEPSAFE_API_KEY=local-development-key-0123456789abc mvn spring-boot:run
```

```
curl -X POST localhost:8080/v1/workflows/research-report/runs -H "Content-Type: application/json" -H "X-API-Key: local-development-key-0123456789abc" -H "Idempotency-Key: first" -d "{\"topic\": \"electric buses\", \"email\": \"reader@example.com\"}"
curl -H "X-API-Key: local-development-key-0123456789abc" localhost:8080/v1/runs/RUN_ID
```

The dashboard is at http://localhost:8080.

## Test it

`mvn test` starts its own PostgreSQL and Kafka in Docker.

## Known limits

A step runs again if the program dies after the step's work but before its result is saved. Each step gets an idempotency key, so the called service can ignore the repeat.

A step that ignores interruption keeps running after its timeout, so its retry can overlap with it. The called service must handle two calls with the same key at the same time, not only one after the other.

Inputs, step results and outputs can be up to 256 KB each. They must be JSON that reads back as the same type.

Finished runs are deleted after 7 days. Their `Idempotency-Key` is then free, so the same start request would create a new run.

To change the API key, set a new `STEPSAFE_API_KEY` and restart. The old key stops working. Any valid key can approve, cancel or retry any run, and the run does not record which key was used.

Leases use the database clock. If that clock jumps, a run can be picked up early or late. The token still protects the saved data.
