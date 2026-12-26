# StepSafe

A Java engine for long jobs. It saves the result of every step, so a job that crashes continues from the last saved step instead of starting again.

## Status

Phase 2: many workers share the runs. If a worker dies, another one finishes its runs. Retries, waiting and API keys come next.

## How a crash is handled

1. A worker claims a run and owns it for 30 seconds. It renews this lease every 10 seconds.
2. If the worker dies, the lease ends and another worker claims the run.
3. The new worker runs the workflow code from the top. Saved steps return their stored result and do not run again.
4. Each claim raises the run's token. PostgreSQL rejects a save that carries an old token, so a worker that wakes up late cannot overwrite the new owner.

## Run it

You need Java 21, Maven and Docker.

```
docker run -d --name stepsafe-db -p 5432:5432 -e POSTGRES_USER=stepsafe -e POSTGRES_PASSWORD=stepsafe -e POSTGRES_DB=stepsafe postgres:16
mvn spring-boot:run
```

```
curl -X POST localhost:8080/v1/workflows/research-report/runs -H "Content-Type: application/json" -H "Idempotency-Key: first" -d "{\"topic\": \"electric buses\", \"email\": \"reader@example.com\"}"
curl localhost:8080/v1/runs/RUN_ID
```

## Test it

`mvn test` starts its own PostgreSQL in Docker.

## Known limits

A step runs again if the program dies after the step's work but before its result is saved. Each step gets an idempotency key, so the called service can ignore the repeat.

Leases use the database clock. If that clock jumps, a run can be picked up early or late. The token still protects the saved data.
