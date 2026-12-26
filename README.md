# StepSafe

A Java engine for long jobs. It saves the result of every step, so a job that crashes continues from the last saved step instead of starting again.

## Status

Phase 1: runs and steps are saved in PostgreSQL. One worker runs them, and a REST API starts and shows them. Several workers and crash takeover come next.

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

## Known limit

A step runs again if the program dies after the step's work but before its result is saved. Each step gets an idempotency key, so the called service can ignore the repeat.
