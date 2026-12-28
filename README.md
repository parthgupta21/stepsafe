# StepSafe

A Java engine for long jobs. It saves the result of every step in PostgreSQL. If a server dies in the middle of a job, another one continues from the last saved step instead of starting again.

This matters most for AI agents. They run for minutes, make many paid calls, and are expensive to restart.

## See it recover from a crash

You need Docker, and Python 3 for the demo script.

```
docker compose up -d --build
python proof/demo.py
```

```
Step 1 (search) is saved. Step 2 (AI summary) was running.
Killed worker d9f45ed86333 in the middle of step 2. Its lease ends within 30 seconds.
Another worker took over after 29 seconds.
Step 2 is saved. The run is waiting for the manager.
Approved and completed: Sent 'Report from 10 links about electric buses in Delhi' to reader@example.com

  search     called 1 time(s): saved before the crash, so not called again
  summarize  called 2 time(s): interrupted, so called again with the same key
  email      called 1 time(s): sent once
```

The AI, search and email services are fakes that count their calls. Dashboard: http://localhost:8080 (API key `local-development-key-0123456789abc`). Grafana: http://localhost:3000 (first login `admin` / `admin`).

## Results

Measured on 27 December 2026 on GitHub's shared runners (2 CPUs, 8 GB for the whole system) with the [Proof workflow](.github/workflows/proof.yml).

**30-minute crash test.** 4 workers, 5 new runs per second, 10 steps per run.

| What was broken | Count |
|---|---|
| Workers killed | 137 |
| Workers frozen past their lease | 54 |
| Kafka outage of 5 minutes | 1 |
| PostgreSQL crash | 1 |

| Checked across 8,592 runs and 85,920 steps | Count |
|---|---|
| Lost or unfinished runs | 0 |
| Missing or wrong step results | 0 |
| Steps saved twice | 0 |
| Runs with lost or reordered events | 0 |
| Outside calls repeated, always with the same key | 123 |

Another worker took over a run 125 times. From the last saved step to the takeover, the median was 29.7 seconds and the longest 30.4. An earlier run had one of 40.0.

An earlier run of this test failed: one step sent its "completed" event twice. The likely cause is PostgreSQL crashing after a save but before replying, a case a separate test reproduced. The bug is fixed, and the numbers above are from a later version.

**Load test.** Empty steps, 20 per run, so this measures the engine alone. Measured after a warm-up.

| Asked for | Done | Pickup, 99% within | Time |
|---|---|---|---|
| 500 steps/s | 500 steps/s | 349 ms | 10 minutes |
| 1,000 steps/s | 994 steps/s | 1.3 s | 2 minutes |
| 1,500 steps/s | 1,227 steps/s | 30 s, falling behind | 2 minutes |

Shared machines differ a lot. In runs of earlier versions, one kept up with 1,500 steps/s, and a slower one managed only about 750 when asked for 1,000. New Java processes are also slow at first: on some machines runs waited up to 30 seconds to be picked up during the first minutes of load. The load test now warms the system up first and reports that time separately.

## How it works

```mermaid
flowchart LR
  Client -->|1. start a run| API
  API -->|2. save as READY| DB[(PostgreSQL)]
  W[Workers] -->|3. claim, renew lease| DB
  W -->|4. call, with idempotency key| S[AI, search, email]
  W -->|5. save step and event| DB
  DB -->|6. unsent events| P[Publisher]
  P -->|7. in order per run| K[[Kafka]]
  K --> D[Dashboard]
```

1. A worker claims a run and owns it for 30 seconds. It renews this lease every 10 seconds.
2. If the worker dies, the lease ends and another worker claims the run.
3. The new worker runs the workflow code from the top. Saved steps return their stored result and do not run again.
4. Each claim raises the run's token. PostgreSQL rejects a save that carries an old token, so a worker that was only frozen cannot overwrite the new owner.

| Decision | Why | Cost |
|---|---|---|
| Replay the code instead of saving memory | Workflows are plain Java, and only results need storing | Code between steps must behave the same every time |
| PostgreSQL is the job queue | One transaction covers the run, the step and the event | One database limits the speed |
| Lease and token, not a lease alone | A paused worker cannot know that its lease has ended | One extra row lock per save |
| Events go through an outbox table | A crash cannot lose an event or send one for unsaved work | Events can arrive late or twice |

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

A failed step is tried 5 times by default, with growing delays. Throw `NonRetryableException` when trying again cannot help. `ctx.sleep` and `ctx.waitForApproval` do not hold a thread, so a run can wait for days.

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

```
curl -X POST localhost:8080/v1/workflows/research-report/runs -H "X-API-Key: local-development-key-0123456789abc" -H "Content-Type: application/json" -H "Idempotency-Key: first" -d "{\"topic\": \"electric buses\", \"email\": \"reader@example.com\"}"
```

## Events and monitoring

Every change to a run goes to the Kafka topic `stepsafe.run-events`, in order for each run. If Kafka is down, runs continue and the events wait. Consumers must ignore an `eventId` they have already seen. Events never contain step results. The dashboard moves a message it cannot read to `stepsafe.run-events.dlq`.

Port 8081 serves `/actuator/health` and `/actuator/prometheus` without an API key, so do not publish it. Each run has one trace, even when several workers process it.

## Tests

- `mvn test` needs Java 21, Maven and Docker. It starts real PostgreSQL and Kafka, and kills real worker processes.
- `python proof/load.py --check` measures speed. `python proof/chaos.py` kills workers and stops Kafka and PostgreSQL, then checks every run.
- `python proof/flood.py` attacks the API with requests that try to exhaust its memory.
- `deploy/k8s.yml` runs it on Kubernetes. Create a secret named `stepsafe` with `db-password` and `api-key` first. The [Proof workflow](.github/workflows/proof.yml) shows the full setup.

## Known limits

- **A step can run twice.** If a worker dies after the outside call but before saving, the step runs again with the same key. No engine can prevent this alone, so the called service must use the key.
- **Two calls can overlap.** A step that ignores interruption keeps running after its timeout, while its retry starts.
- **Clock jumps.** Leases use the database clock. If it jumps, a run can change owner early or late. The token still protects the saved data.
- **Endless workflow code.** Code that loops forever outside a step keeps renewing its lease, so no other worker takes the run over. Only steps have a timeout.
- **Shared crashes.** A run is failed when its worker crashes again after 5 takeovers in a row without a saved step, to stop a run that kills its workers. Other runs on the same worker are counted too, so a healthy run with one very long step can fail with it. `POST /v1/runs/{id}/retry` continues it.
- **Connections.** Each process uses up to 10 database connections, and PostgreSQL allows 100. Raise PostgreSQL's limit before running more than 9 processes.
- **Sizes.** Inputs, step results and outputs can be up to 256 KB each, and a request up to 512 KB. The design assumes fewer than 1,000 steps per run.
- **Cleanup.** Finished runs are deleted after 7 days, which also frees their `Idempotency-Key`.
- **Access.** Any valid key can control any run, and the run does not record which key was used. Setting a new `STEPSAFE_API_KEY` and restarting revokes the old one.
- **Single database and broker.** The Compose and Kubernetes files are for demos. They have no replication or backups.

## Why not Temporal?

For production, use [Temporal](https://temporal.io) or [DBOS](https://www.dbos.dev). They are mature and do far more. I built StepSafe to learn how durable execution works, and to test that it holds up when things break.
