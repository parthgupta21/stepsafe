"""Demo: kills the worker while the AI call is running, then shows another worker finishing the job."""
import time
import uuid

from common import call, containers, docker, number, sql, wait_for_api, wait_until



def calls(step):
    return int(number(f"SELECT coalesce(max(calls), 0) FROM demo_effect WHERE idempotency_key = '{run}:{step}'"))


def owner():
    names = sql(f"SELECT lease_owner FROM workflow_run WHERE id = '{run}' AND status = 'RUNNING'")
    return next((c for c in containers("worker") if names and names[0][0].startswith(c[:12])), None)


wait_for_api()
for attempt in range(5):
    run = call("POST", "/v1/workflows/research-report/runs",
               {"topic": "electric buses in Delhi", "email": "reader@example.com"}, f"demo-{uuid.uuid4()}")["runId"]
    print(f"Started run {run}")
    wait_until(owner, 30, "a worker to claim the run")
    worker = owner()
    wait_until(lambda: calls("summarize") == 1, 30, "the AI call to start")
    docker("kill", worker)
    killed = time.monotonic()
    if number(f"SELECT count(*) FROM workflow_run WHERE id = '{run}' AND status = 'RUNNING'"):
        break
    print("Docker was slow, so step 2 finished before the kill. Starting again.")
    docker("start", worker)
else:
    raise SystemExit("Could not kill the worker in time")
print("Step 1 (search) is saved. Step 2 (AI summary) was running.")
print(f"Killed worker {worker[:12]} in the middle of step 2. Its lease ends within 30 seconds.")

wait_until(lambda: number(f"SELECT lease_token FROM workflow_run WHERE id = '{run}'") == 2, 60, "a takeover")
print(f"Another worker took over after {time.monotonic() - killed:.0f} seconds.")
wait_until(lambda: call("GET", f"/v1/runs/{run}")["status"] == "WAITING", 30, "the approval step")
print("Step 2 is saved. The run is waiting for the manager.")

call("POST", f"/v1/runs/{run}/approvals/manager-ok", {"approved": True, "comment": "Looks good"})
wait_until(lambda: call("GET", f"/v1/runs/{run}")["status"] == "COMPLETED", 30, "the run to finish")
docker("start", worker)
print(f"Approved and completed: {call('GET', f'/v1/runs/{run}')['output']}\n")

for step, meaning in (("search", "saved before the crash, so not called again"),
                      ("summarize", "interrupted, so called again with the same key"), ("email", "sent once")):
    print(f"  {step:10} called {calls(step)} time(s): {meaning}")
