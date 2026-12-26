"""Crash test T14: breaks workers, Kafka and PostgreSQL at random under load, then checks every run."""
import argparse
import random
import time
import urllib.error
import uuid
from collections import Counter
from concurrent.futures import ThreadPoolExecutor

from common import call, containers, docker, machine, number, sql, wait_for_api, wait_until

STEPS = 10
LEASE_SECONDS = 30

parser = argparse.ArgumentParser()
parser.add_argument("--minutes", type=float, default=30)
parser.add_argument("--runs-per-second", type=float, default=5)
parser.add_argument("--kafka-outage", type=float, default=300, help="seconds")
parser.add_argument("--seed", type=int, default=random.randrange(10**6))
args = parser.parse_args()

random.seed(args.seed)
test_id = uuid.uuid4().hex[:8]
end = time.monotonic() + args.minutes * 60
faults = Counter()
started = []


def start_runs():
    while time.monotonic() < end:
        key = f"chaos-{test_id}-{len(started)}"
        while True:
            try:
                call("POST", "/v1/workflows/load/runs", {"steps": STEPS, "maxStepMillis": 200}, key)
                break
            except (urllib.error.URLError, OSError) as e:
                refused = isinstance(e, urllib.error.HTTPError) and e.code < 500
                if refused or time.monotonic() > end + 120:
                    raise
                time.sleep(1)
        started.append(key)
        time.sleep(1 / args.runs_per_second)


def break_workers(workers):
    while time.monotonic() < end:
        worker = random.choice(workers)
        if random.random() < 0.7:
            docker("kill", worker)
            faults["workers killed"] += 1
            time.sleep(random.uniform(2, 10))
            docker("start", worker)
        else:
            docker("pause", worker)
            faults["workers paused past their lease"] += 1
            time.sleep(LEASE_SECONDS + 10)
            docker("unpause", worker)
        time.sleep(random.uniform(1, 5))


def break_infrastructure():
    time.sleep(args.minutes * 60 / 4)
    kafka = containers("kafka")[0]
    docker("pause", kafka)
    faults["Kafka outages"] += 1
    time.sleep(min(args.kafka_outage, args.minutes * 60 / 4))
    docker("unpause", kafka)
    time.sleep(args.minutes * 60 / 8)
    docker("restart", "-t", "0", containers("postgres")[0])
    faults["PostgreSQL crashes"] += 1


wait_for_api()
print(f"Machine: {machine()}\nSeed: {args.seed}", flush=True)
workers = containers("worker")
with ThreadPoolExecutor() as pool:
    tasks = [pool.submit(start_runs), pool.submit(break_infrastructure),
             *(pool.submit(break_workers, some) for some in (workers[:2], workers[2:3]))]
for task in tasks:
    task.result()

mine = f"(SELECT id FROM workflow_run WHERE idempotency_key LIKE 'chaos-{test_id}-%')"
wait_until(lambda: number(f"SELECT count(*) FROM workflow_run WHERE id IN {mine} AND status IN ('READY', 'RUNNING')") == 0,
           300, "all runs to finish")
wait_until(lambda: number("SELECT count(*) FROM outbox_event WHERE published_at IS NULL") == 0, 120, "all events to be sent")
events = "SELECT count(*) FROM {} WHERE run_id IN " + mine
deadline = time.monotonic() + 120
while number(events.format("outbox_event")) != number(events.format("dashboard_event")) and time.monotonic() < deadline:
    time.sleep(1)

order = "SELECT run_id, string_agg(type || coalesce(step, ''), ',' ORDER BY {}) AS events FROM {} WHERE run_id IN " + mine + " GROUP BY run_id"
checks = {
    "started runs missing from the database": f"SELECT {len(started)} - count(*) FROM {mine} r",
    "runs that did not complete": f"SELECT count(*) FROM workflow_run WHERE id IN {mine} AND status <> 'COMPLETED'",
    "runs without exactly 10 correct step results": f"""
        SELECT count(*) FROM {mine} r WHERE {STEPS} <> (SELECT count(*) FROM workflow_step s WHERE s.run_id = r.id
        AND s.status = 'COMPLETED' AND s.result #>> '{{}}' = s.run_id || ':step-' || (s.position + 1))""",
    "steps saved more than once": f"""
        SELECT count(*) FROM (SELECT 1 FROM outbox_event WHERE type = 'StepCompleted' AND run_id IN {mine}
        GROUP BY run_id, step HAVING count(*) > 1) d""",
    "steps whose outside effect is missing": f"""
        SELECT abs({STEPS} * (SELECT count(*) FROM {mine} r) - count(*)) FROM demo_effect
        WHERE split_part(idempotency_key, ':', 1)::uuid IN {mine}""",
    "runs whose Kafka events were lost or out of order": f"""
        SELECT count(*) FROM ({order.format("id", "outbox_event")}) sent
        FULL JOIN ({order.format("received_id", "dashboard_event")}) received USING (run_id)
        WHERE sent.events IS DISTINCT FROM received.events""",
}
steps_query = f"SELECT count(*) FROM workflow_step WHERE run_id IN {mine}"
takeovers_query = f"SELECT count(*) FROM outbox_event WHERE type = 'RunRecovered' AND run_id IN {mine}"
repeats_query = f"SELECT coalesce(sum(calls - 1), 0) FROM demo_effect WHERE split_part(idempotency_key, ':', 1)::uuid IN {mine}"
print(f"\n| Measured in {args.minutes:g} minutes | |\n|---|---|")
print(f"| Runs | {len(started)} |")
print(f"| Steps saved | {number(steps_query):.0f} |")
for fault, count in faults.items():
    print(f"| {fault} | {count} |")
print(f"| Takeovers by another worker | {number(takeovers_query):.0f} |")
print(f"| Outside calls repeated with the same key | {number(repeats_query):.0f} |")
gap = sql(f"""SELECT round(percentile_cont(0.5) WITHIN GROUP (ORDER BY gap)::numeric, 1), round(max(gap)::numeric, 1) FROM (
    SELECT type, extract(epoch FROM occurred_at - lag(occurred_at) OVER (PARTITION BY run_id ORDER BY id)) AS gap
    FROM outbox_event WHERE run_id IN {mine}) g WHERE type = 'RunRecovered'""")[0]
print(f"| Time from a run's last saved step to its takeover | median {gap[0]} s, longest {gap[1]} s |")
print("\n| Must be zero | |\n|---|---|")
wrong = 0
for name, query in checks.items():
    count = int(number(query))
    wrong += count
    print(f"| {name} | {count} |")
minimum = {"runs": (len(started), args.minutes * 60 * args.runs_per_second / 2), "takeovers": (number(takeovers_query), 1),
           "workers killed": (faults["workers killed"], args.minutes), "Kafka outages": (faults["Kafka outages"], 1),
           "PostgreSQL crashes": (faults["PostgreSQL crashes"], 1)}
for name, (actual, expected) in minimum.items():
    if actual < expected:
        print(f"Too few {name} to prove anything: {actual:.0f}, expected at least {expected:.0f}")
        wrong += 1
raise SystemExit(1 if wrong else 0)
