"""Load test T9: empty steps at a fixed rate, measured from the database and Prometheus."""
import argparse
import os
import subprocess
import time

from common import API_KEY, machine, number, prometheus, wait_for_api

parser = argparse.ArgumentParser()
parser.add_argument("--minutes", type=float, default=10)
parser.add_argument("--check", action="store_true", help="fail below 95%% of the rate or above 1 s pickup p99")
parser.add_argument("--steps-per-second", type=int, nargs="+", default=[500])
args = parser.parse_args()

STEPS_PER_RUN = 20
WARM_UP = 30


def start_k6(rate, seconds):
    return subprocess.Popen(
        ["docker", "run", "--rm", "--network", "stepsafe_default", "-v", f"{os.getcwd()}/proof:/proof:ro",
         "-e", f"STEPS={STEPS_PER_RUN}", "-e", f"STEPS_PER_SECOND={rate}", "-e", f"DURATION={seconds}s",
         "-e", "API=http://api:8080", "-e", f"API_KEY={API_KEY}", "-e", f"TEST_ID={time.time_ns()}",
         "grafana/k6:1.2.1", "run", "--quiet", "/proof/load.js"],
        stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)


def pickup(quantile, seconds):
    return prometheus(f"histogram_quantile({quantile}, sum by (le) (rate(stepsafe_pickup_delay_seconds_bucket[{seconds}s])))")


def warm_up_java():
    """New JVMs run slowly until their hot code is compiled. That is reported here and not mixed into the results."""
    slowest = 0
    for minute in range(1, 7):
        start_k6(args.steps_per_second[0], 60).communicate()
        p99 = pickup(0.99, 45)
        slowest = max(slowest, p99)
        if p99 < 1:
            print(f"Cold start: steady within {minute} min, slowest minute had a pickup p99 of {slowest * 1000:.0f} ms\n")
            return
    raise SystemExit(f"Pickup p99 was still {p99 * 1000:.0f} ms after 6 minutes of load")


wait_for_api()
print(f"Machine: {machine()}")
warm_up_java()
print("| Asked steps/s | Done steps/s | Pickup p50 | Pickup p99 | API p95 | Runs left waiting | Failed requests |")
print("|---|---|---|---|---|---|---|", flush=True)
for rate in args.steps_per_second:
    seconds = int(args.minutes * 60)
    k6 = start_k6(rate, seconds + WARM_UP)
    time.sleep(WARM_UP)
    first = number("SELECT coalesce(max(id), 0) FROM outbox_event")
    started = time.monotonic()
    time.sleep(seconds - 5)
    elapsed = time.monotonic() - started
    done = number(f"SELECT count(*) FROM outbox_event WHERE id > {first:.0f} AND type = 'StepCompleted'")
    waiting = number("SELECT count(*) FROM workflow_run WHERE status = 'READY'")
    p50 = pickup(0.5, int(elapsed))
    p99 = pickup(0.99, int(elapsed))
    output = k6.communicate()[0]
    api = next((part.split("=")[1] for line in output.splitlines() if "http_req_duration" in line and ":" in line
                for part in line.split() if part.startswith("p(95)=")), "?")
    failed = next((line.split(":")[1].split()[0] for line in output.splitlines() if "http_req_failed" in line and ":" in line), "?")
    print(f"| {rate} | {done / elapsed:.0f} | {p50 * 1000:.0f} ms | {p99 * 1000:.0f} ms | {api} | {waiting:.0f} | {failed} |",
          flush=True)
    if args.check and (k6.returncode or done / elapsed < 0.95 * rate or not p99 < 1):
        print(output)
        raise SystemExit("The load test missed its target")
    time.sleep(20)
