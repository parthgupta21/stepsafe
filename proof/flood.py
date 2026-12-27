"""Security test: floods the API with bodies that need far more memory once parsed, then checks it still works."""
import http.client
from collections import Counter
from concurrent.futures import ThreadPoolExecutor

from common import API_KEY, call, containers, docker, wait_for_api

HEADERS = {"X-API-Key": API_KEY, "Content-Type": "application/json", "Idempotency-Key": "flood"}


def send(body, method="POST", path="/v1/workflows/load/runs", headers=HEADERS):
    connection = http.client.HTTPConnection("127.0.0.1", 8080, timeout=60)
    try:
        connection.request(method, path, body, headers)
        return connection.getresponse().status
    except (BrokenPipeError, ConnectionResetError, ConnectionAbortedError):
        return "cut"
    except OSError as e:
        return type(e).__name__
    finally:
        connection.close()


def api_process():
    return docker("inspect", "-f", "{{.State.StartedAt}} {{.RestartCount}}", *containers("api"))


# The API stops reading a body it refuses, so the sender of a very large one may see a cut connection instead of 413.
CASES = (("600 KB", 200_000, 15, {413}), ("20 MB", 6_600_000, 15, {413, "cut"}),
         ("just under 512 KB", 174_000, 400, {400, 503}))

wait_for_api()
process = api_process()
failed = False
for name, empty_objects, requests, expected in CASES:
    body = b'{"steps": 1, "extra": [' + b"{}," * empty_objects + b"1]}"
    with ThreadPoolExecutor(200) as pool:
        answers = Counter(pool.map(send, [body] * requests))
    print(f"{requests} requests of {name}: {dict(answers)}")
    failed |= not set(answers) <= expected

form = b"a=" + b"x" * 50_000_000
with ThreadPoolExecutor(6) as pool:
    answers = Counter(pool.map(lambda _: send(form, "PUT", "/v1/runs", {"Content-Type": "application/x-www-form-urlencoded"}), range(6)))
print(f"6 form requests of 50 MB without an API key: {dict(answers)}")
failed |= not set(answers) <= {401, "cut"}

call("GET", "/v1/runs")
if api_process() != process:
    print("The API restarted")
    failed = True
errors = docker("compose", "logs", "api").count("OutOfMemoryError")
print(f"Out-of-memory errors: {errors}")
raise SystemExit(1 if failed or errors else 0)
