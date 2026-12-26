"""Security test: floods the API with bodies that need far more memory once parsed, then checks it still works."""
import http.client
from collections import Counter
from concurrent.futures import ThreadPoolExecutor

from common import API_KEY, call, docker, wait_for_api

HEADERS = {"X-API-Key": API_KEY, "Content-Type": "application/json", "Idempotency-Key": "flood"}


def send(body):
    connection = http.client.HTTPConnection("127.0.0.1", 8080, timeout=60)
    try:
        connection.request("POST", "/v1/workflows/load/runs", body, HEADERS)
        return connection.getresponse().status
    except OSError as e:
        return type(e).__name__
    finally:
        connection.close()


wait_for_api()
failed = False
for name, empty_objects, requests, expected in (("20 MB", 6_600_000, 15, {413}), ("just under 512 KB", 174_000, 400, {400, 503})):
    body = b'{"steps": 1, "extra": [' + b"{}," * empty_objects + b"1]}"
    with ThreadPoolExecutor(200) as pool:
        answers = Counter(pool.map(send, [body] * requests))
    print(f"{requests} requests of {name}: {dict(answers)}")
    failed |= not set(answers) <= expected

call("GET", "/v1/runs")
errors = docker("compose", "logs", "api").count("OutOfMemoryError")
print(f"Out-of-memory errors: {errors}")
raise SystemExit(1 if failed or errors else 0)
