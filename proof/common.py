import json
import os
import subprocess
import time
import urllib.error
import urllib.parse
import urllib.request

API = "http://127.0.0.1:8080"
API_KEY = os.environ.get("STEPSAFE_API_KEY", "local-development-key-0123456789abc")


def docker(*args, check=True):
    return subprocess.run(["docker", *args], capture_output=True, text=True, check=check).stdout.strip()


def containers(service):
    return docker("compose", "ps", "-a", "-q", service).split()


def sql(query):
    rows = docker("compose", "exec", "-T", "postgres", "psql", "-U", "stepsafe", "-At", "-F", "|", "-c", query)
    return [row.split("|") for row in rows.splitlines()]


def number(query):
    return float(sql(query)[0][0] or 0)


def call(method, path, body=None, idempotency_key=None):
    headers = {"X-API-Key": API_KEY, "Content-Type": "application/json"}
    if idempotency_key:
        headers["Idempotency-Key"] = idempotency_key
    data = None if body is None else json.dumps(body).encode()
    with urllib.request.urlopen(urllib.request.Request(API + path, data, headers, method=method), timeout=15) as r:
        text = r.read()
        return json.loads(text) if text else None


def wait_until(condition, seconds, what):
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        try:
            if condition():
                return
        except (urllib.error.URLError, OSError, subprocess.CalledProcessError):
            pass
        time.sleep(1)
    raise SystemExit(f"Gave up waiting for: {what}")


def wait_for_api():
    wait_until(lambda: call("GET", "/v1/runs") is not None, 180, "the API")


def prometheus(query):
    url = "http://127.0.0.1:9090/api/v1/query?" + urllib.parse.urlencode({"query": query})
    result = json.load(urllib.request.urlopen(url, timeout=15))["data"]["result"]
    return float(result[0]["value"][1]) if result else float("nan")


def machine():
    return docker("info", "--format", "{{.NCPU}} CPUs, {{.MemTotal}} bytes of memory, {{.OperatingSystem}}")
