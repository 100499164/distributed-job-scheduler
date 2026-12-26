"""HTTP and verification helpers shared by demos and benchmarks (standard library only)."""

import json
import time
from urllib.request import Request, urlopen


def call(base, path, body=None, key=None, timeout=10):
    headers = {"Content-Type": "application/json"}
    if key:
        headers["Idempotency-Key"] = key
    request = Request(
        base + path,
        data=json.dumps(body).encode() if body is not None else None,
        headers=headers,
        method="POST" if body is not None else "GET",
    )
    with urlopen(request, timeout=timeout) as response:
        return json.load(response)


def page_all(api, path):
    items, cursor = [], None
    while True:
        page = call(api, path + "?limit=200" + ("&cursor=" + cursor if cursor else ""))
        items.extend(page["items"])
        cursor = page["nextCursor"]
        if not cursor:
            return items


def wait_for(predicate, timeout=120, description="condition", interval=0.1):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        value = predicate()
        if value:
            return value
        time.sleep(interval)
    raise TimeoutError(f"Deadline exceeded waiting for {description}")


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


def write_json(path, value):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(value, indent=2) + "\n")


def percentile(values, fraction):
    values = sorted(values)
    index = (len(values) - 1) * fraction
    lo = int(index)
    return values[lo] + (values[min(lo + 1, len(values) - 1)] - values[lo]) * (index - lo)


def sequential(end):
    """Count primes below end with a sieve, independently of the workers' trial division."""
    sieve = bytearray(b"\x01") * end
    sieve[:2] = b"\x00\x00"
    for n in range(2, int(end**0.5) + 1):
        if sieve[n]:
            sieve[n * n : end : n] = b"\x00" * len(range(n * n, end, n))
    return sum(sieve)
