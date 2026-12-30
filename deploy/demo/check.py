"""End-to-end smoke test using only synthetic jobs and fresh cookie jars."""
import hashlib
import json
import sys
import time
import uuid
from datetime import datetime, timedelta, timezone
from http.cookiejar import CookieJar
from urllib.error import HTTPError
from urllib.request import HTTPCookieProcessor, Request, build_opener


origin = sys.argv[1].rstrip("/") if len(sys.argv) > 1 else "http://localhost:10000"


def browser():
    return build_opener(HTTPCookieProcessor(CookieJar()))


client = browser()
other = browser()


def request(path, status=200, data=None, agent=client, key=None, header=True):
    headers = {"Content-Type": "application/json"}
    if header:
        headers["X-Demo"] = "1"
    if data is not None:
        headers["Idempotency-Key"] = key or str(uuid.uuid4())
        data = json.dumps(data).encode()
    try:
        response = agent.open(Request(origin + path, data, headers), timeout=30)
    except HTTPError as exc:
        response = exc
    with response:
        if response.status != status:
            raise AssertionError(f"{path}: expected {status}, got {response.status}")
        if status < 400:
            return json.load(response)


def completed(job):
    for _ in range(30):
        details = request("/jobs/" + job["id"])
        if details["job"]["status"] == "SUCCEEDED":
            types = [event["type"] for event in details["events"]]
            assert types[-2:] == ["STARTED", "SUCCEEDED"], types
            return details["job"]["result"]
        time.sleep(1)
    raise AssertionError("Job did not complete within 30 polls")


assert request("/healthz")["status"] == "ok"
assert request("/jobs")["items"] == []
request("/api/v1/admin/owners", 404)
request("/actuator/prometheus", 404)
sample = {"type": "WORD_COUNT", "text": "Hello queue 🚀", "priority": 5}
request("/jobs", 403, sample, header=False)
request("/jobs", 400, {**sample, "text": "x" * 1001})
request("/jobs", 400, {**sample, "priority": True})
request("/jobs", 400, {**sample, "role": "OPERATOR"})
job = request("/jobs", 202, sample, key="sample")
assert request("/jobs", 200, sample, key="sample")["id"] == job["id"]
request("/jobs", 409, {**sample, "text": "different"}, key="sample")
assert completed(job) == {"wordCount": 3, "characterCount": len(sample["text"])}
digest = request("/jobs", 202, {**sample, "type": "SHA256"}, agent=other)
request("/jobs/" + job["id"], 404, agent=other)
request("/jobs/" + digest["id"], 404)
assert request("/jobs/" + digest["id"], agent=other)["job"]["type"] == "SHA256"
assert len(request("/jobs")["items"]) == 1
scheduled = datetime.now(timezone.utc) + timedelta(seconds=60)
pending = request("/jobs", 202, {**sample, "type": "UPPERCASE", "scheduledAt": scheduled.isoformat()})
path = "/jobs/" + pending["id"]
request(path + "/cancel", 404, {}, agent=other)
assert request(path + "/cancel", 200, {})["status"] == "CANCELLED"
retry = request(path + "/retry", 202, {})
assert retry["retryOf"] == pending["id"]
assert completed(retry) == {"text": sample["text"].upper()}
assert request("/jobs/" + digest["id"], agent=other)["job"]["result"] == {
    "sha256": hashlib.sha256(sample["text"].encode()).hexdigest()
}
print("Passed health, validation, isolation, replay, conflict, scheduling, cancellation, retry, results and events.")
