"""Small allowlist for the single-instance demo. Spring owns authorization and job state."""
import json
import os
import re
import secrets
import shutil
import time
from collections import deque
from datetime import datetime, timezone
from http.client import HTTPConnection, HTTPException
from threading import Event, Lock, Thread

from flask import Flask, abort, request, send_from_directory, session
from waitress import serve
from werkzeug.exceptions import HTTPException as WebError

app = Flask(__name__, static_folder=None)
app.config.update(
    SECRET_KEY=secrets.token_bytes(32),
    SESSION_COOKIE_HTTPONLY=True,
    SESSION_COOKIE_SECURE=bool(os.getenv("RENDER_EXTERNAL_URL")),
    SESSION_COOKIE_SAMESITE="Strict",
    MAX_CONTENT_LENGTH=8192,
)
operator = os.environ["JOB_BOOTSTRAP_API_KEY"]
ready = Event()
lock = Lock()
windows = {"owners": deque(), "writes": deque(), "reads": deque()}


def admit(bucket, limit):
    with lock:
        now = time.monotonic()
        times = windows[bucket]
        while times and times[0] <= now - 60:
            times.popleft()
        if len(times) >= limit:
            abort(429)
        times.append(now)


def upstream(path, token=None, body=None, *, post=False, key=None):
    headers = {}
    if token:
        headers["Authorization"] = "Bearer " + token
    if key:
        headers["Idempotency-Key"] = key
    if body is not None:
        headers["Content-Type"] = "application/json"
    connection = HTTPConnection("127.0.0.1", 8080, timeout=12 if post else 5)
    try:
        connection.request("POST" if post else "GET", path,
                           json.dumps(body) if body is not None else None, headers)
        response = connection.getresponse()
        if response.status >= 400:
            abort(response.status if response.status in (400, 401, 404, 409, 429) else 503)
        return json.load(response), response.status
    except (OSError, HTTPException, ValueError):
        abort(503)
    finally:
        connection.close()


@app.before_request
def protect():
    if request.path in ("/", "/style.css", "/mark.svg", "/app.js", "/healthz"):
        return
    if not ready.is_set():
        abort(503)
    if request.method == "POST":
        if request.headers.get("X-Demo") != "1":
            abort(403)
        if shutil.disk_usage("/tmp").free < 128 * 1024 * 1024:
            abort(503)
        admit("writes", 60)
    else:
        admit("reads", 900)


@app.after_request
def secure(response):
    response.headers.update({
        "Cache-Control": "no-store",
        "Content-Security-Policy": "default-src 'self'; base-uri 'none'; frame-ancestors 'none'; form-action 'none'",
        "X-Content-Type-Options": "nosniff",
        "Referrer-Policy": "no-referrer",
    })
    return response


@app.errorhandler(WebError)
def error(exc):
    if exc.code == 401:
        session.clear()
    return {"error": exc.name}, exc.code


@app.get("/")
@app.get("/style.css")
@app.get("/app.js")
@app.get("/mark.svg")
def static_asset():
    return send_from_directory("static", request.path[1:] or "index.html")


@app.get("/healthz")
def health():
    if not ready.is_set():
        abort(503)
    data, _ = upstream("/actuator/health")
    if data.get("status") != "UP":
        abort(503)
    return {"status": "ok"}


def provision():
    owner, _ = upstream("/api/v1/admin/owners", operator,
                        {"name": "Demo", "submissionLimitPerMinute": 12}, post=True)
    issued, _ = upstream(f"/api/v1/admin/owners/{owner['id']}/keys", operator,
                         {"name": "Browser", "role": "USER"}, post=True)
    return issued["token"]


def warm_up():
    """Exercise the full path once before accepting public jobs, including after sleep."""
    token = None
    job_id = None
    deadline = time.monotonic() + 600
    while time.monotonic() < deadline:
        try:
            if token is None:
                upstream("/actuator/health")
                token = provision()
            if job_id is None:
                job, _ = upstream("/api/v1/jobs", token,
                                  {"type": "WORD_COUNT", "text": "worker ready"},
                                  post=True, key="startup")
                job_id = job["id"]
            job, _ = upstream(f"/api/v1/jobs/{job_id}", token)
            if job["status"] == "SUCCEEDED" and job["result"]["wordCount"] == 2:
                print("Startup job verified", flush=True)
                ready.set()
                return
            if job["status"] in ("FAILED", "CANCELLED"):
                break
        except WebError:
            # The JVM may be starting or the operator key may still be initializing.
            pass
        time.sleep(2)
    print("Startup job verification failed", flush=True)
    os._exit(1)


def user():
    if not session.get("key"):
        abort(401)
    return session["key"]


@app.get("/jobs")
def recent():
    if "key" not in session:
        return {"items": []}
    return upstream("/api/v1/jobs?size=10", user())


@app.post("/jobs")
def submit():
    data = request.get_json()
    if not isinstance(data, dict) or set(data) - {"type", "text", "priority", "scheduledAt"}:
        abort(400)
    text = data.get("text")
    if (not isinstance(text, str) or not text.strip() or len(text) > 1000
            or data.get("type") not in ("WORD_COUNT", "UPPERCASE", "SHA256")
            or type(data.get("priority")) is not int or not 0 <= data["priority"] <= 9):
        abort(400)
    if "scheduledAt" in data:
        try:
            delay = datetime.fromisoformat(data["scheduledAt"]) - datetime.now(timezone.utc)
            if abs(delay.total_seconds()) > 120:
                abort(400)
        except (ValueError, TypeError, OverflowError):
            abort(400)
    key = request_key()
    if "key" not in session:
        admit("owners", 20)
        session["key"] = provision()
    return upstream("/api/v1/jobs", user(), data, post=True, key=key)


def request_key():
    key = request.headers.get("Idempotency-Key", "")
    if not re.fullmatch(r"[A-Za-z0-9._:-]{1,128}", key):
        abort(400)
    return key


@app.get("/jobs/<uuid:job_id>")
def details(job_id):
    path = f"/api/v1/jobs/{job_id}"
    job, _ = upstream(path, user())
    history, _ = upstream(path + "/events", user())
    return {"job": job, "events": history["items"]}


@app.post("/jobs/<uuid:job_id>/cancel")
@app.post("/jobs/<uuid:job_id>/retry")
def action(job_id):
    action_name = request.path.split("/")[-1]
    key = request_key() if action_name == "retry" else None
    return upstream(f"/api/v1/jobs/{job_id}/{action_name}", user(), post=True, key=key)


if __name__ == "__main__":
    Thread(target=warm_up, daemon=True).start()
    serve(app, host="0.0.0.0", port=int(os.getenv("PORT", "10000")),
          threads=4, connection_limit=64, max_request_body_size=8192, expose_tracebacks=False)
