"use strict";

const byId = (id) => document.getElementById(id);
const operations = {
  WORD_COUNT: "Word count",
  UPPERCASE: "Uppercase",
  SHA256: "SHA-256",
};
const active = (job) => ["RUNNING", "QUEUED"].includes(job.status);
const title = (str) => str[0] + str.slice(1).toLowerCase().replaceAll("_", " ");
const clock = (date) => new Date(date).toISOString().slice(11, 23);
let selected,
  retryTimer,
  nextSelection,
  busy = false,
  online = false,
  offset = 0;

function element(tag, text, style = "") {
  const node = document.createElement(tag);
  node.className = style;
  node.textContent = text;
  return node;
}

async function api(path, options = {}) {
  const response = await fetch(path, {
    signal: AbortSignal.timeout(options.method === "POST" ? 40000 : 15000),
    ...options,
  });
  if (!response.ok)
    throw Object.assign(new Error(), { status: response.status });
  if (response.headers.has("date"))
    offset = Date.parse(response.headers.get("date")) - Date.now();
  return response.json();
}

function setHealth(ready) {
  online = ready;
  byId("health").className = ready ? "badge SUCCEEDED" : "badge QUEUED";
  byId("health").textContent = ready ? "System online" : "Connecting";
}

function controls() {
  byId("submit").disabled = busy || !online || !byId("payload").value.trim();
  byId("action").disabled = busy;
  byId("refresh").disabled = busy;
  byId("length").textContent = byId("payload").value.length + " / 1000";
}

function renderHistory(jobs) {
  byId("noJobs").hidden = jobs.length > 0;
  byId("rows").replaceChildren(
    ...jobs.map((job) => {
      const button = element("button", "", "row");
      button.setAttribute("aria-current", String(job.id === selected));
      button.append(
        element("span", operations[job.type]),
        element("span", job.id.slice(0, 8), "id"),
        element("span", "Priority " + job.priority, "priority"),
        element("time", clock(job.createdAt).slice(0, 8) + " UTC"),
        element("span", title(job.status), "badge " + job.status),
      );
      button.onclick = () => refresh(job.id, null, null, true);
      return button;
    }),
  );
}

function renderDetails({ job, events }) {
  byId("empty").hidden = true;
  byId("details").hidden = false;
  byId("meta").textContent = [
    operations[job.type],
    job.id.slice(0, 8),
    "Priority " + job.priority,
  ].join(" · ");
  byId("status").textContent = title(job.status);
  byId("status").className = "badge " + job.status;
  byId("resultLabel").textContent = job.result ? "Result" : "Status";
  let message = job.error || title(job.status);
  if (job.status === "QUEUED") {
    message = job.scheduledAt
      ? "Scheduled for " + clock(job.scheduledAt).slice(0, 8) + " UTC"
      : "Waiting for the worker…";
  }
  byId("result").textContent = job.result
    ? JSON.stringify(job.result, null, 2)
    : message;
  byId("events").replaceChildren(
    ...events.map((event) => {
      const item = element("li", title(event.type));
      item.append(element("time", clock(event.occurredAt)));
      return item;
    }),
  );
  const action = byId("action");
  action.hidden = job.status === "SUCCEEDED";
  action.textContent = active(job) ? "Cancel job" : "Retry job";
  action.onclick = () =>
    refresh(job.id, "/jobs/" + job.id + (active(job) ? "/cancel" : "/retry"));
}

async function refresh(id, path, body, fromHistory = false) {
  if (busy) {
    if (fromHistory) nextSelection = id;
    return;
  }
  clearTimeout(retryTimer);
  busy = true;
  controls();
  const error = byId("error");
  error.hidden = true;
  try {
    if (!online) {
      await api("/healthz");
      setHealth(true);
    }
    if (path) {
      const job = await api(path, {
        method: "POST",
        headers: {
          "X-Demo": "1",
          "Content-Type": "application/json",
          "Idempotency-Key": crypto.randomUUID(),
        },
        body: JSON.stringify(body),
      });
      id = job.id;
    }
    const { items } = await api("/jobs");
    selected = items.some((job) => job.id === id) ? id : items[0]?.id;
    if (selected) {
      renderDetails(await api("/jobs/" + selected));
      if (innerWidth <= 800 && (path || fromHistory)) {
        byId("execution").scrollIntoView({ block: "nearest" });
      }
    } else {
      byId("empty").hidden = false;
      byId("details").hidden = true;
      byId("status").className = "badge";
      byId("status").textContent = "Idle";
    }
    renderHistory(items);
    if (items.some(active))
      retryTimer = setTimeout(() => refresh(selected), 1500);
  } catch (err) {
    const messages = {
      400: "Check your input and try again.",
      401: "Your temporary session expired. Refresh to start again.",
      409: "The job changed state. Refresh to see its latest status.",
      429: "Demo limit reached. Try again in a minute.",
    };
    error.textContent =
      messages[err.status] ||
      "Connecting to the service. Recent jobs will refresh automatically.";
    error.hidden = false;
    if (!messages[err.status]) {
      setHealth(false);
      retryTimer = setTimeout(() => refresh(id), 4000);
    }
  } finally {
    busy = false;
    controls();
    if (nextSelection) {
      const next = nextSelection;
      nextSelection = undefined;
      refresh(next, null, null, true);
    }
  }
}

byId("compose").onsubmit = (event) => {
  event.preventDefault();
  const job = {
    type: new FormData(event.target).get("operation"),
    text: byId("payload").value,
    priority: Number(byId("priority").value),
  };
  const delay = Number(byId("delay").value);
  if (delay)
    job.scheduledAt = new Date(
      Date.now() + offset + delay * 1000,
    ).toISOString();
  refresh(null, "/jobs", job);
};
byId("payload").oninput = controls;
byId("refresh").onclick = () => refresh(selected);
refresh();
