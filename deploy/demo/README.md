# Job console

This single-instance demo runs the regular Java application with its HTTP API, dispatcher and one worker in the same JVM. Job submissions still commit to PostgreSQL, cross RabbitMQ and finish in the worker. The public gateway serves the browser console and forwards a small set of operations over loopback.

## Run and verify

From the repository root, build and start the demo with Docker.

```sh
docker build -f deploy/demo/Dockerfile -t job-demo .
docker run --rm --memory 512m -p 127.0.0.1:10000:10000 job-demo
```

Open [the console](http://localhost:10000) and wait for **System online**. In another terminal, run `python3 deploy/demo/check.py`. The check uses fresh cookie jars to exercise validation, replay, cross-owner isolation, cancellation, manual retry, all three results and event history.

## Public hosting

Use a Docker web service with the repository root as context, `deploy/demo/Dockerfile` as the Dockerfile and `/healthz` as the health check. The gateway listens on `PORT` (default 10000). On startup the gateway provisions an isolated user, submits a word count and verifies the worker’s result before accepting public jobs. Subsequent health checks require Spring Boot’s aggregate health, including PostgreSQL and RabbitMQ. On Render, `RENDER_EXTERNAL_URL` enables secure cookies. Jobs and session credentials reset on every service start.

The first submission creates a new owner and issues a user key in a signed, HttpOnly, same-site cookie. Only the internal provisioning code uses the bootstrap operator key. Job IDs are checked against the owner by the application. The public routes omit administration, bulk submission, metrics and dead-letter handling. Use sample text only. Jobs remain in the temporary database until restart, even after a browser session ends.

The console shows ten recent jobs, caps text at 1,000 characters, restricts scheduling to within two minutes of server time and allows 12 submissions per owner per minute. Shared per-minute limits allow 20 new owners, 60 writes and 900 reads. These bounds protect the demo during normal use. For durable storage, independent workers and operational controls, follow the [deployment guide](../../docs/deployment.md). All published benchmarks use the separate local setup described in the [performance report](../../docs/advanced-performance.md).
