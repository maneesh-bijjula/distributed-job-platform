# Release images

[`ghcr.io/maneesh-bijjula/distributed-job-platform`](https://github.com/maneesh-bijjula/distributed-job-platform/pkgs/container/distributed-job-platform)

The HTTP API and worker use the same Java image. Compose starts them as separate processes with different Spring settings.

## Run version 4.0.0

Use a clean checkout of [v4.0.0](https://github.com/maneesh-bijjula/distributed-job-platform/releases/tag/v4.0.0) with Docker Compose and Python 3. From the repository root, run these commands in a new shell.

```sh
python3 scripts/init-auth.py
export COMPOSE_FILE=compose.yaml:compose.packages.yaml
docker compose pull api
docker compose up -d --no-build --wait api worker
python3 scripts/smoke.py
```

The smoke test checks the lifecycle of jobs through the API at [localhost:8080](http://localhost:8080/actuator/health/readiness). Use `docker compose down` in the same shell to stop the services and retain the volumes.

## Release policy

Images target Linux on AMD64. On other architectures, use Docker emulation or the [local build](../README.md). The numeric image tag corresponds to the GitHub release without its leading `v`. For an exact deployment, use the digest in the [release workflow summary](https://github.com/maneesh-bijjula/distributed-job-platform/actions/workflows/packages.yml). The earlier v1 through v3 milestones contain source archives only.

Publishing a stable GitHub release starts the [workflow](../.github/workflows/packages.yml). It checks the current release tag, builds the images, runs a Compose smoke test, pushes the versioned images, and pulls them back for verification before updating `latest`. Regular commits and pull requests do not publish images. The hosted demo is deployed independently.
