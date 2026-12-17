# RunWisp Worker container

The Worker is a separate process from the RunWisp Controller. Run one Worker
container for each registered Worker ID. The container connects outbound to the
Controller over WSS; it does not publish an inbound port.

## Build locally

From the repository root:

```bash
bash docker/build-worker-local.sh --load -t runwisp/worker:dev
```

To build for both supported Linux architectures and push a multi-platform
image:

```bash
docker/build-worker-local.sh \
  --platform linux/amd64,linux/arm64 \
  --push -t runwisp/worker:dev
```

You can also reuse the cross-compiled binaries produced by
`apps/runwisp/scripts/build-all.sh`:

```bash
bash docker/build-worker-local.sh --dist apps/runwisp/dist --load -t runwisp/worker:dev
```

## Run with Docker Compose

Copy `docker/compose.worker.yml` into your deployment directory and create a
protected `.env` file containing the values issued by the Controller:

```dotenv
RUNWISP_VERSION=dev
RUNWISP_CONTROLLER_URL=https://runwisp.example.com
RUNWISP_WORKER_ID=worker-backup-01
RUNWISP_WORKER_TOKEN=replace-with-issued-credential
RUNWISP_WORKER_CONCURRENCY=2
```

Then start the Worker:

```bash
docker compose -f compose.worker.yml up -d
docker compose -f compose.worker.yml logs -f
```

The compose example stores the Worker's SQLite state in the named
`runwisp-worker-data` volume and uses a separate persistent `/workspace` volume
for relative paths used by dispatched scripts. Keep both volumes when replacing
or upgrading the container. Losing the state volume removes the Worker's durable
recovery and output-delivery state. Add narrowly scoped bind mounts for any host
files your scripts need; do not mount the Docker socket or broad host directories.

## Configuration

| Variable | Required | Default | Purpose |
| --- | --- | --- | --- |
| `RUNWISP_CONTROLLER_URL` | yes | — | Controller base URL; use `https://` in production |
| `RUNWISP_WORKER_ID` | yes | — | Exact registered Worker ID |
| `RUNWISP_WORKER_TOKEN` | yes | — | Credential issued by the Controller |
| `RUNWISP_WORKER_CONCURRENCY` | no | `1` | Scheduled execution capacity |
| `RUNWISP_WORKER_STATE_PATH` | no | image path | SQLite state database path |
| `RUNWISP_WORKER_ALLOW_INSECURE` | no | `false` | Explicit opt-in for trusted-network `http://` testing only |

The Worker executes shell commands authorized by the Controller. Treat the
Controller and its Worker credentials as privileged remote-code access. Protect
the credential as a secret, use WSS, and do not share the Worker's state volume
between containers. A Worker ID may have only one active connection, so do not
scale one Compose service to multiple replicas with the same credentials.

The example uses a read-only container root filesystem, drops Linux
capabilities, and keeps writable state and temporary files in dedicated mounts.
The Worker image runs as root by default so dispatched scripts have the same
container-level privileges as the image's process; do not mount the Docker
socket or sensitive host paths unless the dispatched workload explicitly
requires that access. For stronger isolation, use a dedicated host or runtime
sandbox for Workers that execute less-trusted scripts.
