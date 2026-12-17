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

## Configure with YAML

Copy the example configuration and edit it with the Worker ID and credential
issued by the Controller:

```bash
cp docker/worker.yaml.example worker.yaml
chmod 600 worker.yaml
```

Set the Controller URL, Worker ID, credential, concurrency, and state database
path in `worker.yaml`. For a self-signed HTTPS Controller, copy its public PEM
certificate to the Worker host and set `controller.ca_file` to that file. Never
copy the Controller private key. Do not commit a real credential or private key.

The standalone binary uses `./worker.yaml` by default. On first start, if the
file is missing, it creates a template with mode `0600` and exits so you can
edit it. It never overwrites an existing file. Use
`runwisp-worker --config /path/to/worker.yaml` to select another location.

Environment variables remain supported as optional overrides, useful for
secret injection in orchestrated deployments. They are not required when the
YAML file contains the configuration.

## Run with Docker Compose

Copy both `docker/compose.worker.yml` and `docker/worker.yaml.example` into
your deployment directory (rename the latter to `worker.yaml`), then edit
`worker.yaml`. Start the Worker:

```bash
docker compose -f compose.worker.yml up -d
docker compose -f compose.worker.yml logs -f
```

Compose mounts the configuration read-only at `/etc/runwisp/worker.yaml`.
The Worker's SQLite state is stored in the named `runwisp-worker-data` volume
and scripts use a separate persistent `/workspace` volume. Keep both volumes
when replacing or upgrading the container. Losing the state volume removes the
Worker's durable recovery and output-delivery state. Add narrowly scoped bind
mounts for any host files your scripts need; do not mount the Docker socket or
broad host directories.

## Configuration reference

| YAML key | Required | Default | Purpose |
| --- | --- | --- | --- |
| `worker.id` | yes | — | Exact registered Worker ID |
| `worker.token` | yes | — | Credential issued by the Controller |
| `controller.url` | yes | — | Controller base URL; use `https://` in production |
| `controller.ca_file` | no | — | PEM CA certificate used to verify a self-signed HTTPS Controller |
| `controller.allow_insecure` | no | `false` | Explicit opt-in for trusted-network `http://` testing only |
| `execution.concurrency` | no | `1` | Scheduled execution capacity |
| `storage.state_path` | no | `./data/worker.db` | SQLite state database path |

Environment overrides are `RUNWISP_WORKER_ID`, `RUNWISP_WORKER_TOKEN`,
`RUNWISP_CONTROLLER_URL`, `RUNWISP_WORKER_CONCURRENCY`,
`RUNWISP_WORKER_STATE_PATH`, and `RUNWISP_WORKER_ALLOW_INSECURE`.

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
