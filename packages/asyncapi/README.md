# @runwisp/asyncapi

AsyncAPI specification and code generation for the RunWisp daemon-to-Station and controller-to-worker WebSocket protocols.

## Overview

The [asyncapi.yaml](asyncapi.yaml) file is the **single source of truth** for both independent WebSocket protocols:

- Station: `runwisp.v1`
- Worker: `runwisp.worker.v1`

Code generation produces separate Go packages:

- **Station Go types**: `apps/runwisp/internal/generated/protocol` (existing package path and package name, to avoid breaking current Station imports)
- **Worker Go types**: `apps/runwisp/internal/generated/workerprotocol`
- **TypeScript Zod schemas**: `src/generated/protocol-messages.ts` (contains validators for both protocols)

The Go generator follows references from each protocol's messages and includes only the schemas reachable from that protocol's messages and envelope. Station-only schemas are not emitted into the Worker package, and Worker-only schemas are not emitted into the Station package.

## Code Generation

Generate everything:

```bash
bunx moon run asyncapi:generate
```

Generate only one Go protocol package:

```bash
bunx moon run asyncapi:generate-station-go
bunx moon run asyncapi:generate-worker-go
```

The underlying functions are `generateStationGo(document)` and `generateWorkerGo(document)`. Each target resets and writes only its own output directory. The default `generate` target still generates the combined TypeScript validators and both Go packages.

Go type mapping comes from the schema itself: `format: int64` → `int64`, `nullable` → pointer, optional → `omitzero`, enums → `type X string` constants. Inline enums are named after their property, so two inline enums on the same property name must move to `components.schemas`.

## Editing the Protocol

1. Modify `asyncapi.yaml`. Keep Station and Worker channels, credentials, and compatibility rules separate.
2. Run the relevant generation target above.
3. Verify the workspace: `bun run ci`.

**Never hand-edit generated files** — always modify the spec and regenerate.

## License

[Apache-2.0](LICENSE)


## Worker execution messages

The Worker protocol dispatches one concrete run at a time. `taskId` identifies the stable WorkerTask definition; `runId` identifies one scheduled or manually triggered execution. Dispatch includes the Bash-compatible script and execution settings, but never the cron schedule. The Worker durably records a run before accepting it, reports start/output/completion, retains output chunks until the Controller acknowledges durable storage, and never starts a previously accepted run again after restart.
