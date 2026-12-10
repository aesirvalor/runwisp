# @runwisp/asyncapi

AsyncAPI specification and code generation for the RunWisp daemon-to-Station and controller-to-worker WebSocket protocols.

## Overview

The [asyncapi.yaml](asyncapi.yaml) file is the **single source of truth** for all WebSocket message types exchanged across RunWisp's separate Station and worker protocols. Code generation produces:

- **Go types**: `apps/runwisp/internal/generated/protocol/protocol.go` (Station and worker messages)
- **Zod schemas**: Station and worker payload validators, exported from `src/index.ts`
- **Zod schemas** (TypeScript): `src/generated/protocol-messages.ts`, exported from `src/index.ts`

## Code Generation

```bash
bunx moon run asyncapi:generate
```

This runs `scripts/generate.js`, which parses `asyncapi.yaml`, writes Zod payload schemas for both protocols, and writes the shared Go protocol types with `scripts/go.js`. The Station subprotocol is `runwisp.v1`; the independent worker subprotocol is `runwisp.worker.v1`. Go type mapping comes from the schema itself: `format: int64` → `int64`, `nullable` → pointer, optional → `omitzero`, enums → `type X string` constants. Inline enums are named after their property, so two inline enums on the same property name must move to `components.schemas`.

## Editing the Protocol

1. Modify `asyncapi.yaml`. Keep the Station and worker channels, credentials, and compatibility rules separate.
2. Run `bunx moon run asyncapi:generate`
3. Verify the workspace: `bun run ci`

**Never hand-edit generated files** — always modify the spec and regenerate.

## License

[Apache-2.0](LICENSE)
