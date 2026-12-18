#!/usr/bin/env bash
set -euo pipefail

script_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
cd "${script_dir}/.."

# shellcheck source=./metadata.sh
source "${script_dir}/metadata.sh"

if [[ -L runwisp-worker ]]; then
  rm -f runwisp-worker
fi

CGO_ENABLED=0 go build -ldflags "$(runner_ldflags)" -o runwisp-worker ./cmd/runwisp-worker
