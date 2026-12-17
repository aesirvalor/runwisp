#!/usr/bin/env bash
# SPDX-FileCopyrightText: PoppyCake, s.r.o.
# SPDX-License-Identifier: GPL-3.0-or-later
#
# Build the standalone Worker Docker image.
#
# Usage:
#   docker/build-worker-local.sh [options]
#
# Options:
#   --base alpine|debian       base image (default: alpine)
#   --platform <list>          comma-separated platforms (default: linux/amd64)
#   --dist <dir>               reuse dist/<target>/runwisp-worker
#   --version <version>        OCI version label
#   -t, --tag <tag>            image tag (repeatable)
#   --load                     load into local Docker (single platform only)
#   --push                     push to registry
#
# Examples:
#   docker/build-worker-local.sh --load -t runwisp/worker:dev
#   docker/build-worker-local.sh --platform linux/amd64,linux/arm64 --push -t runwisp/worker:dev

set -euo pipefail

script_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
repo_root=$(cd -- "${script_dir}/.." && pwd)

base="alpine"
platform="linux/amd64"
dist_dir=""
version=""
tags=()
load=0
push=0

while [[ $# -gt 0 ]]; do
    case "$1" in
    --base) base="$2"; shift 2 ;;
    --platform) platform="$2"; shift 2 ;;
    --dist) dist_dir="$2"; shift 2 ;;
    --version) version="$2"; shift 2 ;;
    -t|--tag) tags+=("$2"); shift 2 ;;
    --load) load=1; shift ;;
    --push) push=1; shift ;;
    *) printf 'Unknown option: %s\n' "$1" >&2; exit 2 ;;
    esac
done

case "${base}" in alpine|debian) ;; *) printf 'Unknown --base %s (must be alpine or debian)\n' "${base}" >&2; exit 2 ;; esac
if [[ ${#tags[@]} -eq 0 ]]; then
    printf 'At least one -t/--tag is required, e.g. -t runwisp/worker:dev\n' >&2
    exit 2
fi
if [[ -z "${version}" ]]; then
    version=$("${repo_root}/apps/runwisp/scripts/metadata.sh" version)
fi

context_dir="${script_dir}/context"
rm -rf "${context_dir}"
mkdir -p "${context_dir}"
IFS=',' read -ra platforms <<<"${platform}"
build_targets=()
for p in "${platforms[@]}"; do
    case "${p}" in
    linux/amd64) targetarch="amd64"; dist_target="linux-x64" ;;
    linux/arm64) targetarch="arm64"; dist_target="linux-arm64" ;;
    *) printf 'Unsupported platform: %s (must be linux/amd64 or linux/arm64)\n' "${p}" >&2; exit 2 ;;
    esac
    build_targets+=("${dist_target}")
    mkdir -p "${context_dir}/${targetarch}"
    if [[ -n "${dist_dir}" ]]; then
        src="${dist_dir}/${dist_target}/runwisp-worker"
        if [[ ! -f "${src}" ]]; then
            printf 'Expected prebuilt Worker binary at %s\n' "${src}" >&2
            exit 1
        fi
        cp "${src}" "${context_dir}/${targetarch}/runwisp-worker"
    fi
done

if [[ -z "${dist_dir}" ]]; then
    printf 'No --dist given; cross-compiling Worker from source (RELEASE=1)...\n'
    (
        cd "${repo_root}/apps/runwisp"
        TARGETS="${build_targets[*]}" RELEASE=1 ./scripts/build-all.sh
    )
    for i in "${!platforms[@]}"; do
        case "${platforms[$i]}" in
        linux/amd64) targetarch="amd64"; dist_target="linux-x64" ;;
        linux/arm64) targetarch="arm64"; dist_target="linux-arm64" ;;
        esac
        cp "${repo_root}/apps/runwisp/dist/${dist_target}/runwisp-worker" "${context_dir}/${targetarch}/runwisp-worker"
    done
fi

build_args=(--build-arg "BASE=${base}" --build-arg "VERSION=${version}" --platform "${platform}" -f "${script_dir}/Dockerfile.worker")
for tag in "${tags[@]}"; do build_args+=(-t "${tag}"); done
if [[ "${load}" -eq 1 ]]; then build_args+=(--load); fi
if [[ "${push}" -eq 1 ]]; then build_args+=(--push); fi

printf 'Building RunWisp Worker/%s image for %s (version %s)...\n' "${base}" "${platform}" "${version}"
docker buildx build "${build_args[@]}" "${script_dir}"
