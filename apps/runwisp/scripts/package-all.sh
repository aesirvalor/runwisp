#!/usr/bin/env bash
# Package cross-compiled controller and Worker binaries into release tarballs.
#
# Usage: package-all.sh <dist-dir> [out-dir]
#
# For each <dist-dir>/<target>, writes runwisp-<target>.tar.gz and
# runwisp-worker-<target>.tar.gz. Executable modes are normalized because
# GitHub Actions artifact round-trips do not preserve Unix executable bits.

set -euo pipefail

dist_dir=${1:?usage: package-all.sh <dist-dir> [out-dir]}
out_dir=${2:-.}
mkdir -p "${out_dir}"

shopt -s nullglob
archives=()
for dir in "${dist_dir}"/*/; do
  target=$(basename "${dir}")
  for binary_name in runwisp runwisp-worker; do
    binary="${dir}${binary_name}"
    if [[ ! -f "${binary}" ]]; then
      printf 'No %s binary in %s\n' "${binary_name}" "${dir}" >&2
      exit 1
    fi
    chmod 0755 "${binary}"
    archive="${out_dir}/${binary_name}-${target}.tar.gz"
    printf '  Packaging %s → %s\n' "${binary}" "${archive}"
    tar czf "${archive}" -C "${dir}" "${binary_name}"
    archives+=("${archive}")
  done
done

if [[ ${#archives[@]} -eq 0 ]]; then
  printf 'No target directories found under %s\n' "${dist_dir}" >&2
  exit 1
fi

status=0
for archive in "${archives[@]}"; do
  case "${archive}" in
    *runwisp-worker-*) member=runwisp-worker ;;
    *) member=runwisp ;;
  esac
  mode=$(tar tzvf "${archive}" | awk -v member="${member}" '$NF == member { print $1 }')
  printf '  %s  %s\n' "${mode:-<missing>}" "${archive}"
  case "${mode}" in
    -rwxr-xr-x*) ;;
    *)
      printf 'ERROR: %s packages %s as %s, expected -rwxr-xr-x\n' \
        "${archive}" "${member}" "${mode:-<missing>}" >&2
      status=1
      ;;
  esac
done

exit "${status}"
