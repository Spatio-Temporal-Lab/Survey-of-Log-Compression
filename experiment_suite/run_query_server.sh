#!/usr/bin/env bash
set -euo pipefail

default_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
server_root="${QUERY_SERVER_ROOT:-${default_root}}"
suite_dir="${server_root}/experiment_suite"
python="${QUERY_PYTHON:-python3}"

required_paths=(
  "${suite_dir}/run_experiments.py"
  "${suite_dir}/experiment_config.json"
  "${suite_dir}/query_workload.py"
  "${suite_dir}/logcloud_query_adapter.py"
  "${suite_dir}/text_query_adapter.py"
  "${server_root}/datasets/HDFS/HDFS_full.log"
  "${server_root}/datasets/cockroachdb/cockroach.node1.log"
  "${server_root}/logcloud"
  "${server_root}/loggrep_source_ubuntu22/compression/THULR"
  "${server_root}/loggrep_source_ubuntu22/cmdline_loggrep/thulr_cmdline"
  "${python}"
)

for required_path in "${required_paths[@]}"; do
  if [[ ! -e "${required_path}" ]]; then
    printf 'Missing required server path: %s\n' "${required_path}" >&2
    exit 2
  fi
done

cache_args=()
dry_run=0
for argument in "$@"; do
  if [[ "${argument}" == "--dry-run" ]]; then
    dry_run=1
  fi
done

if [[ "${QUERY_ALLOW_WARM_CACHE:-0}" == "1" ]]; then
  cache_args+=(--allow-warm-cache)
elif [[ "${dry_run}" -eq 0 && "${EUID}" -ne 0 ]]; then
  printf '%s\n' \
    'Cold-cache query timing requires root to write /proc/sys/vm/drop_caches.' \
    'Run this script with sudo -E, or explicitly set QUERY_ALLOW_WARM_CACHE=1.' >&2
  exit 2
fi

exec "${python}" "${suite_dir}/run_experiments.py" \
  --root "${server_root}" \
  --code-root "${server_root}" \
  --experiments query \
  --query-methods 'LogGrep,LogCloud' \
  --datasets HDFS,cockroachdb \
  --max-input-bytes 0 \
  --no-build \
  --artifact-policy failures \
  "${cache_args[@]}" \
  "$@"
