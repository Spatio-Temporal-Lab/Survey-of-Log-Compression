#!/usr/bin/env bash
set -euo pipefail

default_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
server_root="${1:-${EXPERIMENT_ROOT:-${default_root}}}"
suite_dir="${server_root}/experiment_suite"
python="${EXPERIMENT_PYTHON:-python3}"
stamp="$(date +%Y%m%d-%H%M%S)"
batch_dir="${EXPERIMENT_BATCH_DIR:-${server_root}/experiment_results/logzip-gzip-${stamp}}"
main_dir="${batch_dir}/main"
parameter_dir="${batch_dir}/parameter-HDFS-cockroachdb-20-40-60-80MiB"

required_paths=(
  "${python}"
  "${suite_dir}/run_experiments.py"
  "${suite_dir}/experiment_config.json"
  "${suite_dir}/install_logzip_gzip_server_config.py"
  "${suite_dir}/logzip_decompress.py"
  "${server_root}/logzip"
  "${server_root}/datasets/HDFS/HDFS_full.log"
  "${server_root}/datasets/cockroachdb/cockroach.node1.log"
)

printf '===== LogZip gzip server preflight =====\n'
for required_path in "${required_paths[@]}"; do
  if [[ ! -e "${required_path}" ]]; then
    printf 'MISSING: %s\n' "${required_path}" >&2
    exit 2
  fi
  printf 'OK: %s\n' "${required_path}"
done

if [[ "${ALLOW_CONCURRENT_EXPERIMENTS:-0}" != "1" ]] && \
   pgrep -f "${suite_dir}/run_experiments.py" >/dev/null; then
  printf 'Another experiment runner is active. Stop it or set ALLOW_CONCURRENT_EXPERIMENTS=1.\n' >&2
  exit 2
fi

mkdir -p "${batch_dir}"
printf '%s\n' "${batch_dir}" >"${server_root}/latest-logzip-gzip.path"

"${python}" "${suite_dir}/install_logzip_gzip_server_config.py" \
  --root "${server_root}" \
  --python "${python}"

"${python}" -m py_compile \
  "${suite_dir}/run_experiments.py" \
  "${suite_dir}/install_logzip_gzip_server_config.py" \
  "${suite_dir}/logzip_decompress.py"

printf 'Batch root: %s\n' "${batch_dir}"
printf 'Phase 1/2: LogZip gzip main experiment on all configured datasets.\n'

set +e
"${python}" "${suite_dir}/run_experiments.py" \
  --root "${server_root}" \
  --code-root "${server_root}" \
  --resume "${main_dir}" \
  --experiments main \
  --methods logzip \
  --max-input-bytes 0 \
  --no-build \
  --artifact-policy failures
main_rc=$?

printf 'Phase 2/2: LogZip gzip parameter experiment, HDFS/cockroachdb at 20/40/60/80 MiB.\n'

"${python}" "${suite_dir}/run_experiments.py" \
  --root "${server_root}" \
  --code-root "${server_root}" \
  --resume "${parameter_dir}" \
  --experiments sensitivity \
  --methods logzip \
  --datasets HDFS,cockroachdb \
  --max-input-bytes 0 \
  --no-build \
  --artifact-policy failures
parameter_rc=$?
set -e

printf 'MAIN_RESULTS=%s\n' "${main_dir}/results.csv"
printf 'PARAMETER_RESULTS=%s\n' "${parameter_dir}/results.csv"
printf 'MAIN_RC=%s\n' "${main_rc}"
printf 'PARAMETER_RC=%s\n' "${parameter_rc}"

if [[ "${main_rc}" -ne 0 ]]; then
  exit "${main_rc}"
fi
exit "${parameter_rc}"
