#!/usr/bin/env bash
set -euo pipefail

default_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
server_root="${EXPERIMENT_ROOT:-${default_root}}"
suite_dir="${server_root}/experiment_suite"
python="${EXPERIMENT_PYTHON:-python3}"
pbc_runtime="${PBC_RUNTIME:-${server_root}/build_ubuntu22/pbc-gcc14-sysroot217}"
compiler="${CXX:-g++}"
stamp="$(date +%Y%m%d-%H%M%S)"
batch_dir="${EXPERIMENT_BATCH_DIR:-${server_root}/experiment_results/server-full-batch-${stamp}}"
main_dir="${batch_dir}/logzip-logshrink-main"
sensitivity_dir="${batch_dir}/all-batch-sensitivity"

batch_methods="logzip,LogReducer,LogBlock,LogShrink,Denum,PBC-LZMA-9-external,PBC-Z,Cowic,CLP-Text,LogGrep,LogCrisp,μSlope（CLP-JSON）,PBC,PBC-F,LogLite-BZ,LogLite-BL,LogCloud"

required_paths=(
  "${python}"
  "${compiler}"
  "${suite_dir}/run_experiments.py"
  "${suite_dir}/experiment_config.json"
  "${suite_dir}/install_repair_config_20260716.py"
  "${suite_dir}/install_pbc_server_config.py"
  "${suite_dir}/prepare_parameter_experiments.py"
  "${pbc_runtime}/bin/pbc"
  "${pbc_runtime}/BUILD-MANIFEST.txt"
  "${server_root}/datasets/HDFS/HDFS_full.log"
  "${server_root}/datasets/cockroachdb/cockroach.node1.log"
)

for required_path in "${required_paths[@]}"; do
  if [[ ! -e "${required_path}" ]]; then
    printf 'Missing required server path: %s\n' "${required_path}" >&2
    exit 2
  fi
done

for command_name in zstd xz; do
  if ! command -v "${command_name}" >/dev/null 2>&1; then
    printf 'Missing required command: %s\n' "${command_name}" >&2
    exit 2
  fi
done

if [[ "${ALLOW_CONCURRENT_EXPERIMENTS:-0}" != "1" ]] && \
   pgrep -f "${suite_dir}/run_experiments.py" >/dev/null; then
  printf 'Another experiment runner is active. Stop it or set ALLOW_CONCURRENT_EXPERIMENTS=1.\n' >&2
  exit 2
fi

mkdir -p "${batch_dir}"
printf '%s\n' "${batch_dir}" >"${server_root}/latest-server-full-batch.path"

"${python}" "${suite_dir}/install_repair_config_20260716.py" \
  --root "${server_root}"

"${python}" "${suite_dir}/install_pbc_server_config.py" \
  --root "${server_root}" \
  --runtime "${pbc_runtime}"

"${python}" "${suite_dir}/prepare_parameter_experiments.py" \
  --root "${server_root}"

if [[ "${BATCH_SKIP_LOGLITE_BUILD:-0}" != "1" ]]; then
  "${compiler}" -O3 -std=c++17 -march=native -mavx2 \
    "${server_root}"/LogLite/LogLite-b/src/compress/*.cc \
    "${server_root}"/LogLite/LogLite-b/src/common/*.cc \
    "${server_root}"/LogLite/LogLite-b/src/tools/*.cc \
    -I "${server_root}/LogLite/LogLite-b/src" \
    -o "${server_root}/LogLite/LogLite-b/src/tools/xorc-cli"

  "${compiler}" -O3 -std=c++17 -march=native -mavx2 \
    "${server_root}"/LogLite/LogLite-B/src/compress/*.cc \
    "${server_root}"/LogLite/LogLite-B/src/common/*.cc \
    "${server_root}"/LogLite/LogLite-B/src/tools/*.cc \
    -I "${server_root}/LogLite/LogLite-B/src" \
    -o "${server_root}/LogLite/LogLite-B/src/tools/xorc-cli"
fi

"${python}" -m py_compile \
  "${suite_dir}/run_experiments.py" \
  "${suite_dir}/prepare_parameter_experiments.py" \
  "${suite_dir}/install_repair_config_20260716.py" \
  "${suite_dir}/install_pbc_server_config.py" \
  "${suite_dir}/logzip_decompress.py" \
  "${suite_dir}/logshrink_newline_adapter.py"

printf 'Batch root: %s\n' "${batch_dir}"
printf 'Phase 1: LogZip and LogShrink main experiment on complete datasets.\n'

set +e
"${python}" "${suite_dir}/run_experiments.py" \
  --root "${server_root}" \
  --code-root "${server_root}" \
  --resume "${main_dir}" \
  --experiments main \
  --methods logzip,LogShrink \
  --max-input-bytes 0 \
  --no-build \
  --artifact-policy failures
main_rc=$?

printf 'Phase 2: every enabled batch method, 20/40/60/80 MiB, HDFS and cockroachdb.\n'

"${python}" "${suite_dir}/run_experiments.py" \
  --root "${server_root}" \
  --code-root "${server_root}" \
  --resume "${sensitivity_dir}" \
  --experiments sensitivity \
  --methods "${batch_methods}" \
  --datasets HDFS,cockroachdb \
  --max-input-bytes 0 \
  --no-build \
  --artifact-policy failures
sensitivity_rc=$?
set -e

printf 'MAIN_RESULTS=%s\n' "${main_dir}/results.csv"
printf 'BATCH_PARAMETER_RESULTS=%s\n' "${sensitivity_dir}/results.csv"
printf 'MAIN_RC=%s\n' "${main_rc}"
printf 'BATCH_PARAMETER_RC=%s\n' "${sensitivity_rc}"

if [[ "${main_rc}" -ne 0 ]]; then
  exit "${main_rc}"
fi
exit "${sensitivity_rc}"
