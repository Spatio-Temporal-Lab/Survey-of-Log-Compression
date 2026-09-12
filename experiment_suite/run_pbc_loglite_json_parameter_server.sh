#!/usr/bin/env bash
set -euo pipefail

default_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
server_root="${PARAMETER_SERVER_ROOT:-${default_root}}"
suite_dir="${server_root}/experiment_suite"
runtime="${PBC_RUNTIME:-${server_root}/build_ubuntu22/pbc-gcc14-sysroot217}"
compiler="${CXX:-g++}"
python="${PARAMETER_PYTHON:-python3}"
vendored_boost_include="${server_root}/third_party/boost-include"

required_paths=(
  "${suite_dir}/run_experiments.py"
  "${suite_dir}/experiment_config.json"
  "${suite_dir}/prepare_parameter_experiments.py"
  "${suite_dir}/install_pbc_server_config.py"
  "${runtime}/bin/pbc"
  "${runtime}/BUILD-MANIFEST.txt"
  "${server_root}/LogLite/LogLite-b/src/tools/xorc-cli.cc"
  "${server_root}/LogLite/LogLite-B/src/tools/xorc-cli.cc"
  "${server_root}/datasets/spark-event-logs"
  "${server_root}/datasets/elasticsearch/elasticsearch.log"
  "${server_root}/datasets/cockroachdb/cockroach.node1.log"
  "${compiler}"
  "${python}"
)

for required_path in "${required_paths[@]}"; do
  if [[ ! -e "${required_path}" ]]; then
    printf 'Missing required server path: %s\n' "${required_path}" >&2
    exit 2
  fi
done

if [[ -f "${vendored_boost_include}/boost/dynamic_bitset.hpp" ]]; then
  export CPLUS_INCLUDE_PATH="${vendored_boost_include}${CPLUS_INCLUDE_PATH:+:${CPLUS_INCLUDE_PATH}}"
elif [[ ! -f /usr/include/boost/dynamic_bitset.hpp ]]; then
  printf 'Missing Boost dynamic_bitset headers. Expected %s or /usr/include/boost.\n' \
    "${vendored_boost_include}" >&2
  exit 2
fi

for command_name in zstd xz; do
  if ! command -v "${command_name}" >/dev/null 2>&1; then
    printf 'Missing required command: %s\n' "${command_name}" >&2
    exit 2
  fi
done

export CXX="${compiler}"
export LD_LIBRARY_PATH="${server_root}/envs/logexp-build/lib${LD_LIBRARY_PATH:+:${LD_LIBRARY_PATH}}"

"${python}" "${suite_dir}/install_pbc_server_config.py" \
  --root "${server_root}" \
  --runtime "${runtime}"

"${python}" "${suite_dir}/prepare_parameter_experiments.py" \
  --root "${server_root}"

if [[ "${PARAMETER_SKIP_LOGLITE_BUILD:-0}" != "1" ]]; then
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

exec "${python}" "${suite_dir}/run_experiments.py" \
  --root "${server_root}" \
  --code-root "${server_root}" \
  --experiments sensitivity \
  --methods PBC,PBC-F,PBC-Z,PBC-LZMA-9-external,LogLite-b,LogLite-BZ,LogLite-BL \
  --datasets spark-event-logs,elasticsearch,cockroachdb \
  --max-input-bytes 0 \
  --no-build \
  --artifact-policy failures \
  "$@"
