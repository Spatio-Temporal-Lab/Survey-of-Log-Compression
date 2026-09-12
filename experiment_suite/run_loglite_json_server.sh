#!/usr/bin/env bash
set -euo pipefail

default_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
server_root="${LOGLITE_SERVER_ROOT:-${default_root}}"
suite_dir="${server_root}/experiment_suite"
vendored_boost_include="${server_root}/third_party/boost-include"

# The remote zm account has no sudo access. Prefer the small vendored Boost
# header subset when present, while retaining any caller-provided include path.
if [[ -f "${vendored_boost_include}/boost/dynamic_bitset.hpp" ]]; then
  export CPLUS_INCLUDE_PATH="${vendored_boost_include}${CPLUS_INCLUDE_PATH:+:${CPLUS_INCLUDE_PATH}}"
elif [[ ! -f /usr/include/boost/dynamic_bitset.hpp ]]; then
  printf 'Missing Boost dynamic_bitset headers. Expected %s or /usr/include/boost.\n' \
    "${vendored_boost_include}" >&2
  exit 2
fi

required_paths=(
  "${suite_dir}/run_experiments.py"
  "${suite_dir}/experiment_config.json"
  "${server_root}/LogLite/LogLite-b/src/tools/xorc-cli.cc"
  "${server_root}/LogLite/LogLite-B/src/tools/xorc-cli.cc"
  "${server_root}/datasets/spark-event-logs"
  "${server_root}/datasets/elasticsearch/elasticsearch.log"
  "${server_root}/datasets/cockroachdb/cockroach.node1.log"
)

for required_path in "${required_paths[@]}"; do
  if [[ ! -e "${required_path}" ]]; then
    printf 'Missing required server path: %s\n' "${required_path}" >&2
    exit 2
  fi
done

exec python3 "${suite_dir}/run_experiments.py" \
  --root "${server_root}" \
  --code-root "${server_root}" \
  --experiments main \
  --methods LogLite-b,LogLite-BZ,LogLite-BL \
  --datasets spark-event-logs,elasticsearch,cockroachdb \
  --max-input-bytes 0 \
  --artifact-policy failures \
  "$@"
