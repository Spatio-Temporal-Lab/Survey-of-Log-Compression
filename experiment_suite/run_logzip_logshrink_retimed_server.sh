#!/usr/bin/env bash
set -euo pipefail

default_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
server_root="${EXPERIMENT_ROOT:-${default_root}}"
suite_dir="${server_root}/experiment_suite"
python="${EXPERIMENT_PYTHON:-python3}"

required_paths=(
  "${python}"
  "${suite_dir}/run_experiments.py"
  "${suite_dir}/experiment_config.json"
  "${suite_dir}/install_repair_config_20260716.py"
  "${suite_dir}/logshrink_newline_adapter.py"
  "${server_root}/LogShrink/python_compression/run.py"
  "${server_root}/LogShrink/python_compression/parser/training.py"
  "${server_root}/logzip/logzip/logzipper.py"
)

for required_path in "${required_paths[@]}"; do
  if [[ ! -e "${required_path}" ]]; then
    printf 'Missing required path: %s\n' "${required_path}" >&2
    exit 2
  fi
done

"${python}" "${suite_dir}/install_repair_config_20260716.py" \
  --root "${server_root}"

exec "${python}" "${suite_dir}/run_experiments.py" \
  --root "${server_root}" \
  --code-root "${server_root}" \
  --experiments main,sensitivity \
  --methods logzip,LogShrink \
  --max-input-bytes 104857600 \
  --no-build \
  --artifact-policy failures \
  "$@"
