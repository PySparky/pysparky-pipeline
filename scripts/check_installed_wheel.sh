#!/usr/bin/env bash

set -euo pipefail

repo_root="${GITHUB_WORKSPACE:-$PWD}"
spark_version="${SPARK_VERSION:-3.5.8}"
temp_base="${RUNNER_TEMP:-${TMPDIR:-/tmp}}"
temp_root="$(mktemp -d "$temp_base/pysparky-pipeline-wheel.XXXXXX")"
trap 'rm -rf -- "$temp_root"' EXIT

cd "$repo_root"
export UV_CACHE_DIR="$temp_root/uv-cache"

uv build --out-dir "$temp_root/dist"
uv venv --python "$(command -v python)" "$temp_root/venv"
uv pip install \
  --python "$temp_root/venv/bin/python" \
  "pyspark==$spark_version"

wheel_files=("$temp_root"/dist/*.whl)
if [[ ${#wheel_files[@]} -ne 1 || ! -f "${wheel_files[0]}" ]]; then
  printf 'Expected one wheel in %s/dist\n' "$temp_root" >&2
  exit 1
fi
uv pip install \
  --python "$temp_root/venv/bin/python" \
  --no-deps \
  "${wheel_files[0]}"

export PYSPARK_PYTHON="$temp_root/venv/bin/python"
export PYSPARK_DRIVER_PYTHON="$temp_root/venv/bin/python"
export SPARK_LOCAL_IP=127.0.0.1
cd "$temp_root"
"$temp_root/venv/bin/python" "$repo_root/scripts/check_installed_wheel.py"
