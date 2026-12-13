#!/usr/bin/env bash
# Reproduce the nine existing Workflow failures on both fixed versions.
set -euo pipefail
base_dir=$HOME/workspace/compass-hw2-964
out=$1
mkdir -p "$out"
for label in baseline candidate; do
  tree="$base_dir/baseline"
  sha=98bda8b366dcb99a4c3b11445e6615674d2ded0d
  if [[ $label == candidate ]]; then
    tree="$base_dir/review-1797166062"
    sha=fd72ba7b81897e521529a3b7c4fd7555fc892d89
  fi
  [[ $(git -C "$tree" rev-parse HEAD) == "$sha" && -z $(git -C "$tree" status --porcelain --untracked-files=no) ]]
  cd "$tree/apps/agent"
  export PYTHONDONTWRITEBYTECODE=1 LITELLM_LOCAL_MODEL_COST_MAP=True
  cmd=(python -m pytest -q --tb=line tests/test_dynamic_workflow.py tests/test_execution_trace.py tests/test_workflow_runner.py)
  printf '%q ' "${cmd[@]}" > "$out/$label.command"; printf '\n' >> "$out/$label.command"
  { git rev-parse HEAD; "$tree/.venv/bin/python" --version; node --version; sha256sum ../../uv.lock ../../pnpm-lock.yaml; } > "$out/$label.environment"
  rc=0
  "$tree/.venv/bin/${cmd[0]}" "${cmd[@]:1}" > "$out/$label.log" 2>&1 || rc=$?
  printf '%s\n' "$rc" > "$out/$label.exit"
  printf '%s workflow exit=%s\n' "$label" "$rc"
done
