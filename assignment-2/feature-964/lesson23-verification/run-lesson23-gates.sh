#!/usr/bin/env bash
# Usage: run-lesson23-gates.sh CLEAN_FD72BA7_CHECKOUT NEW_OUTPUT_DIR
set -euo pipefail
repo=$(realpath "$1")
out=$(realpath -m "$2")
commit=fd72ba7b81897e521529a3b7c4fd7555fc892d89
[[ $(git -C "$repo" rev-parse HEAD) == "$commit" ]]
[[ -z $(git -C "$repo" status --porcelain) ]]
[[ ! -e "$out" && ! -e "$repo/.venv" ]]
mkdir -p "$out"
cd "$repo"
# Python is isolated per worktree. Install the frozen Node dependencies for the Workflow runner.
export UV_PROJECT_ENVIRONMENT="$repo/.venv" PYTHONDONTWRITEBYTECODE=1 LITELLM_LOCAL_MODEL_COST_MAP=True
{ git rev-parse HEAD; git hash-object apps/agent/src/compass_agent/runtime/durable_service.py; sha256sum uv.lock pnpm-lock.yaml; node --version; pnpm --version; uv --version; docker version --format '{{.Server.Version}}'; } > "$out/environment.log"
run() {
  local name=$1; shift
  local rc=0
  printf '%q ' "$@" > "$out/$name.command"; printf '\n' >> "$out/$name.command"
  "$@" > "$out/$name.log" 2>&1 || rc=$?
  printf '%s\n' "$rc" > "$out/$name.exit"
  printf '%s: exit %s\n' "$name" "$rc"
  return 0
}
run python-lock uv sync --locked --package compass-agent --group dev
[[ $(<"$out/python-lock.exit") == 0 ]]
run node-lock pnpm --filter @compass/agent --filter './apps/agent/workflow-runner' install --frozen-lockfile
# Full pytest may be run even if Node setup failed; report the setup separately.
export PATH="$repo/.venv/bin:$PATH"
cd "$repo/apps/agent"
run lint ruff check .
run format ruff format --check .
run typecheck pyright --project ../../pyproject.toml src tests
read -ra args <<< "$(node -p 'require("./package.json").scripts.test')"
run agent-test python -m pytest -q --tb=short "${args[@]:4}"
cd "$repo"
export PYTHONPATH="$repo/apps/agent/tests/replica_e2e"
export COMPASS_ACCEPTANCE_RESULTS="$out/private-e2e"
run replica-e2e python -m pytest -q --tb=short apps/agent/tests/replica_e2e/runtime_e2e.py
run postgres-faults python - "$out" <<'PY'
from contextlib import ExitStack
from pathlib import Path
import os
import sys

import pytest
from runtime_e2e_env import IsolatedRuntime

out = Path(sys.argv[1]) / 'private-pg'
out.mkdir()
with ExitStack() as stack:
    runtime = IsolatedRuntime(stack, out)
    os.environ.update(
        AGENT_TEST_ADMIN_URL=runtime.environment['AGENT_PROVISION_DATABASE_URL'],
        AGENT_TEST_DATABASE_URL=runtime.environment['DATABASE_URL'],
        AGENT_TEST_MIGRATION_DATABASE_URL=runtime.environment['AGENT_MIGRATION_DATABASE_URL'],
    )
    # No model service/secrets inherited from user .env.
    for k, v in runtime.environment.items():
        if k.startswith('COMPASS_'):
            os.environ[k] = v
    raise SystemExit(pytest.main(['-q', '--tb=short', 'apps/agent/tests/test_durable_runtime_faults.py']))
PY
failed=0
for f in "$out"/*.exit; do
  rc=$(<"$f")
  printf '%s=%s\n' "$(basename "$f" .exit)" "$rc"
  if [[ $rc != 0 ]]; then failed=1; fi
done
[[ -z $(git status --porcelain) ]]
exit "$failed"
