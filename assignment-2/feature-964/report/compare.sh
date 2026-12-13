#!/usr/bin/env bash
# Run the two pinned owner and HTTP matrices in clean detached worktrees (WSL2/Linux).
set -euo pipefail

BASE=98bda8b366dcb99a4c3b11445e6615674d2ded0d
CANDIDATE=fd72ba7b81897e521529a3b7c4fd7555fc892d89
BRANCH=assignment-2-feature-964-lesson23
REMOTE=${REMOTE:-https://github.com/gonggang1983/compassLocal.git}
HERE=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd -P)
FEATURE=$(dirname -- "$HERE")
WORK_ROOT=${WORK_ROOT:-${TMPDIR:-/tmp}}
mkdir -p -- "$WORK_ROOT"
ROOT=$(mktemp -d "$(cd -- "$WORK_ROOT" && pwd -P)/compass-feature-964.XXXXXXXX")
RAW=$ROOT/results
HTTP=$ROOT/http
mkdir -- "$RAW" "$HTTP"
printf 'Run directory (retained): %s\n' "$ROOT"

for command in git docker uv node; do command -v "$command" >/dev/null; done
docker info >/dev/null
node -e 'if (typeof Object.groupBy !== "function") process.exit(1)'
git clone --no-checkout --branch "$BRANCH" -- "$REMOTE" "$ROOT/compass"
for revision in "$BASE" "$CANDIDATE"; do
  if ! git -C "$ROOT/compass" cat-file -e "$revision^{commit}"; then
    git -C "$ROOT/compass" fetch origin "$revision"
  fi
done
git -C "$ROOT/compass" worktree add --detach "$ROOT/baseline" "$BASE"
git -C "$ROOT/compass" worktree add --detach "$ROOT/candidate" "$CANDIDATE"
for file in compare_http.py probe_host.py runtime_e2e.py runtime_e2e_env.py runtime_e2e_host.py; do
  cp -- "$FEATURE/http/$file" "$HTTP/$file"
done

export UV_PROJECT_ENVIRONMENT="$ROOT/venv"
(cd -- "$ROOT/baseline" && uv sync --locked --package compass-agent)
PY=$UV_PROJECT_ENVIRONMENT/bin/python
export PYTHONUTF8=1 PYTHONDONTWRITEBYTECODE=1 LITELLM_LOCAL_MODEL_COST_MAP=True

# The generated password is private to one disposable loopback-only container.
PG_PASSWORD=$("$PY" -c 'import secrets; print(secrets.token_hex(24))')
PG_ID=$(docker run --rm -d -e POSTGRES_DB=owner_eval -e "POSTGRES_PASSWORD=$PG_PASSWORD" \
  --tmpfs /var/lib/postgresql/data -p 127.0.0.1::5432 \
  pgvector/pgvector:pg17@sha256:feb68f4f15446397d8cac7f4fe48fe4586de83160d1fc48b46283312d1a33966)
cleanup_pg() {
  if [[ -n ${PG_ID:-} ]]; then docker stop "$PG_ID" >/dev/null; fi
}
trap cleanup_pg EXIT
pg_ready=0
for ((n=0; n<60; n++)); do
  if docker exec "$PG_ID" pg_isready -h 127.0.0.1 -U postgres -d owner_eval >/dev/null; then
    pg_ready=1
    break
  fi
  sleep 1
done
[[ $pg_ready == 1 ]] || { printf 'PostgreSQL never became ready\n' >&2; exit 1; }
PG_PORT=$(docker port "$PG_ID" 5432/tcp)
[[ $PG_PORT =~ ^127\.0\.0\.1:[0-9]+$ ]] || { printf 'Expected loopback PostgreSQL binding\n' >&2; exit 1; }
export COMPASS_OWNER_EVAL_DSN="postgresql+psycopg://postgres:$PG_PASSWORD@$PG_PORT/owner_eval"
base_rc=0
candidate_rc=0
"$PY" -B "$FEATURE/eval/owner_lifecycle.py" --source "$ROOT/baseline" --revision "$BASE" \
  --label baseline --repeat 5 --output "$RAW/baseline.json" || base_rc=$?
"$PY" -B "$FEATURE/eval/owner_lifecycle.py" --source "$ROOT/candidate" --revision "$CANDIDATE" \
  --label candidate --repeat 5 --strict --output "$RAW/candidate.json" || candidate_rc=$?
printf '{"baseline":%s,"candidate":%s}\n' "$base_rc" "$candidate_rc" > "$RAW/owner-exit.json"
cleanup_pg
PG_ID=
unset COMPASS_OWNER_EVAL_DSN PG_PASSWORD

http_failed=0
mkdir -p -- "$HTTP/results"
for version in baseline candidate; do
  label=original
  if [[ $version == candidate ]]; then label=minimal; fi
  for fault in terminate heartbeat-sql; do
    rc=0
    (
      cd -- "$ROOT/$version"
      export PYTHONPATH="$PWD/apps/agent/src:$PWD"
      "$PY" "$HTTP/compare_http.py" --label "$label" --fault "$fault" \
        --out "$HTTP/results/$version-$fault"
    ) || rc=$?
    printf 'HTTP %s/%s exit=%s\n' "$version" "$fault" "$rc"
    if [[ $rc != 0 && ! ( $version == baseline && $rc == 2 ) ]]; then http_failed=1; fi
  done
done

node "$HERE/publish.mjs" --owner "$RAW" --http "$HTTP/results" --out "$ROOT/report" --require-http
printf 'Published sanitized results: %s/report\n' "$ROOT"
exit "$http_failed"
