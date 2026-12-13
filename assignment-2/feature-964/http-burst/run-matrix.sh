#!/usr/bin/env bash
set -euo pipefail
# Runs against the already checked-out pinned WSL trees; each cell creates its own containers.
root=${1:?worktree parent}
here=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
out=${2:-"$here/results"}
mkdir -p "$out/private"
for n in 1 2 3; do
  for label in baseline candidate; do
    tree="$root/$label"
    if [[ $label == candidate ]]; then tree="$root/review-1797166062"; fi
    for fault in terminate heartbeat-sql; do
      dir="$out/round-$n/$label-$fault"
      [[ ! -e "$dir" && ! -e "$out/private/round-$n-$label-$fault.exit" ]] || { echo "refusing to overwrite $dir"; exit 1; }
      rc=0
      (
        cd "$tree"
        export PYTHONUTF8=1 PYTHONDONTWRITEBYTECODE=1 LITELLM_LOCAL_MODEL_COST_MAP=True
        export PYTHONPATH="$PWD/apps/agent/src:$PWD"
        "$tree/.venv/bin/python" "$here/burst_http.py" --label "$label" --fault "$fault" --out "$dir"
      ) > "$out/private/round-$n-$label-$fault.stdout" 2>&1 || rc=$?
      printf '%s\n' "$rc" > "$out/private/round-$n-$label-$fault.exit"
      printf 'round=%s label=%s fault=%s exit=%s\n' "$n" "$label" "$fault" "$rc"
    done
  done
done
