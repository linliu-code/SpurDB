#!/usr/bin/env bash
# Copyright 2026 Onehouse, Inc.
# SPDX-License-Identifier: Apache-2.0

# The experiments e2e stack: `spurdb start-server` on fresh Iceberg storage, seeded through
# the writer, serving until killed. Playwright waits for the "seeded" line. Needs curl and jq.
set -euo pipefail
here="$(cd "$(dirname "$0")" && pwd)"
dash="${SPURDB_E2E_EXP_ADDR:-127.0.0.1:4174}"
base="${SPURDB_E2E_EXP_PORT_BASE:-24410}"
dir="$(mktemp -d "${TMPDIR:-/tmp}/spurdb-e2e-exp.XXXXXX")"
writer="127.0.0.1:$base"
health=("$writer" "127.0.0.1:$((base + 2))" "127.0.0.1:$((base + 3))")
export SPURDB_WRITER_HOST="$writer" SPURDB_QUERY_HOST="127.0.0.1:$((base + 1))" \
  SPURDB_QUERY_METRICS_HOST="${health[1]}" SPURDB_DASHBOARD_HOST="$dash" \
  SPURDB_DASHBOARD_METRICS_ADDR="${health[2]}" SPURDB_GRPC_ADDR="127.0.0.1:$((base + 4))" \
  SPURDB_QUERY_CACHE_DIR="$dir/cache" SPURDB_ICEBERG_COMMIT_INTERVAL_MS=0 \
  SPURDB_QUERY_CATALOG_PRE_FETCH_MS=0
unset SPURDB_TABLE_FORMAT SPURDB_TRACE_TABLE_NAME
cd "$here/../.."
# Same features as CI's "compile the e2e stack" step, so this only links and runs there.
cargo run -q --no-default-features --features dashboard,duckdb-engine --bin spurdb -- \
  start-server --storage-path "$dir/iceberg" > "$dir/server.log" 2>&1 &
pid=$!
trap 'kill $pid 2>/dev/null; wait $pid 2>/dev/null; rm -rf "$dir"' EXIT
trap 'exit 143' INT TERM
fail() { echo "experiments-stack: $1" >&2; tail -50 "$dir/server.log" >&2; exit 1; }
boot_s="${SPURDB_E2E_BOOT_S:-900}"
for h in "${health[@]}"; do
  for ((i = 0; ; i++)); do
    kill -0 $pid 2>/dev/null || fail "spurdb exited"
    curl -sf "http://$h/health" >/dev/null && break
    ((i < boot_s * 5)) || fail "no /health on $h"
    sleep 0.2
  done
done
SPURDB_URL="http://$writer" SEED_OUT="$dir" bash "$here/seed-experiments.sh" >&2
# Scores are written last; both runs' accuracy counts mean every eval write is readable. Traces
# are another table, so the task and evaluator traces the spec opens are checked too.
traced() { curl -sf "http://$dash/api/traces/$(printf '%032x' "$1")" >/dev/null; }
scored() { curl -sf "http://$dash/api/v1/experiments/runs/$1/summary" |
  jq -e --argjson n "$2" '.groups[] | select(.name == "accuracy") | .scored == $n' >/dev/null; }
for ((i = 0; ; i++)); do
  scored baseline 3 && scored candidate 2 && traced 1 && traced 2 && traced 9 && break
  ((i < 300)) || fail "seed not visible on the dashboard"
  sleep 0.2
done
echo "spurdb-experiments e2e: http://$dash seeded"
wait $pid
