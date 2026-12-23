#!/usr/bin/env bash
# Copyright 2026 Onehouse, Inc.
# SPDX-License-Identifier: Apache-2.0

# Agent-write lineage end to end against a local Spark; scenarios in README.md.
#
#   SPARK_HOME=/path/to/spark-3.4 bash scripts/spark/e2e/run.sh [--real-trace]
set -uo pipefail

REAL=${1:-}
case $REAL in ""|--real-trace) ;; *) echo "usage: run.sh [--real-trace]" >&2; exit 2 ;; esac
HERE=$(cd "$(dirname "$0")" && pwd)
PORT=${E2E_PORT:-14318}
READ_PORT=$((PORT + 1))
DASH_PORT=$((PORT + 2))
fail() { echo "FAIL: $*" >&2; echo "logs: $W" >&2; exit 1; }
need() { command -v "$1" >/dev/null || { echo "missing $1: $2" >&2; exit 2; }; }
[ -x "${SPARK_HOME:-}/bin/spark-submit" ] || { echo "set SPARK_HOME to a Spark 3.4 install" >&2; exit 2; }
need java "a JDK 11 or 17 (Spark 3.4)"; need cargo "https://rustup.rs"; need curl "your package manager"
need uv "https://docs.astral.sh/uv/"; need python3 "your package manager"
[ "$REAL" = --real-trace ] && need claude "Claude Code"
ROOT=$(git -C "$HERE" rev-parse --show-toplevel)
W=$(cd "$(mktemp -d "${TMPDIR:-/tmp}/spurdb-lineage-e2e.XXXX")" && pwd -P)
echo "logs: $W"
export E2E_WAREHOUSE="$W/wh"
# Exported here: macOS drops DYLD_LIBRARY_PATH from the environment of /bin/bash and /usr/bin/env.
[ -n "${E2E_LIB_DIR:-}" ] && export DYLD_LIBRARY_PATH="$E2E_LIB_DIR" LD_LIBRARY_PATH="$E2E_LIB_DIR"
SERVER=
trap '[ -n "$SERVER" ] && kill "$SERVER" 2>/dev/null' EXIT

cd "$ROOT"
cargo build -q --no-default-features --features "${E2E_READ_FEATURES:-duckdb-bundled},dashboard,grpc" --bin spurdb || fail "build"
SPURDB=$(cargo metadata --format-version 1 --no-deps | python3 -c 'import json,sys;print(json.load(sys.stdin)["target_directory"])')/debug/spurdb
cd "$W"
curl -s -o /dev/null "http://127.0.0.1:$PORT/health" && fail "port $PORT is already in use"
SPURDB_WRITER_HOST="127.0.0.1:$PORT" SPURDB_QUERY_HOST="127.0.0.1:$READ_PORT" \
  SPURDB_DASHBOARD_HOST="127.0.0.1:$DASH_PORT" SPURDB_GRPC_ADDR=off SPURDB_TELEMETRY=off \
  "$SPURDB" start-server --storage-path "$W/store" > server.log 2>&1 &
SERVER=$!
for _ in $(seq 1 100); do curl -fs -o /dev/null "http://127.0.0.1:$PORT/health" && break; sleep 0.2; done
curl -fs -o /dev/null "http://127.0.0.1:$PORT/health" && kill -0 "$SERVER" 2>/dev/null || fail "server never came up"

spark() { PATH="$HERE/bin:$PATH" spark-submit "$@"; }
q() { uv run -q --python 3.12 --with adbc-driver-flightsql --with pyarrow python -I "$HERE/query.py" "grpc://127.0.0.1:$READ_PORT" "$1" 2>>query.log; }
rows() {
  local r; r=$(spark "$HERE/jobs.py" rows 2>>rows.log | sed -n 's/^ROWS //p' | python3 -c 'import json,sys; print(sorted(json.load(sys.stdin)["rows"]))')
  [ -n "$r" ] || fail "could not read the table's rows (rows.log)"; echo "$r"
}
# The launcher is found on PATH, the way an agent's shell would find it.
agent() { SPURDB_LINEAGE_URL="http://127.0.0.1:$PORT" PATH="$HERE/bin:$PATH" "$SPURDB" run -- spark-submit "$HERE/jobs.py" agent >> agent.log 2>&1 || fail "spurdb run"; }
plan() {  # trace, app count to wait for -> table, app ids, reported snapshot ids, since
  local r
  for _ in $(seq 1 60); do
    r=$(q "SELECT catalog || '.' || table_name AS t, spark_app_ids AS apps, reported_snapshot_ids AS snaps, agent_started_at AS since FROM agent_write_reverts WHERE trace_id = '$1' AND table_name = 'db.orders'")
    [ -n "$r" ] && [ "$(echo "$r" | python3 -c 'import json,sys; print(len(json.loads(sys.stdin.readline())["apps"]))')" -ge "$2" ] && break
    r=; sleep 2
  done
  [ -n "$r" ] || fail "agent_write_reverts never showed $2 application(s) for trace $1 (query.log)"
  echo "$r" | python3 -c 'import json,sys; r=json.loads(sys.stdin.readline()); print(r["t"], ",".join(r["apps"]), ",".join(r["snaps"]), r["since"].replace(" ", "T"))'
}
revert() { spark "${revert_script:-$HERE/../revert_agent_writes.py}" --table "$1" --app-ids "$2" --snapshots "$3" --since "$4" ${5:-} 2>>revert.log | grep '^{'; }
pass=0

# The agent's tool call, as Claude Code exports it: a root carrying the session, and the tool span.
TRACE=$(python3 -c 'import secrets; print(secrets.token_hex(16))'); TOOL=$(python3 -c 'import secrets; print(secrets.token_hex(8))')
export TRACEPARENT="00-$TRACE-$TOOL-01"
now=$(($(date +%s) * 1000000000))
curl -fs -o /dev/null -H 'content-type: application/json' "http://127.0.0.1:$PORT/v1/traces" -d "{\"resourceSpans\":[{\"scopeSpans\":[{\"spans\":[
 {\"traceId\":\"$TRACE\",\"spanId\":\"aaaaaaaaaaaaaaaa\",\"name\":\"claude_code.interaction\",\"startTimeUnixNano\":\"$now\",\"endTimeUnixNano\":\"$now\",\"attributes\":[{\"key\":\"session.id\",\"value\":{\"stringValue\":\"e2e-session\"}}]},
 {\"traceId\":\"$TRACE\",\"spanId\":\"$TOOL\",\"parentSpanId\":\"aaaaaaaaaaaaaaaa\",\"name\":\"claude_code.tool\",\"startTimeUnixNano\":\"$now\",\"endTimeUnixNano\":\"$now\"}]}]}]}" || fail "agent spans"

echo "== A: the revert restores exactly the rows before the agent"
spark "$HERE/jobs.py" baseline > baseline.log 2>&1 || fail "baseline"
BEFORE=$(rows) || exit 1; agent
read -r T APPS SNAPS SINCE < <(plan "$TRACE" 1); [ -n "$T" ] || fail "no revert plan"
q "SELECT session_id, job, reported_snapshot_id FROM agent_writes WHERE trace_id = '$TRACE' ORDER BY committed_at"
OUT=$(revert "$T" "$APPS" "$SNAPS" "$SINCE" --apply); echo "$OUT"
[ "$(rows)" = "$BEFORE" ] && [[ "$OUT" == *'"status": "reverted"'* ]] && { echo "A PASS"; pass=$((pass+1)); } || echo "A FAIL"

echo "== B: a later commit by someone else makes it refuse"
agent; spark "$HERE/jobs.py" foreign > foreign.log 2>&1
PRE=$(rows) || exit 1; read -r T APPS SNAPS SINCE < <(plan "$TRACE" 2); [ -n "$T" ] || fail "no revert plan"
OUT=$(revert "$T" "$APPS" "$SNAPS" "$SINCE" --apply); echo "$OUT"
[ "$(rows)" = "$PRE" ] && [[ "$OUT" == *'"status": "refused"'* ]] && [[ "$OUT" == *"is not the agent's"* ]] && { echo "B PASS"; pass=$((pass+1)); } || echo "B FAIL"

echo "== C: agent commits interleaved with someone else's make it refuse"
agent; PRE=$(rows) || exit 1; read -r T APPS SNAPS SINCE < <(plan "$TRACE" 3); [ -n "$T" ] || fail "no revert plan"
OUT=$(revert "$T" "$APPS" "$SNAPS" "$SINCE" --apply); echo "$OUT"
[ "$(rows)" = "$PRE" ] && [[ "$OUT" == *'"status": "refused"'* ]] && [[ "$OUT" == *"the agent also committed"* ]] && { echo "C PASS"; pass=$((pass+1)); } || echo "C FAIL"

echo "== M: a commit between the script's read and its swap makes it refuse"
spark "$HERE/jobs.py" baseline > baseline.log 2>&1; agent
PRE=$(rows) || exit 1; read -r T APPS SNAPS SINCE < <(plan "$TRACE" 4); [ -n "$T" ] || fail "no revert plan"
OUT=$(revert_script="$HERE/midrevert.py" revert "$T" "$APPS" "$SNAPS" "$SINCE" --apply); echo "$OUT" | cut -c1-300
WANT=$(python3 -c "import ast; print(sorted(ast.literal_eval('$PRE') + [[777, 7.0]]))")
[ "$(rows)" = "$WANT" ] && [[ "$OUT" == *'"status": "refused"'* ]] && [[ "$OUT" == *CommitFailedException* ]] \
  && { echo "M PASS"; pass=$((pass+1)); } || echo "M FAIL"
want=4

if [ "$REAL" = --real-trace ]; then
  want=5
  echo "== D: a real Claude Code session's trace carries its session to agent_writes"
  spark "$HERE/jobs.py" baseline > baseline.log 2>&1
  cat > otel.json <<JSON
{"env": {"CLAUDE_CODE_ENABLE_TELEMETRY": "1", "OTEL_TRACES_EXPORTER": "otlp", "OTEL_EXPORTER_OTLP_TRACES_PROTOCOL": "http/protobuf", "OTEL_EXPORTER_OTLP_TRACES_ENDPOINT": "http://127.0.0.1:$PORT/v1/traces", "OTEL_LOG_USER_PROMPTS": "0"}}
JSON
  printf '#!/usr/bin/env bash\nexport DYLD_LIBRARY_PATH=%q LD_LIBRARY_PATH=%q\necho "TRACEPARENT=$TRACEPARENT" > %q/agent.env\nSPURDB_LINEAGE_URL=http://127.0.0.1:%s PATH=%q:$PATH %q run -- spark-submit %q agent >> %q/agent.log 2>&1\n' \
    "${DYLD_LIBRARY_PATH:-}" "${LD_LIBRARY_PATH:-}" "$W" "$PORT" "$HERE/bin" "$SPURDB" "$HERE/jobs.py" "$W" > agent-step.sh; chmod +x agent-step.sh
  # A parent session's API settings and trace context must not leak into the nested one.
  ( unset TRACEPARENT CLAUDE_CODE_SESSION_ID CLAUDECODE; [ -n "${E2E_UNSET_BASE_URL:-}" ] && unset ANTHROPIC_BASE_URL
    exec claude -p --strict-mcp-config --settings "$W/otel.json" --output-format json --allowedTools "Bash(./agent-step.sh)" \
    --model haiku "Run exactly this bash command once and reply with only its last output line: ./agent-step.sh" \
    < /dev/null > claude.json 2> claude.err )
  SID=$(python3 -c 'import json; print(json.load(open("claude.json"))["session_id"])' 2>/dev/null)
  RT=$(sed -n 's/^TRACEPARENT=00-\([0-9a-f]*\)-.*/\1/p' agent.env 2>/dev/null)
  sleep 15
  q "SELECT session_id, job, reported_snapshot_id FROM agent_writes WHERE trace_id = '$RT' ORDER BY committed_at" | tee writes.out
  N=$(wc -l < writes.out | tr -d ' '); M=$(grep -c "\"session_id\": \"$SID\"" writes.out)
  [ -n "$RT" ] && [ -n "$SID" ] && [ "$N" -gt 0 ] && [ "$N" = "$M" ] && { echo "D PASS ($M rows, session $SID)"; pass=$((pass+1)); } || echo "D FAIL (see claude.json)"
fi

echo "$pass of $want passed; logs in $W"
[ "$pass" = "$want" ] || exit 1
