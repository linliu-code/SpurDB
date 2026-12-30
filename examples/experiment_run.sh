#!/usr/bin/env bash
# Copyright 2026 Onehouse, Inc.
# SPDX-License-Identifier: Apache-2.0

# Compares two configurations on one dataset version: publish a version, run each
# configuration over it, record per-example results, finalize, score one result, and
# print the SQL that compares the runs. Needs curl and jq; SPURDB_URL is the writer.
set -euo pipefail

url="${SPURDB_URL:-http://localhost:4318}"

call() { # method path [json body]
  curl -sS --fail-with-body -X "$1" "$url$2" -H 'content-type: application/json' ${3:+-d "$3"}
}

call POST /api/v1/datasets '{"dataset_id":"example","name":"arithmetic"}' >/dev/null
call POST /api/v1/datasets/example/items '{"items":[
  {"item_id":"q1","input":"2+2","expected_output":"4"},
  {"item_id":"q2","input":"3*3","expected_output":"9"},
  {"item_id":"q3","input":"10/0"}]}' >/dev/null
version=$(call POST /api/v1/datasets/example/versions | jq -r .version)

run() { # run_id name model
  call POST /api/v1/experiments/runs "$(jq -nc --arg id "$1" --arg name "$2" --arg model "$3" \
    --argjson v "$version" \
    '{run_id:$id,name:$name,dataset_id:"example",dataset_version:$v,
      configuration:{model:$model},status:"RUNNING"}')" >/dev/null
}
run example-baseline baseline small
run example-candidate candidate large

# A client run_id and the derived result ids make every call here safe to retry.
call POST /api/v1/experiments/runs/example-baseline/results '{"results":[
  {"item_id":"q1","attempt":1,"status":"SUCCEEDED","actual_output":"4"},
  {"item_id":"q2","attempt":1,"status":"SUCCEEDED","actual_output":"9"},
  {"item_id":"q3","attempt":1,"status":"FAILED","error":{"type":"ZeroDivisionError"}}]}' >/dev/null
# q1 is re-executed as attempt 2; the counts judge each example by its highest attempt.
scored=$(call POST /api/v1/experiments/runs/example-candidate/results '{"results":[
  {"item_id":"q1","attempt":1,"status":"FAILED","error":{"type":"timeout"}},
  {"item_id":"q1","attempt":2,"status":"SUCCEEDED","actual_output":"4"},
  {"item_id":"q2","attempt":1,"status":"SUCCEEDED","actual_output":"9"},
  {"item_id":"q3","attempt":1,"status":"SKIPPED","skip_reason":"division by zero"}]}' |
  jq -r '.results[] | select(.item_id == "q1" and .attempt == 2) | .result_id')

for id in example-baseline example-candidate; do
  call PATCH "/api/v1/experiments/runs/$id" \
    "{\"if_revision\":1,\"name\":\"${id#example-}\",\"status\":\"COMPLETED\"}" >/dev/null
done

call POST /api/v1/scores "$(jq -nc --arg id "$scored" \
  '{scores:[{score_id:"example-exact-match",name:"exact_match",value_type:"BOOLEAN",boolean_value:true,
    subject_type:"EXPERIMENT_RESULT",subject_id:$id,source:"EVALUATOR"}]}')" >/dev/null

cat <<'SQL'
-- Compare the runs over Flight SQL:
SELECT r.name, r.configuration, c.members, c.succeeded, c.failed, c.skipped, c.missing
FROM experiment_runs r JOIN experiment_run_counts c ON c.run_id = r.run_id
WHERE r.dataset_id = 'example' ORDER BY r.name;
SQL
