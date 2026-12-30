#!/usr/bin/env bash
# Copyright 2026 Onehouse, Inc.
# SPDX-License-Identifier: Apache-2.0

# Writes the experiments e2e data through the writer API: dataset qa v1/v2, runs baseline,
# candidate (v1) and other (v2), every result status, a retried example, three score types,
# two tone judgments on one example and an evaluator score with its own trace.
set -euo pipefail
url="${SPURDB_URL:?writer URL}"
S="${SEED_OUT:?scratch dir}"
call() { local out; out=$(curl -sS -w '\n%{http_code}' -X "$1" "$url$2" -H 'content-type: application/json' ${3:+-d "$3"}); local code=${out##*$'\n'}; out=${out%$'\n'*}; if [ "$code" -ge 300 ]; then echo "$1 $2 -> $code $out" >&2; return 1; fi; echo "$out"; }
now_ns=$(( $(date +%s) * 1000000000 ))
ns() { echo $(( now_ns - $1 * 1000000 )); }   # ms before now
call POST /api/v1/datasets '{"dataset_id":"qa","name":"qa set"}' >/dev/null
call POST /api/v1/datasets/qa/items '{"items":[
 {"item_id":"q1","input":{"q":"capital of France"},"expected_output":"Paris"},
 {"item_id":"q2","input":{"q":"2+2"},"expected_output":"4"},
 {"item_id":"q3","input":{"q":"largest planet"},"expected_output":"Jupiter"},
 {"item_id":"q4","input":{"q":"10/0"}},
 {"item_id":"q5","input":{"q":"color of sky"},"expected_output":"blue"}]}' >/dev/null
v1=$(call POST /api/v1/datasets/qa/versions | jq -r .version)
call POST /api/v1/datasets/qa/items '{"items":[{"item_id":"q6","input":{"q":"new"}}]}' >/dev/null
v2=$(call POST /api/v1/datasets/qa/versions | jq -r .version)
run() { call POST /api/v1/experiments/runs "$(jq -nc --arg id "$1" --arg m "$2" --argjson v "$3" \
  '{run_id:$id,name:$id,dataset_id:"qa",dataset_version:$v,configuration:{model:$m,temperature:0},status:"RUNNING"}')" >/dev/null; }
run baseline small "$v1"; run candidate large "$v1"; run other small "$v2"
tid() { printf '%032x' "$1"; }
sid() { printf '%016x' "$1"; }
span() { # trace span parent name from_ms_ago to_ms_ago model in out
  jq -nc --arg t "$(tid $1)" --arg s "$(sid $2)" --arg p "$3" --arg n "$4" --arg st "$(ns $5)" --arg en "$(ns $6)" \
   --arg m "$7" --arg i "$8" --arg o "$9" \
   '{traceId:$t,spanId:$s,name:$n,startTimeUnixNano:$st,endTimeUnixNano:$en,attributes:([
     {key:"gen_ai.request.model",value:{stringValue:$m}},
     {key:"gen_ai.usage.input_tokens",value:{intValue:$i}},
     {key:"gen_ai.usage.output_tokens",value:{intValue:$o}}])} + (if $p=="" then {} else {parentSpanId:$p} end)'; }
spans=$(jq -sc . <(span 1 11 "" task 60000 58000 gpt-4o 800 40) <(span 1 12 "$(sid 11)" llm 59900 58100 gpt-4o 800 40) \
  <(span 2 21 "" task 50000 47000 gpt-4o 900 60) <(span 3 31 "" task 40000 39000 gpt-4o-mini 500 20) \
  <(span 9 91 "" judge 30000 29500 gpt-4o 300 10))
call POST /v1/traces "{\"resourceSpans\":[{\"scopeSpans\":[{\"spans\":$spans}]}]}" >/dev/null
iso() { local t=$(( $(date +%s) - $1 )); date -u -d "@$t" +%Y-%m-%dT%H:%M:%SZ 2>/dev/null || date -u -r "$t" +%Y-%m-%dT%H:%M:%SZ; }  # GNU, then BSD
call POST /api/v1/experiments/runs/baseline/results "$(jq -nc --arg t1 "$(tid 1)" --arg s1 "$(sid 12)" --arg a "$(iso 60)" --arg b "$(iso 58)" '{results:[
 {item_id:"q1",attempt:1,status:"FAILED",error:{type:"timeout"}},
 {item_id:"q1",attempt:2,status:"SUCCEEDED",actual_output:"Paris",trace_id:$t1,span_id:$s1,started_at:$a,finished_at:$b},
 {item_id:"q2",attempt:1,status:"SUCCEEDED",actual_output:"4"},
 {item_id:"q3",attempt:1,status:"SUCCEEDED",actual_output:"Saturn"},
 {item_id:"q4",attempt:1,status:"FAILED",error:{type:"ZeroDivisionError"}},
 {item_id:"q5",attempt:1,status:"SKIPPED",skip_reason:"no tool"}]}')" > $S/base-results.json
call POST /api/v1/experiments/runs/candidate/results "$(jq -nc --arg t2 "$(tid 2)" --arg t3 "$(tid 3)" '{results:[
 {item_id:"q1",attempt:1,status:"SUCCEEDED",actual_output:"Paris",trace_id:$t2},
 {item_id:"q2",attempt:1,status:"FAILED",error:{type:"timeout"}},
 {item_id:"q3",attempt:1,status:"SUCCEEDED",actual_output:"Jupiter",trace_id:$t3},
 {item_id:"q4",attempt:1,status:"RUNNING"}]}')" > $S/cand-results.json
call PATCH /api/v1/experiments/runs/baseline '{"if_revision":1,"name":"baseline","status":"COMPLETED"}' >/dev/null
rid() { jq -r --arg i "$2" --argjson a "$3" '.results[] | select(.item_id==$i and .attempt==$a) | .result_id' "$1"; }
b1=$(rid $S/base-results.json q1 2); b2=$(rid $S/base-results.json q2 1); b3=$(rid $S/base-results.json q3 1)
c1=$(rid $S/cand-results.json q1 1); c3=$(rid $S/cand-results.json q3 1)
sc() { jq -nc --arg id "$1" --arg n "$2" --arg vt "$3" --argjson v "$4" --arg s "$5" --arg src "$6" \
  '{score_id:$id,name:$n,value_type:$vt,subject_type:"EXPERIMENT_RESULT",subject_id:$s,source:$src,evaluator_name:"judge",evaluator_version:"1"}
   + (if $vt=="NUMERIC" then {numeric_value:$v} elif $vt=="BOOLEAN" then {boolean_value:$v} else {categorical_value:$v} end)'; }
scores=$(jq -sc . <(sc b1a accuracy NUMERIC 1.0 $b1 EVALUATOR) <(sc b2a accuracy NUMERIC 0.9 $b2 EVALUATOR) <(sc b3a accuracy NUMERIC 0.2 $b3 EVALUATOR) \
  <(sc c1a accuracy NUMERIC 0.8 $c1 EVALUATOR) <(sc c3a accuracy NUMERIC 0.9 $c3 EVALUATOR) \
  <(sc b1e exact BOOLEAN true $b1 EVALUATOR) <(sc b3e exact BOOLEAN false $b3 EVALUATOR) <(sc c1e exact BOOLEAN true $c1 EVALUATOR) <(sc c3e exact BOOLEAN true $c3 EVALUATOR) \
  <(sc b1t tone CATEGORICAL '"formal"' $b1 HUMAN) <(sc b1t2 tone CATEGORICAL '"casual"' $b1 HUMAN) <(sc c1t tone CATEGORICAL '"formal"' $c1 HUMAN) \
  | jq -c --arg t9 "$(tid 9)" 'map(if .score_id=="c1a" then .+{trace_id:$t9, explanation:"close but verbose"} else . end)')
call POST /api/v1/scores "{\"scores\":$scores}" >/dev/null
echo seeded v1=$v1 v2=$v2 b1=$b1 c1=$c1
