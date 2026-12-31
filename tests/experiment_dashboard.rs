// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

//! The experiments dashboard's summary and compare endpoints on a fixture whose expected
//! values were computed by hand (ENG-55112 log.md, DECISION 2026-12-30T17:30:45Z).

#![cfg(all(feature = "duckdb-engine", feature = "dashboard", unix))]

#[path = "support/process.rs"]
mod process;

use process::Spurdb;
use serde_json::{json, Value};

const T1: &str = "11111111111111111111111111111111";
const S1: &str = "1111111111111111";
const T2: &str = "22222222222222222222222222222222";
const T3: &str = "33333333333333333333333333333333";
const TE1: &str = "eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee";
const T0_MS: u64 = 1_770_768_000_000;

type Group = (
    &'static str,
    &'static str,
    &'static str,
    Option<&'static str>,
    Option<&'static str>,
);
const G1: Group = (
    "correctness",
    "NUMERIC",
    "EVALUATOR",
    Some("judge"),
    Some("v1"),
);
const G2: Group = (
    "correctness",
    "NUMERIC",
    "EVALUATOR",
    Some("judge"),
    Some("v2"),
);
const G3: Group = ("helpful", "BOOLEAN", "HUMAN", Some("alice"), None);
const G4: Group = ("helpful", "BOOLEAN", "HUMAN", Some("bob"), None);
const G5: Group = ("tone", "CATEGORICAL", "HUMAN", None, None);

async fn ok(db: &Spurdb, method: &str, path: &str, body: Option<Value>) -> Value {
    let (status, reply) = db.call(method, path, body).await;
    assert_eq!(status, 200, "{method} {path}: {reply}");
    reply
}

async fn get_ok(db: &Spurdb, path: &str) -> Value {
    let (status, reply) = db.get(path).await;
    assert_eq!(status, 200, "{path}: {reply}");
    reply
}

fn enc(s: &str) -> String {
    s.bytes()
        .map(|b| match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                (b as char).to_string()
            }
            _ => format!("%{b:02X}"),
        })
        .collect()
}

fn close(got: &Value, want: f64, what: &str) {
    let g = got
        .as_f64()
        .unwrap_or_else(|| panic!("{what}: want {want}, got {got}"));
    assert!((g - want).abs() < 1e-9, "{what}: want {want}, got {g}");
}

/// JSON equality with numbers within 1e-9: DuckDB's parallel `avg` can differ in the last bit.
fn same(a: &Value, b: &Value) -> bool {
    match (a, b) {
        (Value::Number(x), Value::Number(y)) => {
            (x.as_f64().unwrap() - y.as_f64().unwrap()).abs() < 1e-9
        }
        (Value::Array(x), Value::Array(y)) => {
            x.len() == y.len() && x.iter().zip(y).all(|(x, y)| same(x, y))
        }
        (Value::Object(x), Value::Object(y)) => {
            x.len() == y.len() && x.iter().all(|(k, v)| y.get(k).is_some_and(|w| same(v, w)))
        }
        _ => a == b,
    }
}

fn field<'a>(v: &'a Value, key: &str) -> Option<&'a str> {
    v.get(key).and_then(Value::as_str)
}

/// The one group in `groups` with this key; an absent field matches a null or missing one.
fn group(groups: &Value, g: Group) -> &Value {
    let (name, vt, source, ev, ver) = g;
    let found: Vec<&Value> = groups
        .as_array()
        .unwrap_or_else(|| panic!("groups: {groups}"))
        .iter()
        .filter(|x| {
            field(x, "name") == Some(name)
                && field(x, "value_type") == Some(vt)
                && field(x, "source") == Some(source)
                && field(x, "evaluator_name") == ev
                && field(x, "evaluator_version") == ver
        })
        .collect();
    assert_eq!(found.len(), 1, "{g:?} in {groups}");
    found[0]
}

fn gid(summary: &Value, g: Group) -> String {
    group(&summary["groups"], g)["group_id"]
        .as_str()
        .unwrap()
        .to_string()
}

fn coverage(g: &Value) -> (i64, i64, i64) {
    (
        g["scored"].as_i64().unwrap(),
        g["missing"].as_i64().unwrap(),
        g["conflicting"].as_i64().unwrap(),
    )
}

fn span(trace: &str, id: &str, from_ms: u64, to_ms: u64, attrs: Vec<Value>) -> Value {
    json!({
        "traceId": trace,
        "spanId": id,
        "name": "step",
        "startTimeUnixNano": ((T0_MS + from_ms) * 1_000_000).to_string(),
        "endTimeUnixNano": ((T0_MS + to_ms) * 1_000_000).to_string(),
        "attributes": attrs,
    })
}

fn usage(model: &str, input: i64, output: i64) -> Vec<Value> {
    vec![
        json!({ "key": "gen_ai.request.model", "value": { "stringValue": model } }),
        json!({ "key": "gen_ai.usage.input_tokens", "value": { "intValue": input.to_string() } }),
        json!({ "key": "gen_ai.usage.output_tokens", "value": { "intValue": output.to_string() } }),
    ]
}

async fn post_spans(db: &Spurdb, spans: Vec<Value>) {
    let body = json!({ "resourceSpans": [{ "scopeSpans": [{ "spans": spans }] }] });
    let resp = db
        .http
        .post(format!("{}/v1/traces", db.writer))
        .header("content-type", "application/json")
        .body(body.to_string())
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
}

fn run(id: &str, version: i64) -> Value {
    json!({
        "run_id": id,
        "name": id,
        "dataset_id": "d",
        "dataset_version": version,
        "configuration": { "model": id },
        "status": "RUNNING",
    })
}

fn result(item: &str, attempt: i64, status: &str) -> Value {
    let mut r = json!({ "item_id": item, "attempt": attempt, "status": status });
    let o = r.as_object_mut().unwrap();
    match status {
        "SUCCEEDED" => o.insert("actual_output".into(), json!(format!("{item}{attempt}"))),
        "FAILED" => o.insert("error".into(), json!({ "type": "timeout" })),
        "SKIPPED" => o.insert("skip_reason".into(), json!("no tool")),
        _ => None,
    };
    r
}

fn timed(mut r: Value, ms: u64) -> Value {
    let at = |off: u64| {
        chrono::DateTime::from_timestamp_millis((T0_MS + off) as i64)
            .unwrap()
            .to_rfc3339()
    };
    r["started_at"] = json!(at(0));
    r["finished_at"] = json!(at(ms));
    r
}

/// Writes results, returning each result's id by `item_id:attempt`.
async fn results(
    db: &Spurdb,
    run: &str,
    rs: Vec<Value>,
) -> std::collections::HashMap<String, String> {
    let keys: Vec<String> = rs
        .iter()
        .map(|r| format!("{}:{}", r["item_id"].as_str().unwrap(), r["attempt"]))
        .collect();
    let path = format!("/api/v1/experiments/runs/{run}/results");
    let wrote = ok(db, "POST", &path, Some(json!({ "results": rs }))).await;
    keys.into_iter()
        .zip(wrote["results"].as_array().unwrap())
        .map(|(k, r)| (k, r["result_id"].as_str().unwrap().to_string()))
        .collect()
}

fn score(id: &str, g: Group, value: Value, subject: &str) -> Value {
    let (name, vt, source, ev, ver) = g;
    let mut s = json!({
        "score_id": id,
        "name": name,
        "value_type": vt,
        "source": source,
        "subject_type": "EXPERIMENT_RESULT",
        "subject_id": subject,
    });
    let key = match vt {
        "NUMERIC" => "numeric_value",
        "BOOLEAN" => "boolean_value",
        _ => "categorical_value",
    };
    s[key] = value;
    if let Some(ev) = ev {
        s["evaluator_name"] = json!(ev);
    }
    if let Some(ver) = ver {
        s["evaluator_version"] = json!(ver);
    }
    s
}

fn with_trace(mut s: Value, trace: &str) -> Value {
    s["trace_id"] = json!(trace);
    s
}

/// The fixture of the DECISION named at the top of this file.
async fn fixture() -> Spurdb {
    let db = Spurdb::start("experiment_dashboard").await;
    ok(
        &db,
        "POST",
        "/api/v1/datasets",
        Some(json!({ "dataset_id": "d", "name": "golden" })),
    )
    .await;
    let items: Vec<Value> = ["a", "b", "c", "d", "e"]
        .iter()
        .map(|i| json!({ "item_id": i, "input": format!("q-{i}") }))
        .collect();
    ok(
        &db,
        "POST",
        "/api/v1/datasets/d/items",
        Some(json!({ "items": items })),
    )
    .await;
    ok(&db, "POST", "/api/v1/datasets/d/versions", None).await;
    ok(
        &db,
        "PATCH",
        "/api/v1/datasets/d/items/a",
        Some(json!({ "if_revision": 1, "input": "q-a v2", "status": "active" })),
    )
    .await;
    ok(&db, "POST", "/api/v1/datasets/d/versions", None).await;
    for (id, version) in [
        ("base", 1),
        ("cand", 1),
        ("cand2", 1),
        ("fresh", 1),
        ("other", 2),
    ] {
        ok(
            &db,
            "POST",
            "/api/v1/experiments/runs",
            Some(run(id, version)),
        )
        .await;
    }

    let mut a2 = timed(result("a", 2, "SUCCEEDED"), 2500);
    a2["trace_id"] = json!(T1);
    a2["span_id"] = json!(S1);
    let mut b1 = timed(result("b", 1, "SUCCEEDED"), 1500);
    b1["trace_id"] = json!(T2);
    let base = results(
        &db,
        "base",
        vec![
            result("a", 1, "FAILED"),
            a2,
            b1,
            result("c", 1, "SUCCEEDED"),
            result("d", 1, "FAILED"),
            result("e", 1, "SKIPPED"),
        ],
    )
    .await;
    ok(
        &db,
        "PATCH",
        "/api/v1/experiments/runs/base",
        Some(json!({ "if_revision": 1, "name": "base", "status": "COMPLETED" })),
    )
    .await;
    let mut ca = result("a", 1, "SUCCEEDED");
    ca["trace_id"] = json!(T3);
    let cand = results(
        &db,
        "cand",
        vec![
            ca,
            result("b", 1, "SUCCEEDED"),
            result("c", 1, "FAILED"),
            result("d", 1, "RUNNING"),
        ],
    )
    .await;
    let cand2 = results(&db, "cand2", vec![result("a", 1, "SUCCEEDED")]).await;

    let mut t2_cost = vec![json!({
        "key": "trace.observation.cost_details",
        "value": { "stringValue": r#"{"total":0.01}"# },
    })];
    t2_cost.push(json!({ "key": "gen_ai.request.model", "value": { "stringValue": "gpt-4o" } }));
    post_spans(
        &db,
        vec![
            span(T1, S1, 1000, 2900, usage("gpt-4o", 1000, 100)),
            span(T1, "1111111111111112", 500, 3000, vec![]),
            span(T2, "2222222222222221", 0, 4000, t2_cost),
            span(T2, "2222222222222222", 1000, 6000, vec![]),
            span(
                T3,
                "3333333333333331",
                0,
                1200,
                usage("mystery-model-x", 10, 10),
            ),
            span(TE1, "eeeeeeeeeeeeeee1", 0, 700, usage("gpt-4o", 200, 50)),
        ],
    )
    .await;

    let (ba1, ba2, bb, bc, bd) = (
        &base["a:1"],
        &base["a:2"],
        &base["b:1"],
        &base["c:1"],
        &base["d:1"],
    );
    let scores = vec![
        score("g1-base-a1", G1, json!(1.0), ba1),
        with_trace(score("g1-base-a2", G1, json!(0.8), ba2), TE1),
        with_trace(score("g1-base-b", G1, json!(0.1), bb), T2),
        score("g1-base-c", G1, json!(0.3), bc),
        score("g1-base-d", G1, json!(0.9), bd),
        score("g1-cand-a", G1, json!(0.9), &cand["a:1"]),
        score("g1-cand-b", G1, json!(0.6), &cand["b:1"]),
        score("g1-cand2-a", G1, json!(0.5), &cand2["a:1"]),
        score("g2-base-a", G2, json!(0.2), ba2),
        score("g2-base-b1", G2, json!(0.5), bb),
        score("g2-base-b2", G2, json!(0.7), bb),
        score("g3-base-a", G3, json!(true), ba2),
        score("g3-base-b", G3, json!(false), bb),
        score("g3-base-c", G3, json!(true), bc),
        score("g3-cand-a", G3, json!(true), &cand["a:1"]),
        score("g3-cand-b", G3, json!(true), &cand["b:1"]),
        score("g4-base-a", G4, json!(false), ba2),
        score("g5-base-a1", G5, json!("formal"), ba2),
        score("g5-base-a2", G5, json!("casual"), ba2),
        score("g5-base-b", G5, json!("formal"), bb),
        score("g5-base-c", G5, json!("formal"), bc),
        json!({
            "score_id": "run-overall",
            "name": "overall",
            "value_type": "NUMERIC",
            "numeric_value": 0.77,
            "source": "EVALUATOR",
            "subject_type": "EXPERIMENT_RUN",
            "subject_id": "base",
        }),
    ];
    ok(
        &db,
        "POST",
        "/api/v1/scores",
        Some(json!({ "scores": scores })),
    )
    .await;
    let mut patched = with_trace(score("g1-base-b", G1, json!(0.4), bb), T2);
    patched.as_object_mut().unwrap().remove("score_id");
    patched["if_revision"] = json!(1);
    ok(&db, "PATCH", "/api/v1/scores/g1-base-b", Some(patched)).await;
    ok(&db, "DELETE", "/api/v1/scores/g1-base-d", None).await;

    db.eventually("SELECT count(*) FROM scores", &["21"]).await;
    db.eventually(
        "SELECT numeric_value FROM scores WHERE score_id = 'g1-base-b'",
        &["0.4"],
    )
    .await;
    db.eventually("SELECT count(*) FROM traces_latest", &["6"])
        .await;
    db.eventually(
        "SELECT run_id, members, succeeded, failed, skipped, running, missing \
         FROM experiment_run_counts ORDER BY run_id",
        &[
            "base|5|3|1|1|0|0",
            "cand|5|2|1|0|1|1",
            "cand2|5|1|0|0|0|4",
            "fresh|5|0|0|0|0|5",
            "other|5|0|0|0|0|5",
        ],
    )
    .await;
    db
}

fn counts(v: &Value) -> [i64; 6] {
    [
        "members",
        "succeeded",
        "failed",
        "skipped",
        "running",
        "missing",
    ]
    .map(|k| v[k].as_i64().unwrap_or_else(|| panic!("{k}: {v}")))
}

fn metric_none(m: &Value, what: &str) {
    assert_eq!(m["n"], 0, "{what}: {m}");
    for k in ["mean", "median", "total"] {
        if let Some(v) = m.get(k) {
            assert!(v.is_null(), "{what}.{k} must be null, not 0: {m}");
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn summary_compare_and_list_follow_the_selection_rules() {
    let db = fixture().await;

    // Run summary: counts, coverage, per-group aggregates, the five metrics.
    let base = get_ok(&db, "/api/v1/experiments/runs/base/summary").await;
    assert_eq!(counts(&base["counts"]), [5, 3, 1, 1, 0, 0], "{base}");
    assert_eq!(base["groups"].as_array().unwrap().len(), 5, "{base}");

    let g1 = group(&base["groups"], G1);
    assert_eq!(
        coverage(g1),
        (3, 2, 0),
        "G1: attempt 1, the delete and the old revision stay out: {g1}"
    );
    assert_eq!(g1["policy"], "exclude", "{g1}");
    close(&g1["mean"], 0.5, "G1 mean");
    close(&g1["median"], 0.4, "G1 median");

    let g2 = group(&base["groups"], G2);
    assert_eq!(
        coverage(g2),
        (1, 3, 1),
        "G2: two judgments on b conflict: {g2}"
    );
    close(&g2["mean"], 0.2, "G2 mean");

    let g3 = group(&base["groups"], G3);
    assert_eq!(coverage(g3), (3, 2, 0), "{g3}");
    close(&g3["true_rate"], 2.0 / 3.0, "G3 true_rate");
    let g4 = group(&base["groups"], G4);
    assert_eq!(
        coverage(g4),
        (1, 4, 0),
        "a second reviewer is its own group: {g4}"
    );
    close(&g4["true_rate"], 0.0, "G4 true_rate");

    let g5 = group(&base["groups"], G5);
    assert_eq!(coverage(g5), (2, 2, 1), "{g5}");
    let labels = g5["labels"].as_array().unwrap();
    assert_eq!(labels.len(), 1, "casual is only in the conflict: {g5}");
    assert_eq!(
        (&labels[0]["label"], &labels[0]["count"]),
        (&json!("formal"), &json!(2)),
        "{g5}"
    );
    close(&labels[0]["proportion"], 1.0, "G5 formal proportion");

    let run_scores = base["run_scores"].as_array().unwrap();
    assert_eq!(run_scores.len(), 1, "{base}");
    assert_eq!(run_scores[0]["score_id"], "run-overall", "{base}");

    let m = &base["metrics"];
    for k in [
        "task_duration",
        "application_latency",
        "evaluator_duration",
        "application_cost",
        "evaluator_cost",
    ] {
        assert!(m[k]["source"].is_string(), "{k} carries its source: {m}");
    }
    assert_eq!(m["task_duration"]["n"], 2, "{m}");
    close(&m["task_duration"]["mean"], 2000.0, "task mean");
    close(&m["task_duration"]["median"], 2000.0, "task median");
    assert_eq!(m["application_latency"]["n"], 2, "{m}");
    close(
        &m["application_latency"]["mean"],
        3950.0,
        "app latency: a's span (1900), b's trace extent (6000)",
    );
    assert_eq!(
        m["evaluator_duration"]["n"], 1,
        "b's score trace is the app trace: {m}"
    );
    close(
        &m["evaluator_duration"]["mean"],
        700.0,
        "evaluator duration",
    );
    assert_eq!(m["application_cost"]["n"], 2, "{m}");
    close(&m["application_cost"]["total"], 0.0135, "app cost");
    assert_eq!(m["application_cost"]["estimated"], true, "{m}");
    assert_eq!(m["evaluator_cost"]["n"], 1, "{m}");
    close(&m["evaluator_cost"]["total"], 0.001, "evaluator cost");

    // A partial run: missing cost and missing durations are null, never 0.
    let cand = get_ok(&db, "/api/v1/experiments/runs/cand/summary").await;
    assert_eq!(counts(&cand["counts"]), [5, 2, 1, 0, 1, 1], "{cand}");
    let c1 = group(&cand["groups"], G1);
    assert_eq!(coverage(c1), (2, 3, 0), "{c1}");
    close(&c1["mean"], 0.75, "cand G1 mean");
    close(&group(&cand["groups"], G3)["true_rate"], 1.0, "cand G3");
    let cm = &cand["metrics"];
    assert!(
        cm["application_cost"]["total"].is_null(),
        "unpriced is not 0: {cm}"
    );
    assert_eq!(cm["application_cost"]["partial"], true, "{cm}");
    metric_none(&cm["task_duration"], "cand task_duration");

    // An empty run.
    let fresh = get_ok(&db, "/api/v1/experiments/runs/fresh/summary").await;
    assert_eq!(counts(&fresh["counts"]), [5, 0, 0, 0, 0, 5], "{fresh}");
    assert_eq!(fresh["groups"], json!([]), "{fresh}");
    for (k, v) in fresh["metrics"].as_object().unwrap() {
        metric_none(v, k);
    }
    assert_eq!(db.get("/api/v1/experiments/runs/nope/summary").await.0, 404);

    // Multiple-judgment policies: named per group, echoed, validated against the type.
    let (id1, id2, id5) = (gid(&base, G1), gid(&base, G2), gid(&base, G5));
    let summary = |q: String| format!("/api/v1/experiments/runs/base/summary?{q}");
    let mean = get_ok(
        &db,
        &summary(format!("multi={}", enc(&format!("{id2}:mean")))),
    )
    .await;
    let g2m = group(&mean["groups"], G2);
    assert_eq!(
        (coverage(g2m), &g2m["policy"]),
        ((2, 3, 0), &json!("mean")),
        "{g2m}"
    );
    close(&g2m["mean"], 0.4, "G2 mean under mean");
    close(&g2m["median"], 0.4, "G2 median under mean");
    assert_eq!(group(&mean["groups"], G1)["policy"], "exclude", "{mean}");
    let max = get_ok(
        &db,
        &summary(format!("multi={}", enc(&format!("{id2}:max")))),
    )
    .await;
    close(
        &group(&max["groups"], G2)["mean"],
        0.45,
        "G2 mean under max",
    );
    for (q, names) in [
        (format!("{id5}:mean"), ["tone", "exclude"]),
        (format!("{id1}:any"), ["correctness", "median"]),
        ("no-such-group:mean".to_string(), ["no-such-group", "group"]),
    ] {
        let (status, reply) = db.get(&summary(format!("multi={}", enc(&q)))).await;
        assert_eq!(status, 400, "{q}: {reply}");
        for n in names {
            assert!(reply.to_string().contains(n), "{q}: names {n}: {reply}");
        }
    }

    // Compare: per-run aggregates equal each run's summary; paired deltas apart.
    let dir = enc(&format!("{id1}:higher"));
    let cmp = get_ok(
        &db,
        &format!("/api/v1/experiments/compare?baseline=base&candidate=cand&candidate=cand2&direction={dir}"),
    )
    .await;
    assert_eq!(
        (&cmp["dataset_id"], &cmp["dataset_version"]),
        (&json!("d"), &json!(1)),
        "{cmp}"
    );
    let runs = cmp["runs"].as_array().unwrap();
    let roles: Vec<(&str, &str)> = runs
        .iter()
        .map(|r| (r["run_id"].as_str().unwrap(), r["role"].as_str().unwrap()))
        .collect();
    assert_eq!(
        roles,
        [
            ("base", "baseline"),
            ("cand", "candidate"),
            ("cand2", "candidate")
        ]
    );
    for r in runs {
        let id = r["run_id"].as_str().unwrap();
        let alone = get_ok(&db, &format!("/api/v1/experiments/runs/{id}/summary")).await;
        for k in ["counts", "groups", "metrics"] {
            assert!(
                same(&r[k], &alone[k]),
                "{id}.{k}: compare and summary select the same rows: {} vs {}",
                r[k],
                alone[k]
            );
        }
    }
    let paired = |cand: &str| -> Value {
        cmp["paired"]
            .as_array()
            .unwrap()
            .iter()
            .find(|p| p["candidate"] == cand)
            .unwrap_or_else(|| panic!("{cand}: {cmp}"))["groups"]
            .clone()
    };
    let p = paired("cand");
    let p1 = group(&p, G1);
    assert_eq!(p1["n_paired"], 2, "{p1}");
    close(&p1["delta_mean"], 0.15, "G1 delta mean");
    close(&p1["delta_median"], 0.15, "G1 delta median");
    assert_eq!(
        (&p1["direction"], &p1["improved"], &p1["regressed"]),
        (&json!("higher"), &json!(2), &json!(0)),
        "{p1}"
    );
    let p3 = group(&p, G3);
    assert_eq!(
        (
            &p3["n_paired"],
            &p3["improved"],
            &p3["regressed"],
            &p3["unchanged"]
        ),
        (&json!(2), &json!(1), &json!(0), &json!(1)),
        "{p3}"
    );
    for g in [G2, G5] {
        let pg = group(&p, g);
        assert_eq!(pg["n_paired"], 0, "{pg}");
        assert!(
            pg["delta_mean"].is_null(),
            "no pairs is no delta, not 0: {pg}"
        );
    }
    let p2 = paired("cand2");
    let q1 = group(&p2, G1);
    assert_eq!(
        (&q1["n_paired"], &q1["regressed"]),
        (&json!(1), &json!(1)),
        "{q1}"
    );
    close(&q1["delta_mean"], -0.3, "cand2 G1 delta");

    let neutral = get_ok(
        &db,
        "/api/v1/experiments/compare?baseline=base&candidate=cand",
    )
    .await;
    let n1 = group(&neutral["paired"][0]["groups"], G1);
    assert!(
        n1["direction"].is_null() && n1["improved"].is_null(),
        "no direction, no label: {n1}"
    );

    // Examples aligned on the item, with each run's selected attempt.
    let ex =
        |q: &str| format!("/api/v1/experiments/compare/examples?baseline=base&candidate=cand{q}");
    let rows = get_ok(&db, &ex("")).await["rows"].clone();
    let statuses: Vec<(String, String, String)> = rows
        .as_array()
        .unwrap()
        .iter()
        .map(|r| {
            (
                r["item_id"].as_str().unwrap().to_string(),
                r["runs"]["base"]["status"].as_str().unwrap().to_string(),
                r["runs"]["cand"]["status"].as_str().unwrap().to_string(),
            )
        })
        .collect();
    let want = [
        ("a", "SUCCEEDED", "SUCCEEDED"),
        ("b", "SUCCEEDED", "SUCCEEDED"),
        ("c", "SUCCEEDED", "FAILED"),
        ("d", "FAILED", "RUNNING"),
        ("e", "SKIPPED", "MISSING"),
    ]
    .map(|(a, b, c)| (a.to_string(), b.to_string(), c.to_string()));
    assert_eq!(statuses, want, "{rows}");
    // One run alone: the run page lists its members through the same selection.
    let alone =
        get_ok(&db, "/api/v1/experiments/compare/examples?baseline=cand").await["rows"].clone();
    let alone: Vec<(String, String)> = alone
        .as_array()
        .unwrap()
        .iter()
        .map(|r| {
            (
                r["item_id"].as_str().unwrap().to_string(),
                r["runs"]["cand"]["status"].as_str().unwrap().to_string(),
            )
        })
        .collect();
    let want_alone: Vec<(String, String)> =
        want.iter().map(|w| (w.0.clone(), w.2.clone())).collect();
    assert_eq!(alone, want_alone);
    assert_eq!(
        db.get("/api/v1/experiments/compare?baseline=base").await.0,
        400,
        "aggregates still need a candidate"
    );
    assert_eq!(
        db.get(
            "/api/v1/experiments/compare/examples?baseline=base&status_change=failed_to_succeeded"
        )
        .await
        .0,
        400,
        "filters compare against one candidate"
    );
    assert_eq!(rows[0]["runs"]["base"]["attempt"], 2, "{rows}");
    assert_eq!(
        rows[0]["runs"]["base"]["attempts"], 2,
        "earlier attempts are counted: {rows}"
    );
    let b_scores = rows[1]["runs"]["base"]["scores"].as_array().unwrap();
    let g2b: Vec<f64> = b_scores
        .iter()
        .filter(|s| s["evaluator_version"] == "v2")
        .map(|s| s["numeric_value"].as_f64().unwrap())
        .collect();
    assert_eq!(g2b.len(), 2, "every judgment is shown: {b_scores:?}");

    let items = |v: Value| -> Vec<String> {
        v["rows"]
            .as_array()
            .unwrap()
            .iter()
            .map(|r| r["item_id"].as_str().unwrap().to_string())
            .collect()
    };
    let id3 = gid(&base, G3);
    assert_eq!(
        items(get_ok(&db, &ex(&format!("&improved={}", enc(&id3)))).await),
        ["b"]
    );
    assert_eq!(
        items(get_ok(&db, &ex("&status_change=succeeded_to_failed")).await),
        ["c"]
    );
    // Each run's own status, MISSING included, and on a run alone.
    for (q, want) in [
        ("&candidate_status=FAILED", vec!["c"]),
        ("&candidate_status=MISSING", vec!["e"]),
        ("&baseline_status=FAILED", vec!["d"]),
        (
            "&baseline_status=FAILED&candidate_status=RUNNING",
            vec!["d"],
        ),
        (
            "&baseline_status=SUCCEEDED&candidate_status=SUCCEEDED",
            vec!["a", "b"],
        ),
    ] {
        assert_eq!(items(get_ok(&db, &ex(q)).await), want, "{q}");
    }
    let run_page = "/api/v1/experiments/compare/examples?baseline=cand&baseline_status=MISSING";
    assert_eq!(items(get_ok(&db, run_page).await), ["e"]);
    for bad in [
        ex("&candidate_status=PENDING"),
        "/api/v1/experiments/compare/examples?baseline=base&candidate_status=FAILED".into(),
        ex("&candidate=cand2&baseline_status=FAILED"),
    ] {
        assert_eq!(db.get(&bad).await.0, 400, "{bad}");
    }
    // Value ranges on a NUMERIC group's policy-resolved value, bounds inclusive, missing never inside.
    let id1 = enc(&gid(&base, G1));
    let id2 = enc(&gid(&base, G2));
    for (q, want) in [
        (format!("&candidate_max={id1}:0.7"), vec!["b"]),
        (format!("&candidate_min={id1}:0.7"), vec!["a"]),
        (
            format!("&baseline_min={id1}:0.4&baseline_max={id1}:0.85"),
            vec!["a", "b"],
        ),
        (format!("&baseline_max={id1}:1"), vec!["a", "b", "c"]),
        (format!("&baseline_max={id1}:0.4"), vec!["b", "c"]),
        (format!("&baseline_min={id2}:0"), vec!["a"]),
        (
            format!("&baseline_min={id2}:0&multi={id2}:mean"),
            vec!["a", "b"],
        ),
        (
            format!("&candidate_min={id1}:0.5&candidate_status=SUCCEEDED&baseline_max={id1}:0.5"),
            vec!["b"],
        ),
    ] {
        assert_eq!(items(get_ok(&db, &ex(&q)).await), want, "{q}");
    }
    for bad in [
        ex(&format!("&candidate_min={}:0.5", enc(&id3))),
        ex(&format!("&candidate_min={id1}:high")),
    ] {
        assert_eq!(db.get(&bad).await.0, 400, "{bad}");
    }
    let twice = ex(&format!("&improved={0}&improved={0}", enc(&id3)));
    assert_eq!(db.get(&twice).await.0, 400, "a repeated filter is refused");
    let mut paged = Vec::new();
    let mut cursor: Option<String> = None;
    for _ in 0..10 {
        let url = match &cursor {
            Some(c) => ex(&format!("&limit=2&cursor={}", enc(c))),
            None => ex("&limit=2"),
        };
        let page = get_ok(&db, &url).await;
        assert!(page["rows"].as_array().unwrap().len() <= 2, "{page}");
        paged.extend(items(page.clone()));
        match page["next_cursor"].as_str() {
            Some(c) => cursor = Some(c.to_string()),
            None => break,
        }
    }
    assert_eq!(paged, ["a", "b", "c", "d", "e"]);

    // Different inputs are never compared.
    let (status, reply) = db
        .get("/api/v1/experiments/compare?baseline=base&candidate=other")
        .await;
    assert_eq!(status, 422, "{reply}");
    assert_eq!(
        reply["runs"],
        json!([
            { "run_id": "base", "dataset_id": "d", "dataset_version": 1 },
            { "run_id": "other", "dataset_id": "d", "dataset_version": 2 },
        ]),
        "{reply}"
    );
    assert_eq!(
        db.get("/api/v1/experiments/compare?baseline=base&candidate=nope")
            .await
            .0,
        404
    );

    // The run list: filters, and each row's counts are the detail's counts.
    let list = get_ok(&db, "/api/v1/experiments/runs?dataset_version=1&limit=50").await;
    let listed: Vec<&str> = list["rows"]
        .as_array()
        .unwrap()
        .iter()
        .map(|r| r["run_id"].as_str().unwrap())
        .collect();
    assert_eq!(listed, ["base", "cand", "cand2", "fresh"], "{list}");
    for r in list["rows"].as_array().unwrap() {
        let id = r["run_id"].as_str().unwrap();
        let detail = get_ok(&db, &format!("/api/v1/experiments/runs/{id}")).await;
        assert_eq!(r["counts"], detail["counts"], "{id}");
    }
    let future = get_ok(
        &db,
        "/api/v1/experiments/runs?created_from=2100-01-01T00:00:00Z",
    )
    .await;
    assert_eq!(future["rows"], json!([]), "{future}");
}
