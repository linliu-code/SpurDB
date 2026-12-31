// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

//! Experiment runs and results over HTTP, read back over SQL and the GETs from one
//! `spurdb` process (design §11, E2).

#![cfg(all(feature = "duckdb-engine", feature = "dashboard", unix))]

#[path = "support/process.rs"]
mod process;

use process::Spurdb;
use serde_json::{json, Map, Value};
use spurdb::dashboard::json::rows_capped;

const TRACE: &str = "6bf92f3577b34da6a3ce929d0e0e4738";
const SPAN: &str = "d1b2c3d4e5f60718";
const RUN_JSON: &[&str] = &["configuration", "metadata", "error"];
const RESULT_JSON: &[&str] = &[
    "actual_output",
    "error",
    "metadata",
    "input",
    "expected_output",
];

async fn ok(db: &Spurdb, method: &str, path: &str, body: Option<Value>) -> Value {
    let (status, reply) = db.call(method, path, body).await;
    assert_eq!(status, 200, "{method} {path}: {reply}");
    reply
}

async fn refused(db: &Spurdb, path: &str, body: Value, want: u16, why: &str) -> Value {
    let method = if path.contains("/results") || path.ends_with("/runs") {
        "POST"
    } else {
        "PATCH"
    };
    let (status, reply) = db.call(method, path, Some(body)).await;
    assert_eq!(status, want, "{why}: {reply}");
    reply
}

fn run(id: &str, model: &str, status: &str) -> Value {
    json!({
        "run_id": id,
        "name": id,
        "dataset_id": "d",
        "dataset_version": 1,
        "configuration": { "model": model },
        "status": status,
    })
}

fn result(item: &str, attempt: i64, status: &str) -> Value {
    let mut r = json!({ "item_id": item, "attempt": attempt, "status": status });
    let extra = match status {
        "SUCCEEDED" => json!({ "actual_output": { "answer": format!("{item}{attempt}") } }),
        "FAILED" => json!({ "error": { "type": "timeout" } }),
        "SKIPPED" => json!({ "skip_reason": "no tool" }),
        _ => json!({}),
    };
    r.as_object_mut()
        .unwrap()
        .extend(extra.as_object().unwrap().clone());
    r
}

fn batch(results: Vec<Value>) -> Option<Value> {
    Some(json!({ "results": results }))
}

/// Every page of a GET list, `limit` rows at a time.
async fn all_pages(db: &Spurdb, path: &str, limit: usize) -> Vec<Value> {
    let sep = if path.contains('?') { '&' } else { '?' };
    let mut out = Vec::new();
    let mut cursor: Option<String> = None;
    for _ in 0..100 {
        let url = match &cursor {
            Some(c) => format!("{path}{sep}limit={limit}&cursor={c}"),
            None => format!("{path}{sep}limit={limit}"),
        };
        let (status, page) = db.get(&url).await;
        assert_eq!(status, 200, "{url}: {page}");
        let rows = page["rows"].as_array().unwrap();
        assert!(rows.len() <= limit, "{url}: {page}");
        // Run rows carry their counts, which the relation does not; tests/experiment_dashboard.rs checks them.
        out.extend(rows.iter().cloned().map(|mut r| {
            r.as_object_mut().unwrap().remove("counts");
            r
        }));
        match page["next_cursor"].as_str() {
            Some(c) => cursor = Some(c.to_string()),
            None => return out,
        }
    }
    panic!("{path}: no last page after 100 pages");
}

/// The SQL side: JSON text columns parsed, SQL NULL as a missing key, as the GETs reply.
async fn sql_rows(db: &Spurdb, sql: &str, json_cols: &[&str]) -> Vec<Value> {
    let batches = db.read.query(sql).await.unwrap();
    rows_capped(&batches, usize::MAX)
        .into_iter()
        .map(|mut row: Map<String, Value>| {
            for col in json_cols {
                match row.remove(*col) {
                    Some(Value::String(s)) => {
                        row.insert(col.to_string(), serde_json::from_str(&s).unwrap());
                    }
                    Some(Value::Null) | None => {}
                    Some(other) => panic!("{col}: {other}"),
                }
            }
            Value::Object(row)
        })
        .collect()
}

async fn post_span(db: &Spurdb) {
    let span = json!({
        "traceId": TRACE,
        "spanId": SPAN,
        "name": "experiment-example",
        "startTimeUnixNano": "1770767999600000000",
        "endTimeUnixNano": "1770767999900000000",
    });
    let body = json!({ "resourceSpans": [{ "scopeSpans": [{ "spans": [span] }] }] });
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

const COUNTS: &str = "SELECT run_id, members, succeeded, failed, skipped, running, missing \
     FROM experiment_run_counts ORDER BY run_id";

#[tokio::test(flavor = "multi_thread")]
async fn runs_and_results_behave_as_issue_20_asks_and_the_gets_match_sql() {
    let db = Spurdb::start("experiments").await;
    ok(
        &db,
        "POST",
        "/api/v1/datasets",
        Some(json!({ "dataset_id": "d", "name": "golden" })),
    )
    .await;
    let items = json!({ "items": [
        { "item_id": "a", "input": "q1", "expected_output": "e1" },
        { "item_id": "b", "input": "q2" },
        { "item_id": "c", "input": "q3" },
    ] });
    ok(&db, "POST", "/api/v1/datasets/d/items", Some(items)).await;
    ok(&db, "POST", "/api/v1/datasets/d/versions", None).await;

    // Two runs with different configurations on one version; a retried create is one run.
    let base = ok(
        &db,
        "POST",
        "/api/v1/experiments/runs",
        Some(run("base", "m1", "RUNNING")),
    )
    .await;
    let again = ok(
        &db,
        "POST",
        "/api/v1/experiments/runs",
        Some(run("base", "m1", "RUNNING")),
    )
    .await;
    assert_eq!((base["revision"].clone(), again), (json!(1), base.clone()));
    ok(
        &db,
        "POST",
        "/api/v1/experiments/runs",
        Some(run("alt", "m2", "RUNNING")),
    )
    .await;
    ok(
        &db,
        "POST",
        "/api/v1/experiments/runs",
        Some(run("pend", "m3", "PENDING")),
    )
    .await;
    // A version with no members: its run still has a counts row.
    ok(
        &db,
        "POST",
        "/api/v1/datasets",
        Some(json!({ "dataset_id": "e", "name": "empty" })),
    )
    .await;
    ok(&db, "POST", "/api/v1/datasets/e/versions", None).await;
    let mut empty = run("empty", "m1", "RUNNING");
    empty["dataset_id"] = json!("e");
    ok(&db, "POST", "/api/v1/experiments/runs", Some(empty)).await;
    refused(
        &db,
        "/api/v1/experiments/runs",
        run("base", "m9", "RUNNING"),
        409,
        "a run id reused with other content",
    )
    .await;

    // Dataset edits after the runs exist: item a changes, c is deleted, v2 is published.
    ok(
        &db,
        "PATCH",
        "/api/v1/datasets/d/items/a",
        Some(json!({ "if_revision": 1, "input": "q1 v2", "status": "active" })),
    )
    .await;
    ok(
        &db,
        "DELETE",
        "/api/v1/datasets/d/items/c?if_revision=1",
        None,
    )
    .await;
    ok(&db, "POST", "/api/v1/datasets/d/versions", None).await;

    // Success, failure and skip, each with its output or error; a retried batch writes nothing.
    let base_results = "/api/v1/experiments/runs/base/results";
    let first = batch(vec![
        result("a", 1, "SUCCEEDED"),
        result("b", 1, "FAILED"),
        result("c", 1, "SKIPPED"),
    ]);
    let wrote = ok(&db, "POST", base_results, first.clone()).await;
    assert_eq!(ok(&db, "POST", base_results, first).await, wrote);

    // Items and revisions outside the pinned version, and a rewrite of a final attempt.
    refused(
        &db,
        base_results,
        batch(vec![result("z", 1, "SUCCEEDED")]).unwrap(),
        400,
        "not a member",
    )
    .await;
    let mut pinned = result("a", 2, "SUCCEEDED");
    pinned["item_revision"] = json!(2);
    refused(
        &db,
        base_results,
        batch(vec![pinned]).unwrap(),
        400,
        "a revision v1 does not pin",
    )
    .await;
    let mut rewrite = result("a", 1, "SUCCEEDED");
    rewrite["actual_output"] = json!("changed");
    refused(
        &db,
        base_results,
        batch(vec![rewrite]).unwrap(),
        409,
        "a final attempt rewritten",
    )
    .await;

    // Attempts: a failed then succeeded; b still running; c never written.
    let alt_results = "/api/v1/experiments/runs/alt/results";
    let mut traced = result("a", 2, "SUCCEEDED");
    traced["trace_id"] = json!(TRACE);
    traced["span_id"] = json!(SPAN);
    ok(
        &db,
        "POST",
        alt_results,
        batch(vec![
            result("a", 1, "FAILED"),
            traced,
            result("b", 1, "RUNNING"),
        ]),
    )
    .await;

    // Lifecycle: a stale update, an invalid transition, and a finalize with gaps.
    ok(
        &db,
        "PATCH",
        "/api/v1/experiments/runs/alt",
        Some(json!({ "if_revision": 1, "name": "alt", "status": "RUNNING", "description": "m2 run" })),
    )
    .await;
    let stale = refused(
        &db,
        "/api/v1/experiments/runs/alt",
        json!({ "if_revision": 1, "name": "alt", "status": "RUNNING" }),
        409,
        "stale if_revision",
    )
    .await;
    assert_eq!(stale["current_revision"], 2, "{stale}");
    refused(
        &db,
        "/api/v1/experiments/runs/pend",
        json!({ "if_revision": 1, "name": "pend", "status": "COMPLETED" }),
        409,
        "PENDING cannot complete",
    )
    .await;
    let gaps = refused(
        &db,
        "/api/v1/experiments/runs/alt",
        json!({ "if_revision": 2, "name": "alt", "status": "COMPLETED", "description": "m2 run" }),
        409,
        "finalize with a missing and an unfinished example",
    )
    .await;
    assert_eq!(
        (&gaps["missing"], &gaps["unfinished"]),
        (&json!(["c"]), &json!(["b"])),
        "{gaps}"
    );

    // Counts use each member's highest attempt, over the version the run pinned.
    db.eventually(
        COUNTS,
        &[
            "alt|3|1|0|0|1|1",
            "base|3|1|1|1|0|0",
            "empty|0|0|0|0|0|0",
            "pend|3|0|0|0|0|3",
        ],
    )
    .await;
    db.eventually(
        "SELECT input, expected_output FROM experiment_results WHERE run_id = 'base' AND item_id = 'a'",
        &[r#""q1"|"e1""#],
    )
    .await;
    db.eventually(
        "SELECT item_id, actual_output, error, skip_reason FROM experiment_results \
         WHERE run_id = 'base' ORDER BY item_id",
        &[
            r#"a|{"answer":"a1"}|NULL|NULL"#,
            r#"b|NULL|{"type":"timeout"}|NULL"#,
            "c|NULL|NULL|no tool",
        ],
    )
    .await;
    db.eventually(
        "SELECT attempt, status FROM experiment_results WHERE run_id = 'alt' AND item_id = 'a' \
         ORDER BY attempt",
        &["1|FAILED", "2|SUCCEEDED"],
    )
    .await;
    let mut done = result("b", 1, "SUCCEEDED");
    done["if_revision"] = json!(1);
    let updated = ok(&db, "POST", alt_results, batch(vec![done])).await;
    assert_eq!(updated["results"][0]["revision"], 2, "{updated}");
    db.eventually(
        "SELECT revision, status FROM experiment_results WHERE run_id = 'alt' AND item_id = 'b'",
        &["2|SUCCEEDED"],
    )
    .await;
    db.eventually(&format!("{COUNTS} LIMIT 1"), &["alt|3|2|0|0|0|1"])
        .await;

    // Finalize base; then result mutations are refused, and a retry still succeeds.
    ok(
        &db,
        "PATCH",
        "/api/v1/experiments/runs/base",
        Some(json!({ "if_revision": 1, "name": "base", "status": "COMPLETED" })),
    )
    .await;
    refused(
        &db,
        base_results,
        batch(vec![result("c", 2, "SUCCEEDED")]).unwrap(),
        409,
        "a result after COMPLETED",
    )
    .await;
    refused(
        &db,
        "/api/v1/experiments/runs/base",
        json!({ "if_revision": 2, "name": "base", "status": "RUNNING" }),
        409,
        "a terminal run takes no PATCH",
    )
    .await;
    let retried = batch(vec![result("a", 1, "SUCCEEDED")]);
    assert_eq!(
        ok(&db, "POST", base_results, retried).await["results"][0],
        wrote["results"][0]
    );

    // A score on a finalized result leaves the result rows as they were.
    let results_sql = "SELECT result_id, revision, status, CAST(updated_at AS VARCHAR) \
         FROM experiment_results WHERE run_id = 'base' ORDER BY result_id";
    db.eventually(
        "SELECT status FROM experiment_runs WHERE run_id = 'base'",
        &["COMPLETED"],
    )
    .await;
    let before = db.rows(results_sql).await;
    let a1 = wrote["results"][0]["result_id"]
        .as_str()
        .unwrap()
        .to_string();
    ok(
        &db,
        "POST",
        "/api/v1/scores",
        Some(json!({ "scores": [{
            "score_id": "s1",
            "name": "exact",
            "value_type": "NUMERIC",
            "numeric_value": 1.0,
            "subject_type": "EXPERIMENT_RESULT",
            "subject_id": a1,
            "source": "EVALUATOR",
        }] })),
    )
    .await;
    db.eventually(
        &format!("SELECT count(*) FROM scores WHERE subject_id = '{a1}'"),
        &["1"],
    )
    .await;
    assert_eq!(db.rows(results_sql).await, before);

    // A trace written after its result joins to it once visible.
    let joined = "SELECT count(*) FROM experiment_results x JOIN traces_latest t \
         ON t.trace_id = x.trace_id AND t.span_id = x.span_id WHERE x.run_id = 'alt'";
    assert_eq!(db.rows(joined).await, ["0"]);
    post_span(&db).await;
    db.eventually(joined, &["1"]).await;

    // The GETs return the relations' rows, page by page, with their filters.
    assert_eq!(
        all_pages(&db, "/api/v1/experiments/runs", 1).await,
        sql_rows(
            &db,
            "SELECT * FROM experiment_runs ORDER BY run_id",
            RUN_JSON
        )
        .await
    );
    assert_eq!(
        all_pages(
            &db,
            "/api/v1/experiments/runs?status=RUNNING&dataset_id=d",
            1
        )
        .await,
        sql_rows(
            &db,
            "SELECT * FROM experiment_runs WHERE status = 'RUNNING' AND dataset_id = 'd' ORDER BY run_id",
            RUN_JSON
        )
        .await
    );
    for (path, filter) in [
        ("/api/v1/experiments/runs/base/results", "run_id = 'base'"),
        (
            "/api/v1/experiments/runs/alt/results?item_id=a",
            "run_id = 'alt' AND item_id = 'a'",
        ),
        (
            "/api/v1/experiments/runs/alt/results?status=SUCCEEDED",
            "run_id = 'alt' AND status = 'SUCCEEDED'",
        ),
    ] {
        let sql = format!("SELECT * FROM experiment_results WHERE {filter} ORDER BY result_id");
        let want = sql_rows(&db, &sql, RESULT_JSON).await;
        assert!(!want.is_empty(), "{sql}");
        assert_eq!(all_pages(&db, path, 2).await, want, "{path}");
    }
    let (status, got) = db.get("/api/v1/experiments/runs/alt").await;
    assert_eq!(status, 200, "{got}");
    let counts = &sql_rows(
        &db,
        "SELECT members, succeeded, failed, skipped, running, missing \
         FROM experiment_run_counts WHERE run_id = 'alt'",
        &[],
    )
    .await[0];
    assert_eq!(&got["counts"], counts, "{got}");
    assert_eq!(got["configuration"], json!({ "model": "m2" }), "{got}");
    let (status, one) = db.get(&format!("{base_results}/{a1}")).await;
    assert_eq!(status, 200, "{one}");
    assert_eq!(one["input"], json!("q1"), "{one}");
    let (status, empty) = db.get("/api/v1/experiments/runs/empty").await;
    assert_eq!(
        (status, &empty["counts"]["members"]),
        (200, &json!(0)),
        "{empty}"
    );
    for path in [
        "/api/v1/experiments/runs/nope".to_string(),
        "/api/v1/experiments/runs/nope/results".to_string(),
        format!("/api/v1/experiments/runs/alt/results/{a1}"),
    ] {
        assert_eq!(db.get(&path).await.0, 404, "{path}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn the_client_example_runs_against_a_server() {
    let db = Spurdb::start("experiment_example").await;
    let script = concat!(env!("CARGO_MANIFEST_DIR"), "/examples/experiment_run.sh");
    let out = tokio::process::Command::new("bash")
        .arg(script)
        .env("SPURDB_URL", &db.writer)
        .output()
        .await
        .unwrap();
    let text =
        String::from_utf8_lossy(&out.stdout).to_string() + &String::from_utf8_lossy(&out.stderr);
    assert!(out.status.success(), "{text}");
    assert!(text.contains("experiment_run_counts"), "{text}");
    db.eventually(
        "SELECT r.name, c.succeeded, c.failed, c.skipped, c.missing, r.status \
         FROM experiment_runs r JOIN experiment_run_counts c ON c.run_id = r.run_id \
         WHERE r.dataset_id = 'example' ORDER BY r.name",
        &["baseline|2|1|0|0|COMPLETED", "candidate|2|0|1|0|COMPLETED"],
    )
    .await;
    db.eventually(
        "SELECT count(*) FROM scores WHERE subject_type = 'EXPERIMENT_RESULT'",
        &["1"],
    )
    .await;
}
