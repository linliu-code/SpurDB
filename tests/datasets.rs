// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

//! A dataset built from a stored span with `spurdb dataset add-span`, edited and published
//! over HTTP, and read back over Flight SQL from one `spurdb` process (design §12, S2).

#![cfg(all(feature = "duckdb-engine", feature = "dashboard", unix))]

#[path = "support/process.rs"]
mod process;

use process::Spurdb;
use serde_json::{json, Value};

const TRACE: &str = "5bf92f3577b34da6a3ce929d0e0e4737";
const ASKED: &str = "b1b2c3d4e5f60718";
const SILENT: &str = "c1b2c3d4e5f60718";

fn span(span_id: &str, start: &str, attributes: Value) -> Value {
    json!({
        "traceId": TRACE,
        "spanId": span_id,
        "name": "llm-call",
        "startTimeUnixNano": start,
        "endTimeUnixNano": "1770767999900000000",
        "attributes": attributes,
    })
}

fn attribute(key: &str, value: &str) -> Value {
    json!({ "key": key, "value": { "stringValue": value } })
}

fn asked(start: &str, output: &str) -> Value {
    span(
        ASKED,
        start,
        json!([
            attribute("trace.observation.input", r#"{"question":"2+2"}"#),
            attribute("trace.observation.output", output),
        ]),
    )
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

/// The asked span is written twice with different start times, so `traces_latest` keeps two
/// rows for it; the later write, with output "4", is the one to copy.
async fn write_spans(db: &Spurdb) {
    let silent = span(SILENT, "1770767999600000000", json!([]));
    post_spans(db, vec![asked("1770767999600000000", "3"), silent]).await;
    tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    post_spans(db, vec![asked("1770767999700000000", "4")]).await;
}

/// Runs `spurdb dataset add-span`; returns whether it succeeded and what it printed.
async fn add_span(db: &Spurdb, dataset: &str, span_id: &str) -> (bool, String) {
    let out = tokio::process::Command::new(env!("CARGO_BIN_EXE_spurdb"))
        .args([
            "dataset",
            "add-span",
            dataset,
            &format!("{TRACE}:{span_id}"),
        ])
        .args(["--url", &db.writer, "--query-url", &db.query_url])
        .output()
        .await
        .unwrap();
    let text =
        String::from_utf8_lossy(&out.stdout).to_string() + &String::from_utf8_lossy(&out.stderr);
    (out.status.success(), text)
}

async fn ok(db: &Spurdb, method: &str, path: &str, body: Option<Value>) -> Value {
    let (status, reply) = db.call(method, path, body).await;
    assert_eq!(status, 200, "{method} {path}: {reply}");
    reply
}

fn edit(if_revision: i64, input: &str) -> Value {
    json!({ "if_revision": if_revision, "input": input, "status": "active" })
}

const ITEMS: &str = "SELECT item_id, revision, input, expected_output, source_trace_id, \
     source_span_id FROM dataset_items WHERE dataset_id = 'd' ORDER BY item_id";
const V1: &str = "SELECT item_id, item_revision, input, expected_output, source_trace_id, \
     source_span_id, CAST(source_written_at AS VARCHAR) FROM dataset_version_items \
     WHERE dataset_id = 'd' AND version = 1 ORDER BY item_id";

#[tokio::test(flavor = "multi_thread")]
async fn a_span_becomes_an_item_and_a_published_version_outlives_the_trace() {
    let db = Spurdb::start("datasets").await;
    write_spans(&db).await;
    ok(
        &db,
        "POST",
        "/api/v1/datasets",
        Some(json!({ "dataset_id": "d", "name": "golden" })),
    )
    .await;
    db.eventually(
        &format!("SELECT count(*) FROM traces_latest WHERE trace_id = '{TRACE}'"),
        &["3"],
    )
    .await;

    let (added, out) = add_span(&db, "d", ASKED).await;
    assert!(added, "{out}");
    assert!(out.contains("added item"), "{out}");
    db.eventually(
        "SELECT count(*) FROM dataset_items WHERE dataset_id = 'd'",
        &["1"],
    )
    .await;
    let rows = db.rows(ITEMS).await;
    let span_item = rows[0].split('|').next().unwrap().to_string();
    assert_eq!(
        rows[0],
        format!(r#"{span_item}|1|{{"question":"2+2"}}|"4"|{TRACE}|{ASKED}"#)
    );
    db.eventually(
        "SELECT count(*) FROM dataset_items i JOIN traces_latest t ON t.trace_id = i.source_trace_id \
         AND t.span_id = i.source_span_id AND t.written_at = i.source_written_at",
        &["1"],
    )
    .await;

    // An unknown span, or one with no input, exits non-zero and adds nothing.
    let (added, out) = add_span(&db, "d", "ffffffffffffffff").await;
    assert!(!added && out.contains("no span"), "{out}");
    let (added, out) = add_span(&db, "d", SILENT).await;
    assert!(!added && out.contains("has no input"), "{out}");
    assert_eq!(db.rows(ITEMS).await.len(), 1);

    let items = json!({ "items": [
        { "item_id": "b", "input": "q2", "expected_output": "a2" },
        { "item_id": "c", "input": "q3" },
    ] });
    ok(&db, "POST", "/api/v1/datasets/d/items", Some(items)).await;
    let published = ok(&db, "POST", "/api/v1/datasets/d/versions", None).await;
    assert_eq!(published["version"], 1, "{published}");
    db.eventually(
        "SELECT count(*) FROM dataset_version_items WHERE dataset_id = 'd'",
        &["3"],
    )
    .await;
    let v1 = db.rows(V1).await;

    let b = "/api/v1/datasets/d/items/b";
    ok(&db, "PATCH", b, Some(edit(1, "q2 v2"))).await;
    ok(
        &db,
        "DELETE",
        "/api/v1/datasets/d/items/c?if_revision=1",
        None,
    )
    .await;
    let (x, y) = tokio::join!(
        db.call("PATCH", b, Some(edit(2, "q2 x"))),
        db.call("PATCH", b, Some(edit(2, "q2 y"))),
    );
    let mut statuses = [x.0, y.0];
    statuses.sort();
    assert_eq!(statuses, [200, 409], "{x:?} {y:?}");
    let won = if x.0 == 200 { "q2 x" } else { "q2 y" };
    ok(&db, "PATCH", b, Some(edit(2, won))).await;

    let failed = json!({ "items": [{ "item_id": "e", "input": "q5" }, { "item_id": "f" }] });
    let (status, _) = db
        .call("POST", "/api/v1/datasets/d/items", Some(failed))
        .await;
    assert_eq!(status, 400);
    db.eventually(
        "SELECT item_id || ' r' || revision || ' ' || input FROM dataset_items \
         WHERE dataset_id = 'd' AND item_id <> 'c' ORDER BY item_id",
        &[
            &format!(r#"{span_item} r1 {{"question":"2+2"}}"#),
            &format!(r#"b r3 "{won}""#),
        ],
    )
    .await;
    assert_eq!(db.rows(V1).await, v1, "version 1 changed after edits");

    let db = db.restart("traces_after_retention").await;
    db.eventually(
        &format!("SELECT count(*) FROM traces_latest WHERE trace_id = '{TRACE}'"),
        &["0"],
    )
    .await;
    assert_eq!(
        db.rows(V1).await,
        v1,
        "version 1 changed without its source span"
    );
}
