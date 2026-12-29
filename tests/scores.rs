// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

//! Scores written over HTTP and read back over Flight SQL from one `spurdb` process.

#![cfg(all(feature = "duckdb-engine", feature = "dashboard", unix))]

#[path = "support/process.rs"]
mod process;

use process::Spurdb;
use serde_json::{json, Value};

const TRACE: &str = "4bf92f3577b34da6a3ce929d0e0e4736";
const SPAN: &str = "a1b2c3d4e5f60718";

async fn create(db: &Spurdb, scores: Vec<Value>) -> Value {
    let (status, body) = db
        .call("POST", "/api/v1/scores", Some(json!({ "scores": scores })))
        .await;
    assert_eq!(status, 200, "{body}");
    body
}

async fn patch(db: &Spurdb, id: &str, if_revision: i64, value: f64) -> (u16, Value) {
    let mut body = judgment(value);
    body["if_revision"] = json!(if_revision);
    db.call("PATCH", &format!("/api/v1/scores/{id}"), Some(body))
        .await
}

fn judgment(value: f64) -> Value {
    json!({
        "name": "accuracy",
        "value_type": "NUMERIC",
        "numeric_value": value,
        "subject_type": "SPAN",
        "subject_id": SPAN,
        "trace_id": TRACE,
        "source": "EVALUATOR",
        "evaluator_name": "judge",
    })
}

fn with_id(id: &str, value: f64) -> Value {
    let mut v = judgment(value);
    v["score_id"] = json!(id);
    v
}

fn score(id: &str) -> String {
    format!("SELECT revision, numeric_value FROM scores WHERE score_id = '{id}'")
}

#[tokio::test(flavor = "multi_thread")]
async fn judgments_on_a_span_join_its_trace_over_flight_sql() {
    let db = Spurdb::start("join").await;
    let resp = db
        .http
        .post(format!("{}/v1/traces", db.writer))
        .header("content-type", "application/json")
        .body(include_str!("../scripts/local-e2e/traces.json"))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    create(
        &db,
        vec![with_id("j1", 0.25), with_id("j2", 0.5), with_id("j3", 1.0)],
    )
    .await;
    db.eventually(
        "SELECT s.score_id, t.name, s.numeric_value FROM scores s \
         JOIN traces_latest t ON t.trace_id = s.trace_id AND t.span_id = s.subject_id \
         ORDER BY s.score_id",
        &["j1|llm-call|0.25", "j2|llm-call|0.5", "j3|llm-call|1.0"],
    )
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_retried_create_is_one_score_and_a_replay_cannot_undo_an_update() {
    let db = Spurdb::start("replay").await;
    for _ in 0..2 {
        create(&db, vec![with_id("retried", 0.5)]).await;
    }
    create(&db, vec![with_id("a", 0.1)]).await;
    assert_eq!(patch(&db, "a", 1, 0.2).await.0, 200);
    create(&db, vec![with_id("a", 0.1)]).await;
    db.eventually(
        "SELECT score_id, revision, numeric_value FROM scores ORDER BY score_id",
        &["a|2|0.2", "retried|1|0.5"],
    )
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_stale_update_conflicts_and_a_retried_one_succeeds() {
    let db = Spurdb::start("stale").await;
    create(&db, vec![with_id("s", 0.1)]).await;
    assert_eq!(
        patch(&db, "s", 1, 0.2).await,
        (200, json!({ "score_id": "s", "revision": 2 }))
    );
    let (status, body) = patch(&db, "s", 1, 0.3).await;
    assert_eq!(
        (status, &body["current_revision"]),
        (409, &json!(2)),
        "{body}"
    );
    assert_eq!(
        patch(&db, "s", 1, 0.2).await,
        (200, json!({ "score_id": "s", "revision": 2 }))
    );
    let (a, b) = tokio::join!(patch(&db, "s", 2, 0.4), patch(&db, "s", 2, 0.5));
    let mut statuses = [a.0, b.0];
    statuses.sort();
    assert_eq!(statuses, [200, 409], "{a:?} {b:?}");
    let won = if a.0 == 200 { "0.4" } else { "0.5" };
    db.eventually(&score("s"), &[&format!("3|{won}")]).await;
    assert_eq!(patch(&db, "missing", 1, 0.1).await.0, 404);
}

#[tokio::test(flavor = "multi_thread")]
async fn deletes_are_terminal_and_updates_keep_created_at() {
    let db = Spurdb::start("delete").await;
    create(&db, vec![with_id("kept", 0.1), with_id("gone", 0.1)]).await;
    let created = "SELECT score_id, epoch_ms(created_at) FROM scores WHERE score_id = 'kept'";
    db.eventually(&score("kept"), &["1|0.1"]).await;
    let before = db.rows(created).await;
    assert_eq!(patch(&db, "kept", 1, 0.2).await.0, 200);
    db.eventually(&score("kept"), &["2|0.2"]).await;
    assert_eq!(db.rows(created).await, before);
    assert!(
        db.rows("SELECT updated_at > created_at FROM scores WHERE score_id = 'kept'")
            .await
            == ["true"]
    );

    assert_eq!(db.call("DELETE", "/api/v1/scores/gone", None).await.0, 200);
    create(&db, vec![with_id("gone", 0.9)]).await;
    assert_eq!(db.call("DELETE", "/api/v1/scores/never", None).await.0, 200);
    create(&db, vec![with_id("never", 0.9)]).await;
    let (status, _) = patch(&db, "gone", 1, 0.5).await;
    assert_eq!(status, 409);
    db.eventually("SELECT score_id FROM scores ORDER BY score_id", &["kept"])
        .await;
}
