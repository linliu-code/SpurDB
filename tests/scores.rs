// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

//! Scores written over HTTP and read back over Flight SQL from one `spurdb` process.

#![cfg(all(feature = "duckdb-engine", feature = "dashboard", unix))]

use std::path::PathBuf;
use std::time::Duration;

use arrow::array::{Array, RecordBatch};
use serde_json::{json, Value};
use spurdb::dashboard::ReadClient;
use tokio::process::{Child, Command};

const TRACE: &str = "4bf92f3577b34da6a3ce929d0e0e4736";
const SPAN: &str = "a1b2c3d4e5f60718";

struct Spurdb {
    child: Child,
    log: PathBuf,
    dir: PathBuf,
    writer: String,
    read: ReadClient,
    http: reqwest::Client,
}

impl Drop for Spurdb {
    fn drop(&mut self) {
        let _ = self.child.start_kill();
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

impl Spurdb {
    async fn start(tag: &str) -> Self {
        let dir = std::env::temp_dir().join(format!("spurdb-scores-{tag}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let listeners: Vec<_> = (0..6)
            .map(|_| std::net::TcpListener::bind("127.0.0.1:0").unwrap())
            .collect();
        let addr: Vec<String> = listeners
            .iter()
            .map(|l| l.local_addr().unwrap().to_string())
            .collect();
        drop(listeners);
        let log = dir.join("spurdb.log");
        let file = std::fs::File::create(&log).unwrap();
        let child = Command::new(env!("CARGO_BIN_EXE_spurdb"))
            .arg("start-server")
            .arg("--storage-path")
            .arg(dir.join("iceberg"))
            .current_dir(&dir)
            .kill_on_drop(true)
            .env("SPURDB_WRITER_HOST", &addr[0])
            .env("SPURDB_QUERY_HOST", &addr[1])
            .env("SPURDB_QUERY_METRICS_HOST", &addr[2])
            .env("SPURDB_DASHBOARD_HOST", &addr[3])
            .env("SPURDB_DASHBOARD_METRICS_ADDR", &addr[4])
            .env("SPURDB_GRPC_ADDR", &addr[5])
            .env("SPURDB_QUERY_CACHE_DIR", dir.join("cache"))
            .env("SPURDB_ICEBERG_COMMIT_INTERVAL_MS", "0")
            .env("SPURDB_QUERY_CATALOG_PRE_FETCH_MS", "0")
            .env_remove("SPURDB_TABLE_FORMAT")
            .stdout(file.try_clone().unwrap())
            .stderr(file)
            .spawn()
            .unwrap();
        let mut db = Self {
            child,
            log,
            dir,
            writer: format!("http://{}", addr[0]),
            read: ReadClient::connect(&format!("http://{}", addr[1]))
                .await
                .unwrap(),
            http: reqwest::Client::new(),
        };
        for health in [&addr[0], &addr[2]] {
            db.healthy(health).await;
        }
        db
    }

    async fn healthy(&mut self, addr: &str) {
        for _ in 0..300 {
            if let Some(status) = self.child.try_wait().unwrap() {
                panic!("spurdb exited {status}: {}", self.logs());
            }
            if reqwest::get(format!("http://{addr}/health"))
                .await
                .is_ok_and(|r| r.status().is_success())
            {
                return;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        panic!("spurdb not ready: {}", self.logs());
    }

    fn logs(&self) -> String {
        std::fs::read_to_string(&self.log).unwrap_or_default()
    }

    async fn call(&self, method: &str, path: &str, body: Option<Value>) -> (u16, Value) {
        let url = format!("{}{path}", self.writer);
        let req = match method {
            "POST" => self.http.post(url),
            "PATCH" => self.http.patch(url),
            "DELETE" => self.http.delete(url),
            other => unreachable!("{other}"),
        };
        let req = match body {
            Some(b) => req.json(&b),
            None => req,
        };
        let resp = req.send().await.unwrap();
        let status = resp.status().as_u16();
        (status, resp.json().await.unwrap_or(Value::Null))
    }

    async fn create(&self, scores: Vec<Value>) -> Value {
        let (status, body) = self
            .call("POST", "/api/v1/scores", Some(json!({ "scores": scores })))
            .await;
        assert_eq!(status, 200, "{body}");
        body
    }

    async fn patch(&self, id: &str, if_revision: i64, value: f64) -> (u16, Value) {
        let mut body = judgment(value);
        body["if_revision"] = json!(if_revision);
        self.call("PATCH", &format!("/api/v1/scores/{id}"), Some(body))
            .await
    }

    /// Each row's columns joined by `|`, as text, in result order.
    async fn rows(&self, sql: &str) -> Vec<String> {
        let batches = self
            .read
            .query(sql)
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
        text(&batches)
    }

    /// Writes are visible to reads after the next refresh; wait for this read to match.
    async fn eventually(&self, sql: &str, want: &[&str]) {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
        loop {
            let got = self.rows(sql).await;
            if got == want {
                return;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "{sql}: want {want:?}, last read {got:?}\n{}",
                self.logs()
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }
}

fn text(batches: &[RecordBatch]) -> Vec<String> {
    let mut out = Vec::new();
    for b in batches {
        let cols: Vec<_> = b
            .columns()
            .iter()
            .map(|c| arrow::compute::cast(c, &arrow::datatypes::DataType::Utf8).unwrap())
            .collect();
        for i in 0..b.num_rows() {
            let row: Vec<String> = cols
                .iter()
                .map(|c| {
                    let c = c
                        .as_any()
                        .downcast_ref::<arrow::array::StringArray>()
                        .unwrap();
                    if c.is_null(i) {
                        "NULL".into()
                    } else {
                        c.value(i).to_string()
                    }
                })
                .collect();
            out.push(row.join("|"));
        }
    }
    out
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
    db.create(vec![
        with_id("j1", 0.25),
        with_id("j2", 0.5),
        with_id("j3", 1.0),
    ])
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
        db.create(vec![with_id("retried", 0.5)]).await;
    }
    db.create(vec![with_id("a", 0.1)]).await;
    assert_eq!(db.patch("a", 1, 0.2).await.0, 200);
    db.create(vec![with_id("a", 0.1)]).await;
    db.eventually(
        "SELECT score_id, revision, numeric_value FROM scores ORDER BY score_id",
        &["a|2|0.2", "retried|1|0.5"],
    )
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_stale_update_conflicts_and_a_retried_one_succeeds() {
    let db = Spurdb::start("stale").await;
    db.create(vec![with_id("s", 0.1)]).await;
    assert_eq!(
        db.patch("s", 1, 0.2).await,
        (200, json!({ "score_id": "s", "revision": 2 }))
    );
    let (status, body) = db.patch("s", 1, 0.3).await;
    assert_eq!(
        (status, &body["current_revision"]),
        (409, &json!(2)),
        "{body}"
    );
    assert_eq!(
        db.patch("s", 1, 0.2).await,
        (200, json!({ "score_id": "s", "revision": 2 }))
    );
    let (a, b) = tokio::join!(db.patch("s", 2, 0.4), db.patch("s", 2, 0.5));
    let mut statuses = [a.0, b.0];
    statuses.sort();
    assert_eq!(statuses, [200, 409], "{a:?} {b:?}");
    let won = if a.0 == 200 { "0.4" } else { "0.5" };
    db.eventually(&score("s"), &[&format!("3|{won}")]).await;
    assert_eq!(db.patch("missing", 1, 0.1).await.0, 404);
}

#[tokio::test(flavor = "multi_thread")]
async fn deletes_are_terminal_and_updates_keep_created_at() {
    let db = Spurdb::start("delete").await;
    db.create(vec![with_id("kept", 0.1), with_id("gone", 0.1)])
        .await;
    let created = "SELECT score_id, epoch_ms(created_at) FROM scores WHERE score_id = 'kept'";
    db.eventually(&score("kept"), &["1|0.1"]).await;
    let before = db.rows(created).await;
    assert_eq!(db.patch("kept", 1, 0.2).await.0, 200);
    db.eventually(&score("kept"), &["2|0.2"]).await;
    assert_eq!(db.rows(created).await, before);
    assert!(
        db.rows("SELECT updated_at > created_at FROM scores WHERE score_id = 'kept'")
            .await
            == ["true"]
    );

    assert_eq!(db.call("DELETE", "/api/v1/scores/gone", None).await.0, 200);
    db.create(vec![with_id("gone", 0.9)]).await;
    assert_eq!(db.call("DELETE", "/api/v1/scores/never", None).await.0, 200);
    db.create(vec![with_id("never", 0.9)]).await;
    let (status, _) = db.patch("gone", 1, 0.5).await;
    assert_eq!(status, 409);
    db.eventually("SELECT score_id FROM scores ORDER BY score_id", &["kept"])
        .await;
}
