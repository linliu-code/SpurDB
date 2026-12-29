// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

//! The dataset and score GETs return the rows their SQL relations return, on one shared
//! fixture, page by page (design §12, S3).

#![cfg(all(feature = "duckdb-engine", feature = "dashboard", unix))]

#[path = "support/process.rs"]
mod process;

use process::Spurdb;
use serde_json::{json, Map, Value};
use spurdb::dashboard::json::rows_capped;

const TRACE: &str = "4bf92f3577b34da6a3ce929d0e0e4736";

async fn ok(db: &Spurdb, method: &str, path: &str, body: Option<Value>) -> Value {
    let (status, reply) = db.call(method, path, body).await;
    assert_eq!(status, 200, "{method} {path}: {reply}");
    reply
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
        out.extend(rows.iter().cloned());
        match page["next_cursor"].as_str() {
            Some(c) => cursor = Some(c.to_string()),
            None => return out,
        }
    }
    panic!("{path}: no last page after 100 pages");
}

/// The SQL side: the relation's rows, JSON text columns parsed, SQL NULL as a missing key.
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

fn score(id: &str, name: &str, subject: &str, value: f64) -> Value {
    json!({
        "score_id": id,
        "name": name,
        "value_type": "NUMERIC",
        "numeric_value": value,
        "subject_type": "SPAN",
        "subject_id": subject,
        "trace_id": TRACE,
        "source": "EVALUATOR",
        "evaluator_name": "judge",
        "metadata": { "run": [1, null], "note": "it's" },
    })
}

#[tokio::test(flavor = "multi_thread")]
async fn api_and_sql_return_the_same_rows_on_a_shared_fixture() {
    let db = Spurdb::start("eval-api").await;
    let big = "x".repeat(5 * 1024 * 1024);
    ok(
        &db,
        "POST",
        "/api/v1/datasets",
        Some(json!({ "dataset_id": "d", "name": "golden", "metadata": {"b": 1, "a": [true]} })),
    )
    .await;
    ok(
        &db,
        "POST",
        "/api/v1/datasets",
        Some(json!({ "dataset_id": "e", "name": "empty" })),
    )
    .await;
    let items = json!({ "items": [
        { "item_id": "a", "input": "q1" },
        { "item_id": "b", "input": {"q": "it's", "n": [1, 2]}, "expected_output": null },
        { "item_id": "c", "input": big, "expected_output": "a3" },
        { "item_id": "d", "input": 4, "expected_output": {"x": null} },
        { "item_id": "e", "input": "q5", "metadata": {"tag": "t"} },
    ] });
    ok(&db, "POST", "/api/v1/datasets/d/items", Some(items)).await;
    ok(
        &db,
        "POST",
        "/api/v1/datasets/d/versions",
        Some(json!({ "source": {"query": "q"} })),
    )
    .await;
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

    let scores: Vec<Value> = (0..5)
        .map(|i| {
            score(
                &format!("s{i}"),
                if i % 2 == 0 { "accuracy" } else { "tone" },
                "a1b2c3d4e5f60718",
                i as f64,
            )
        })
        .collect();
    ok(
        &db,
        "POST",
        "/api/v1/scores",
        Some(json!({ "scores": scores })),
    )
    .await;
    let mut update = score("s1", "tone", "a1b2c3d4e5f60718", 9.0);
    update.as_object_mut().unwrap().remove("score_id");
    update["if_revision"] = json!(1);
    ok(&db, "PATCH", "/api/v1/scores/s1", Some(update)).await;
    ok(&db, "DELETE", "/api/v1/scores/s3", None).await;

    db.eventually(
        "SELECT (SELECT count(*) FROM dataset_items), (SELECT count(*) FROM dataset_versions), \
         (SELECT count(*) FROM scores), (SELECT max(revision) FROM scores)",
        &["4|2|4|2"],
    )
    .await;

    const D: &[&str] = &["metadata", "input_schema", "expected_output_schema"];
    const I: &[&str] = &["input", "expected_output", "metadata"];
    let cases: [(&str, &str, &[&str]); 7] = [
        ("/api/v1/datasets", "SELECT * FROM datasets ORDER BY dataset_id", D),
        ("/api/v1/datasets/d/items", "SELECT * FROM dataset_items WHERE dataset_id = 'd' ORDER BY item_id", I),
        ("/api/v1/datasets/d/versions", "SELECT * FROM dataset_versions WHERE dataset_id = 'd' ORDER BY version", &["source"]),
        (
            "/api/v1/datasets/d/versions/1/items",
            "SELECT * FROM dataset_version_items WHERE dataset_id = 'd' AND version = 1 ORDER BY item_id",
            I,
        ),
        ("/api/v1/scores", "SELECT * FROM scores ORDER BY score_id", &["metadata"]),
        (
            "/api/v1/scores?name=tone&subject_type=SPAN",
            "SELECT * FROM scores WHERE name = 'tone' AND subject_type = 'SPAN' ORDER BY score_id",
            &["metadata"],
        ),
        (
            "/api/v1/datasets/e/items",
            "SELECT * FROM dataset_items WHERE dataset_id = 'e' ORDER BY item_id",
            I,
        ),
    ];
    for (path, sql, json_cols) in cases {
        let want = sql_rows(&db, sql, json_cols).await;
        for limit in [1, 2, 50] {
            assert_eq!(
                all_pages(&db, path, limit).await,
                want,
                "{path} limit={limit}"
            );
        }
    }

    // The shapes a client sees: omitted and null expected outputs differ, nothing is cut at
    // 64 KiB, and version 1 still holds the deleted item c and item a's first input.
    let v1 = all_pages(&db, "/api/v1/datasets/d/versions/1/items", 50).await;
    let by_id = |id: &str| v1.iter().find(|r| r["item_id"] == id).unwrap().clone();
    assert!(by_id("a").get("expected_output").is_none());
    assert_eq!(by_id("a")["input"], "q1");
    assert_eq!(by_id("b")["expected_output"], Value::Null);
    assert_eq!(by_id("b")["input"], json!({"q": "it's", "n": [1, 2]}));
    assert_eq!(by_id("c")["input"].as_str().unwrap().len(), big.len());
    let (_, s1) = db.get("/api/v1/scores/s1").await;
    assert_eq!(
        (s1["revision"].clone(), s1["numeric_value"].clone()),
        (json!(2), json!(9.0))
    );
    assert_eq!(s1["metadata"], json!({ "run": [1, null], "note": "it's" }));
    let (_, d) = db.get("/api/v1/datasets/d").await;
    assert_eq!(d["metadata"], json!({"a": [true], "b": 1}));
    let (_, item) = db.get("/api/v1/datasets/d/items/b").await;
    assert_eq!(item["input"], json!({"q": "it's", "n": [1, 2]}));

    // Creation-time window [from, to), given in +05:00: the batch shares one created_at T,
    // so [T, T + 1us) holds all four live scores and the windows either side hold none.
    let t = chrono::DateTime::parse_from_rfc3339(s1["created_at"].as_str().unwrap()).unwrap();
    let plus5 = chrono::FixedOffset::east_opt(5 * 3600).unwrap();
    let at = |d: chrono::DateTime<chrono::FixedOffset>| {
        d.with_timezone(&plus5)
            .to_rfc3339_opts(chrono::SecondsFormat::Micros, false)
            .replace('+', "%2B")
    };
    let next = t + chrono::Duration::microseconds(1);
    for (query, want) in [
        (format!("created_from={}&created_to={}", at(t), at(next)), 4),
        (format!("created_to={}", at(t)), 0),
        (format!("created_from={}", at(next)), 0),
    ] {
        let (status, got) = db.get(&format!("/api/v1/scores?{query}")).await;
        assert_eq!(status, 200, "{query}: {got}");
        assert_eq!(
            got["rows"].as_array().unwrap().len(),
            want,
            "{query}: {got}"
        );
    }

    for path in [
        "/api/v1/datasets/nope",
        "/api/v1/datasets/nope/items",
        "/api/v1/datasets/nope/versions",
        "/api/v1/datasets/d/versions/9/items",
        "/api/v1/datasets/d/items/c",
        "/api/v1/scores/s3",
        "/api/v1/scores/none",
    ] {
        assert_eq!(db.get(path).await.0, 404, "{path}");
    }
    for path in [
        "/api/v1/scores?project_id=p",
        "/api/v1/scores?limit=51",
        "/api/v1/scores?cursor=garbage",
        "/api/v1/scores?created_from=yesterday",
        "/api/v1/datasets/d/versions/one/items",
    ] {
        assert_eq!(db.get(path).await.0, 400, "{path}");
    }
}

/// Keyset pages on `item_id`: adding and deleting items between pages never skips or
/// repeats an item that was there the whole time (#18).
#[tokio::test(flavor = "multi_thread")]
async fn item_pages_stay_stable_while_the_dataset_changes() {
    let db = Spurdb::start("eval-api-pages").await;
    ok(
        &db,
        "POST",
        "/api/v1/datasets",
        Some(json!({ "dataset_id": "d", "name": "n" })),
    )
    .await;
    let items: Vec<Value> = ["b", "d", "f", "h"]
        .iter()
        .map(|id| json!({ "item_id": id, "input": id }))
        .collect();
    ok(
        &db,
        "POST",
        "/api/v1/datasets/d/items",
        Some(json!({ "items": items })),
    )
    .await;
    db.eventually("SELECT count(*) FROM dataset_items", &["4"])
        .await;

    let (_, first) = db.get("/api/v1/datasets/d/items?limit=2").await;
    let ids = |page: &Value| -> Vec<String> {
        page["rows"]
            .as_array()
            .unwrap()
            .iter()
            .map(|r| r["item_id"].as_str().unwrap().to_string())
            .collect()
    };
    assert_eq!(ids(&first), ["b", "d"]);
    // Before the cursor: a new "a" and a deleted "b". After it: a new "e".
    let more =
        json!({ "items": [{ "item_id": "a", "input": "a" }, { "item_id": "e", "input": "e" }] });
    ok(&db, "POST", "/api/v1/datasets/d/items", Some(more)).await;
    ok(
        &db,
        "DELETE",
        "/api/v1/datasets/d/items/b?if_revision=1",
        None,
    )
    .await;
    db.eventually(
        "SELECT item_id FROM dataset_items ORDER BY item_id",
        &["a", "d", "e", "f", "h"],
    )
    .await;

    let cursor = first["next_cursor"].as_str().unwrap();
    let (_, second) = db
        .get(&format!("/api/v1/datasets/d/items?limit=2&cursor={cursor}"))
        .await;
    assert_eq!(ids(&second), ["e", "f"]);
    let cursor = second["next_cursor"].as_str().unwrap();
    let (_, third) = db
        .get(&format!("/api/v1/datasets/d/items?limit=2&cursor={cursor}"))
        .await;
    assert_eq!(ids(&third), ["h"]);
    assert_eq!(third["next_cursor"], Value::Null);
}
