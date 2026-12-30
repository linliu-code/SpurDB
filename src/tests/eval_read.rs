// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

use crate::common::catalog::{ensure_namespace, memory_catalog};
use crate::common::evals::{self, EVAL_TABLE_VERSION_PROP};
use crate::common::schema::SchemaVersion;
use crate::query_service::duckdb_engine::{DuckDbEngine, Source};
use crate::query_service::engine::QueryEngine;
use crate::query_service::ReadError;
use crate::writer::evals::datasets::{
    parse_dataset_create, parse_dataset_update, parse_item_create, parse_item_update, ItemContent,
};
use crate::writer::evals::scores::{parse_create, EvalStore};
use crate::writer::evals::table::open_eval_table;
use arrow::array::Array;
use futures::TryStreamExt;
use iceberg::{Catalog, NamespaceIdent, TableCreation, TableIdent};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

const NS: &str = "db";

struct Warehouse {
    dir: PathBuf,
    catalog: Arc<dyn Catalog>,
    /// `false` leaves every location to the catalog, as without a storage path.
    storage_path: bool,
}

impl Warehouse {
    async fn new(tag: &str, storage_path: bool) -> Self {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let dir = std::env::temp_dir().join(format!(
            "spurdb-eval-read-{tag}-{}-{nanos}",
            std::process::id()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let catalog = memory_catalog(&format!("file://{}/catalog", dir.display()))
            .await
            .unwrap();
        ensure_namespace(catalog.as_ref(), NS).await.unwrap();
        crate::writer::iceberg::table::open_table(
            catalog.as_ref(),
            NS,
            "traces_table",
            SchemaVersion::V1,
            storage_path.then(|| format!("file://{}/{NS}/traces/traces_table", dir.display())),
        )
        .await
        .unwrap();
        Self {
            dir,
            catalog,
            storage_path,
        }
    }

    fn eval_dir(&self) -> Option<String> {
        self.storage_path
            .then(|| format!("file://{}/{NS}/evals/", self.dir.display()))
    }

    async fn engine(&self) -> DuckDbEngine {
        DuckDbEngine::new(Source::Iceberg {
            catalog: Arc::clone(&self.catalog),
            table: TableIdent::new(NamespaceIdent::new(NS.into()), "traces_table".into()),
            eval_dir: self.eval_dir(),
        })
        .await
        .unwrap()
    }

    async fn scores(&self) -> EvalStore {
        let location = self.eval_dir().map(|dir| format!("{dir}{}", evals::SCORES));
        let table = open_eval_table(
            self.catalog.as_ref(),
            NS,
            evals::SCORES,
            evals::scores_columns(),
            location,
        )
        .await
        .unwrap();
        EvalStore::new(
            Arc::clone(&self.catalog),
            table.identifier().namespace().clone(),
        )
    }
}

impl Warehouse {
    async fn datasets(&self) -> Arc<EvalStore> {
        for (name, columns) in evals::EVAL_TABLES {
            let location = self.eval_dir().map(|dir| format!("{dir}{name}"));
            open_eval_table(self.catalog.as_ref(), NS, name, columns(), location)
                .await
                .unwrap();
        }
        Arc::new(EvalStore::new(
            Arc::clone(&self.catalog),
            NamespaceIdent::new(NS.into()),
        ))
    }
}

fn item(id: &str, input: &str) -> (Option<String>, ItemContent) {
    parse_item_create(&serde_json::json!({ "item_id": id, "input": input })).unwrap()
}

fn edit(if_revision: i64, input: &str) -> ItemContent {
    let body =
        serde_json::json!({ "if_revision": if_revision, "input": input, "status": "active" });
    parse_item_update(&body).unwrap().1
}

async fn create(store: &EvalStore, id: &str, value: f64) {
    let item = parse_create(&serde_json::json!({
        "score_id": id,
        "name": "accuracy",
        "value_type": "NUMERIC",
        "numeric_value": value,
        "subject_type": "TRACE",
        "subject_id": "t1",
        "source": "HUMAN",
    }))
    .unwrap();
    store.create(vec![item]).await.unwrap();
}

async fn query(engine: &DuckDbEngine, sql: &str) -> Result<Vec<String>, ReadError> {
    let batches: Vec<_> = engine.query(sql).await?.batches.try_collect().await?;
    let mut out = Vec::new();
    for b in &batches {
        let col = arrow::compute::cast(b.column(0), &arrow::datatypes::DataType::Utf8).unwrap();
        let col = col
            .as_any()
            .downcast_ref::<arrow::array::StringArray>()
            .unwrap();
        out.extend((0..col.len()).map(|i| col.value(i).to_string()));
    }
    Ok(out)
}

async fn eventually(engine: &DuckDbEngine, sql: &str, want: &[&str]) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let got = query(engine, sql).await;
        if got.as_ref().is_ok_and(|rows| rows == want) {
            return;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "{sql} never read {want:?}; last: {got:?}"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

const IDS: &str = "SELECT score_id FROM scores_rows ORDER BY score_id";

#[tokio::test(flavor = "multi_thread")]
async fn scores_the_writer_wrote_are_read_in_one_query_with_traces() {
    let w = Warehouse::new("both", true).await;
    let store = w.scores().await;
    create(&store, "a", 0.5).await;
    create(&store, "b", 1.0).await;
    let engine = w.engine().await;
    assert_eq!(query(&engine, IDS).await.unwrap(), ["a", "b"]);
    assert_eq!(
        query(
            &engine,
            "SELECT (SELECT count(*) FROM traces) || '/' || (SELECT sum(numeric_value) FROM scores_rows)"
        )
        .await
        .unwrap(),
        ["0/1.5"]
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn an_eval_table_created_after_start_is_read_without_a_restart() {
    let w = Warehouse::new("later", true).await;
    let engine = w.engine().await;
    assert!(query(&engine, IDS).await.unwrap().is_empty());
    let store = w.scores().await;
    create(&store, "a", 0.5).await;
    eventually(&engine, IDS, &["a"]).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn without_a_storage_path_a_later_eval_table_needs_a_restart() {
    let w = Warehouse::new("no-path", false).await;
    let engine = w.engine().await;
    assert!(query(&engine, IDS).await.unwrap().is_empty());
    let store = w.scores().await;
    create(&store, "a", 0.5).await;
    tokio::time::timeout(Duration::from_secs(5), async {
        while query(&engine, IDS).await.is_ok() {
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("a table outside the allow-list must fail, not read as empty");
    assert_eq!(query(&w.engine().await, IDS).await.unwrap(), ["a"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_trace_query_does_not_bind_an_eval_table() {
    let w = Warehouse::new("unbound", true).await;
    let store = w.scores().await;
    create(&store, "a", 0.5).await;
    let engine = w.engine().await;
    assert_eq!(query(&engine, IDS).await.unwrap(), ["a"]);
    let metadata = w.dir.join(NS).join("evals").join("scores").join("metadata");
    std::fs::remove_dir_all(&metadata).unwrap();
    assert!(query(&engine, IDS).await.is_err());
    for sql in [
        "SELECT count(*) FROM traces",
        "SELECT count(*) FROM traces WHERE name = 'scores_rows' -- scores_rows",
        "SELECT count(*) /* scores_rows */ FROM traces",
    ] {
        assert_eq!(query(&engine, sql).await.unwrap(), ["0"], "{sql}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_drifted_eval_table_fails_its_queries_and_not_trace_queries() {
    let w = Warehouse::new("drift", true).await;
    let schema = iceberg::spec::Schema::builder()
        .with_fields(vec![Arc::new(iceberg::spec::NestedField::required(
            1,
            "score_id",
            iceberg::spec::Type::Primitive(iceberg::spec::PrimitiveType::String),
        ))])
        .build()
        .unwrap();
    w.catalog
        .create_table(
            &NamespaceIdent::new(NS.into()),
            TableCreation::builder()
                .name(evals::SCORES.into())
                .location(format!("{}{}", w.eval_dir().unwrap(), evals::SCORES))
                .schema(schema)
                .properties([(EVAL_TABLE_VERSION_PROP.to_string(), "2".to_string())])
                .build(),
        )
        .await
        .unwrap();
    let engine = w.engine().await;
    let err = query(&engine, IDS).await.unwrap_err();
    assert!(err.to_string().contains("unavailable"), "{err}");
    assert_eq!(
        query(&engine, "SELECT count(*) FROM traces").await.unwrap(),
        ["0"]
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn the_eval_directory_does_not_open_its_siblings() {
    let w = Warehouse::new("sibling", true).await;
    let store = w.scores().await;
    create(&store, "a", 0.5).await;
    let secret = w.dir.join(NS).join("secret.csv");
    std::fs::write(&secret, "x\n1\n").unwrap();
    let engine = w.engine().await;
    assert_eq!(query(&engine, IDS).await.unwrap(), ["a"]);
    let sql = format!("SELECT * FROM read_csv('{}')", secret.display());
    assert!(query(&engine, &sql).await.is_err(), "{sql}");
}

fn content(value: f64) -> crate::writer::evals::scores::Content {
    parse_create(&serde_json::json!({
        "name": "accuracy",
        "value_type": "NUMERIC",
        "numeric_value": value,
        "subject_type": "TRACE",
        "subject_id": "t1",
        "source": "HUMAN",
    }))
    .unwrap()
    .1
}

/// A writer whose clock reads `micros`, as a second writer process with a skewed clock would.
async fn writer_at(w: &Warehouse, micros: i64) -> EvalStore {
    w.scores().await.with_clock(Arc::new(move || micros))
}

/// Through the SQL gate, as a Flight SQL client's query runs.
async fn gated(engine: &DuckDbEngine, sql: &str) -> Result<Vec<String>, ReadError> {
    match crate::query_service::sql_policy::validate(sql)? {
        crate::query_service::sql_policy::Checked::Query(scoped) => query(engine, &scoped).await,
        other => panic!("{other:?}"),
    }
}

const RESOLVED: &str = "SELECT score_id || ' r' || revision || ' v' || numeric_value || ' c' || \
     epoch_ms(created_at) || ' u' || epoch_ms(updated_at) FROM scores ORDER BY score_id";

/// Each score is the design §12 S1 case named beside it; the clock values are microseconds.
async fn histories(w: &Warehouse) {
    let (t1, t2, t3) = (1_000_000, 2_000_000, 3_000_000);
    // A replayed create, stamped after the update, must not win (newest-wins would read 0.1).
    writer_at(w, t1)
        .await
        .create(vec![(Some("late-replay".into()), content(0.1))])
        .await
        .unwrap();
    writer_at(w, t2)
        .await
        .update("late-replay", 1, content(0.2))
        .await
        .unwrap();
    writer_at(w, t3)
        .await
        .create(vec![(Some("late-replay".into()), content(0.1))])
        .await
        .unwrap();
    // A replay from a writer whose clock is behind the original create: still the update,
    // and created_at moves earlier, never later (earliest-row-wins would read 0.1).
    writer_at(w, t2)
        .await
        .create(vec![(Some("early-replay".into()), content(0.1))])
        .await
        .unwrap();
    writer_at(w, t3)
        .await
        .update("early-replay", 1, content(0.2))
        .await
        .unwrap();
    writer_at(w, t1)
        .await
        .create(vec![(Some("early-replay".into()), content(0.1))])
        .await
        .unwrap();
    // The newer revision carries the older clock (ordering updates by clock would read 0.2).
    writer_at(w, t1)
        .await
        .create(vec![(Some("skewed-update".into()), content(0.1))])
        .await
        .unwrap();
    writer_at(w, t3)
        .await
        .update("skewed-update", 1, content(0.2))
        .await
        .unwrap();
    writer_at(w, t2)
        .await
        .update("skewed-update", 2, content(0.3))
        .await
        .unwrap();
    // Creates only, with different content, the later clock committed first: the earliest
    // create wins (newest-create-wins would read 0.2).
    writer_at(w, t2)
        .await
        .create(vec![(Some("creates-only".into()), content(0.2))])
        .await
        .unwrap();
    writer_at(w, t1)
        .await
        .create(vec![(Some("creates-only".into()), content(0.1))])
        .await
        .unwrap();
    // A create retried by one writer is one logical score, and keeps its created_at.
    let retry = writer_at(w, t1).await;
    for _ in 0..2 {
        retry
            .create(vec![(Some("retried".into()), content(0.5))])
            .await
            .unwrap();
    }
    // Deleted, then a late create arrives: stays deleted.
    let w1 = writer_at(w, t1).await;
    w1.create(vec![(Some("deleted".into()), content(0.1))])
        .await
        .unwrap();
    w1.delete("deleted").await.unwrap();
    writer_at(w, t3)
        .await
        .create(vec![(Some("deleted".into()), content(0.1))])
        .await
        .unwrap();
    // A delete of an id with no create hides a later create of it.
    w1.delete("never-created").await.unwrap();
    writer_at(w, t2)
        .await
        .create(vec![(Some("never-created".into()), content(0.1))])
        .await
        .unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn scores_resolve_by_row_kind_and_revision_never_by_clock() {
    let w = Warehouse::new("resolve", true).await;
    histories(&w).await;
    let engine = w.engine().await;
    assert_eq!(
        gated(&engine, RESOLVED).await.unwrap(),
        [
            "creates-only r1 v0.1 c1000 u1000",
            "early-replay r2 v0.2 c1000 u3000",
            "late-replay r2 v0.2 c1000 u2000",
            "retried r1 v0.5 c1000 u1000",
            "skewed-update r3 v0.3 c1000 u2000",
        ]
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn the_sql_relation_resolves_every_score_as_the_writer_does() {
    let w = Warehouse::new("parity", true).await;
    histories(&w).await;
    let store = w.scores().await;
    let engine = w.engine().await;
    let ids = query(
        &engine,
        "SELECT DISTINCT score_id FROM scores_rows ORDER BY score_id",
    )
    .await
    .unwrap();
    assert_eq!(ids.len(), 7);
    for id in ids {
        let sql = format!("SELECT revision FROM scores WHERE score_id = '{id}'");
        let read = gated(&engine, &sql).await.unwrap();
        let writer = store.resolved(&id).await.unwrap().map(|r| r.to_string());
        assert_eq!(read.first().cloned(), writer, "{id}");
        assert!(read.len() <= 1, "{id}: {read:?}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn scores_join_traces_and_hide_their_stored_rows() {
    let w = Warehouse::new("relation", true).await;
    create(&w.scores().await, "a", 0.5).await;
    let engine = w.engine().await;
    assert_eq!(
        engine.relations(),
        [
            "traces",
            "datasets",
            "dataset_items",
            "dataset_item_revisions",
            "dataset_versions",
            "dataset_version_items",
            "scores",
            "experiment_runs",
            "experiment_results",
            "experiment_run_counts"
        ]
    );
    let crate::query_service::sql_policy::Checked::Query(all) =
        crate::query_service::sql_policy::validate("SELECT * FROM scores").unwrap()
    else {
        unreachable!()
    };
    let schema = engine.schema(&all).await.unwrap();
    let columns: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
    assert_eq!(&columns[..3], ["score_id", "name", "value_type"]);
    assert_eq!(&columns[14..], ["revision", "created_at", "updated_at"]);
    assert!(!columns.contains(&"op") && !columns.contains(&"content_hash"));
    assert_eq!(
        gated(
            &engine,
            "SELECT count(*) FROM scores s LEFT JOIN traces_latest t ON t.trace_id = s.trace_id"
        )
        .await
        .unwrap(),
        ["1"]
    );
    for sql in [
        "SELECT * FROM scores_rows",
        "WITH scores_rows AS (SELECT 1 AS x) SELECT * FROM scores",
        "WITH scores AS (SELECT 1 AS x) SELECT * FROM scores",
    ] {
        assert!(
            matches!(gated(&engine, sql).await, Err(ReadError::Rejected(_))),
            "{sql}"
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn without_iceberg_scores_fail_cleanly_and_traces_still_read() {
    let w = Warehouse::new("parquet", true).await;
    let engine = DuckDbEngine::new(Source::Parquet {
        location: w.dir.display().to_string(),
    })
    .await
    .unwrap();
    assert_eq!(engine.relations(), ["traces"]);
    let err = gated(&engine, "SELECT count(*) FROM scores")
        .await
        .unwrap_err();
    assert!(
        err.to_string().contains("eval table scores is unavailable"),
        "{err}"
    );
    assert_eq!(
        gated(&engine, "SELECT count(*) FROM traces").await.unwrap(),
        ["0"]
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn explain_names_no_table_for_a_scan_it_cannot_attribute() {
    let w = Warehouse::new("explain", true).await;
    create(&w.scores().await, "a", 0.5).await;
    let engine = w.engine().await;
    let explain = |sql: &str| match crate::query_service::sql_policy::validate(sql).unwrap() {
        crate::query_service::sql_policy::Checked::Explain(s) => s,
        other => panic!("{other:?}"),
    };
    let both = engine
        .explain(&explain(
            "EXPLAIN SELECT s.score_id FROM scores s JOIN traces t ON t.trace_id = s.trace_id",
        ))
        .await
        .unwrap();
    assert_eq!(both.matches("SCAN").count(), 2, "{both}");
    assert!(!both.contains("traces"), "{both}");
    let traces = engine
        .explain(&explain("EXPLAIN SELECT count(*) FROM traces"))
        .await
        .unwrap();
    assert!(traces.contains("SCAN traces"), "{traces}");
}

/// Rows the writer cannot produce, resolved by the relation's SQL over a hand-built table.
#[test]
fn ties_break_by_content_hash_and_an_update_without_a_create_is_hidden() {
    let conn = duckdb::Connection::open_in_memory().unwrap();
    let columns: Vec<String> = evals::scores_columns()
        .iter()
        .map(|&(name, ty, _)| {
            let ty = match ty {
                evals::ColumnType::Str => "VARCHAR",
                evals::ColumnType::F64 => "DOUBLE",
                evals::ColumnType::Bool => "BOOLEAN",
                evals::ColumnType::I64 => "BIGINT",
                evals::ColumnType::Timestamptz => "TIMESTAMPTZ",
            };
            format!("{name} {ty}")
        })
        .collect();
    conn.execute_batch(&format!(
        "CREATE TABLE scores_rows ({});",
        columns.join(", ")
    ))
    .unwrap();
    let row = |id: &str, op: &str, revision: i64, value: f64, hash: &str, at: &str| {
        conn.execute(
            "INSERT INTO scores_rows (score_id, op, revision, numeric_value, content_hash, written_at) \
             VALUES (?, ?, ?, ?, ?, ?::TIMESTAMPTZ)",
            duckdb::params![id, op, revision, value, hash, at],
        )
        .unwrap();
    };
    row("tie", "CREATE", 1, 0.2, "b", "2026-01-01 00:00:01+00");
    row("tie", "CREATE", 1, 0.1, "a", "2026-01-01 00:00:01+00");
    row(
        "orphan-update",
        "UPDATE",
        2,
        0.5,
        "c",
        "2026-01-01 00:00:01+00",
    );
    let crate::query_service::sql_policy::Checked::Query(sql) =
        crate::query_service::sql_policy::validate(
            "SELECT score_id || ' v' || numeric_value FROM scores ORDER BY score_id",
        )
        .unwrap()
    else {
        unreachable!()
    };
    let got: Vec<String> = conn
        .prepare(&sql)
        .unwrap()
        .query_map([], |r| r.get::<_, String>(0))
        .unwrap()
        .map(Result::unwrap)
        .collect();
    assert_eq!(got, ["tie v0.1"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn dataset_relations_resolve_items_and_keep_published_versions_fixed() {
    let w = Warehouse::new("datasets", true).await;
    let store = w.datasets().await;
    let golden = parse_dataset_create(&serde_json::json!({ "name": "golden" }))
        .unwrap()
        .1;
    store
        .create_dataset(Some("d".into()), golden)
        .await
        .unwrap();
    let items = vec![item("a", "q1"), item("b", "q2"), item("c", "q3")];
    store.add_items("d", items).await.unwrap();
    store
        .update_item("d", "a", 1, edit(1, "q1 v2"))
        .await
        .unwrap();
    store.delete_item("d", "c", 1).await.unwrap();
    let v1 = store
        .publish("d", Some("first".into()), None)
        .await
        .unwrap();
    assert_eq!(v1, (1, true));
    store
        .update_item("d", "a", 2, edit(2, "q1 v3"))
        .await
        .unwrap();
    let archive = serde_json::json!({ "if_revision": 1, "input": "q2", "status": "archived" });
    let archive = parse_item_update(&archive).unwrap().1;
    store.update_item("d", "b", 1, archive).await.unwrap();
    assert_eq!(store.publish("d", None, None).await.unwrap(), (2, true));
    let renamed = serde_json::json!({
        "if_revision": 1, "name": "golden", "description": "v2", "status": "active"
    });
    let renamed = parse_dataset_update(&renamed).unwrap().1;
    store.update_dataset("d", 1, renamed).await.unwrap();
    let other = parse_dataset_create(&serde_json::json!({ "name": "other" }))
        .unwrap()
        .1;
    store.create_dataset(Some("e".into()), other).await.unwrap();
    store
        .add_items("e", vec![item("a", "elsewhere")])
        .await
        .unwrap();
    store.publish("e", None, None).await.unwrap();

    let engine = w.engine().await;
    let read = |sql: &'static str| {
        let engine = &engine;
        async move { gated(engine, sql).await.unwrap() }
    };
    assert_eq!(
        read(
            "SELECT dataset_id || ' r' || revision || ' ' || description || ' ' || \
             (updated_at > created_at) FROM datasets WHERE name = 'golden'"
        )
        .await,
        ["d r2 v2 true"]
    );
    assert_eq!(
        read(
            "SELECT item_id || ' r' || revision || ' ' || status || ' ' || input \
             FROM dataset_items WHERE dataset_id = 'd' ORDER BY item_id"
        )
        .await,
        ["a r3 active \"q1 v3\"", "b r2 archived \"q2\""]
    );
    assert_eq!(
        read(
            "SELECT item_id || ' r' || revision || ' ' || status FROM dataset_item_revisions \
             WHERE dataset_id = 'd' ORDER BY item_id, revision"
        )
        .await,
        [
            "a r1 active",
            "a r2 active",
            "a r3 active",
            "b r1 active",
            "b r2 archived",
            "c r1 active",
            "c r2 deleted"
        ]
    );
    assert_eq!(
        read(
            "SELECT count(*) FROM dataset_items i JOIN dataset_item_revisions r \
             ON r.dataset_id = i.dataset_id AND r.item_id = i.item_id AND r.revision = 1 \
             AND r.written_at = i.created_at"
        )
        .await,
        ["3"]
    );
    assert_eq!(
        read(
            "SELECT dataset_id || ' ' || version || ' ' || item_count || ' ' || \
             coalesce(description, '-') FROM dataset_versions ORDER BY dataset_id, version"
        )
        .await,
        ["d 1 2 first", "d 2 1 -", "e 1 1 -"]
    );
    assert_eq!(
        read(
            "SELECT version || ' ' || item_id || ' r' || item_revision || ' ' || input \
             FROM dataset_version_items WHERE dataset_id = 'd' ORDER BY version, item_id"
        )
        .await,
        ["1 a r2 \"q1 v2\"", "1 b r1 \"q2\"", "2 a r3 \"q1 v3\""]
    );
    for sql in [
        "SELECT * FROM dataset_items_rows",
        "SELECT * FROM dataset_versions_rows",
        "WITH datasets_rows AS (SELECT 1 AS x) SELECT * FROM datasets",
        "WITH dataset_version_items AS (SELECT 1 AS x) SELECT * FROM dataset_version_items",
    ] {
        assert!(
            matches!(gated(&engine, sql).await, Err(ReadError::Rejected(_))),
            "{sql}"
        );
    }
}

/// Design §5.2: a reader whose `dataset_items` refresh lags its `dataset_versions` one would
/// join a new version to revisions it cannot see, and read it short.
#[tokio::test(flavor = "multi_thread")]
async fn a_version_reads_whole_or_not_at_all_when_the_items_refresh_lags() {
    let w = Warehouse::new("refresh-order", true).await;
    let store = w.datasets().await;
    let golden = parse_dataset_create(&serde_json::json!({ "name": "golden" }))
        .unwrap()
        .1;
    store
        .create_dataset(Some("d".into()), golden)
        .await
        .unwrap();
    let engine = w.engine().await;
    let writer = Arc::clone(&store);
    let publish = async move {
        let items = vec![item("a", "q1"), item("b", "q2")];
        writer.add_items("d", items).await.unwrap();
        assert_eq!(writer.publish("d", None, None).await.unwrap(), (1, true));
    };
    engine
        .reload_evals_holding((evals::DATASET_ITEMS, Box::pin(publish)))
        .await;
    // One query reads one set; two could straddle a background refresh.
    const READ: &str = "SELECT (SELECT count(*) FROM dataset_versions WHERE dataset_id = 'd') \
         || ' ' || (SELECT count(*) FROM dataset_version_items WHERE dataset_id = 'd')";
    let read = gated(&engine, READ).await.unwrap();
    assert!(
        read == ["0 0"] || read == ["1 2"],
        "version 1 read short: {read:?}"
    );
    let scoped = crate::query_service::sql_policy::validate_and_scope(READ).unwrap();
    eventually(&engine, &scoped, &["1 2"]).await;
}
