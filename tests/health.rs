// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

#![cfg(all(feature = "duckdb-engine", feature = "dashboard", unix))]

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use iceberg::io::{FileIO, LocalFsStorageFactory};
use iceberg::memory::{MemoryCatalogBuilder, MEMORY_CATALOG_WAREHOUSE};
use iceberg::spec::{
    DataContentType, DataFileBuilder, DataFileFormat, FormatVersion, ManifestList,
    ManifestListWriter, NestedField, PrimitiveType, Schema, Type,
};
use iceberg::transaction::{ApplyTransactionAction, Transaction};
use iceberg::{Catalog, CatalogBuilder, NamespaceIdent, TableCreation};
use serde_json::Value;

const RELOCATED_SUFFIX: &str = "relocated";

fn local_path(url: &str) -> PathBuf {
    PathBuf::from(url.strip_prefix("file://").unwrap_or(url))
}

fn current_snapshot(metadata: &Value) -> &Value {
    let id = metadata["current-snapshot-id"]
        .as_i64()
        .expect("current-snapshot-id");
    metadata["snapshots"]
        .as_array()
        .expect("snapshots")
        .iter()
        .find(|s| s["snapshot-id"].as_i64() == Some(id))
        .expect("current snapshot")
}

/// Every path the scan follows, exactly as stored: the manifest-list path, then each manifest_path.
fn stored_paths(metadata_json: &Path) -> Vec<String> {
    let metadata: Value =
        serde_json::from_slice(&std::fs::read(metadata_json).expect("read metadata")).unwrap();
    let list_path = current_snapshot(&metadata)["manifest-list"]
        .as_str()
        .unwrap()
        .to_string();
    let list = ManifestList::parse_with_version(
        &std::fs::read(local_path(&list_path)).expect("read manifest list"),
        FormatVersion::V2,
    )
    .unwrap();
    let mut paths = vec![list_path];
    paths.extend(list.consume_entries().into_iter().map(|m| m.manifest_path));
    paths
}

fn report_prefix(metadata_json: &Path, prefix: &str) -> (usize, usize) {
    let paths = stored_paths(metadata_json);
    let outside = paths.iter().filter(|p| !p.starts_with(prefix)).count();
    println!(
        "{}: {} paths, {} outside {prefix}",
        metadata_json.display(),
        paths.len(),
        outside
    );
    (paths.len(), outside)
}

fn copy_prefix(copy_dir: &Path) -> String {
    format!("file://{}/", copy_dir.canonicalize().unwrap().display())
}

// Dev-only: rewrites a private copy of SpurDB metadata so it reads only from the copy.
// SPURDB_HEALTH_RELOCATE=<copy's metadata.json> cargo test --test health -- --ignored relocate
#[tokio::test]
#[ignore]
async fn relocate_pinned_copy() {
    let source =
        PathBuf::from(std::env::var("SPURDB_HEALTH_RELOCATE").expect("SPURDB_HEALTH_RELOCATE"));
    let dir = source.parent().unwrap().to_path_buf();
    let prefix = copy_prefix(&dir);

    let mut metadata: Value = serde_json::from_slice(&std::fs::read(&source).unwrap()).unwrap();
    let snapshot = current_snapshot(&metadata).clone();
    let old_list = snapshot["manifest-list"].as_str().unwrap();
    let list_name = Path::new(old_list).file_stem().unwrap().to_str().unwrap();
    let new_list = format!("{prefix}{list_name}-{RELOCATED_SUFFIX}.avro");

    let list = ManifestList::parse_with_version(
        &std::fs::read(dir.join(Path::new(old_list).file_name().unwrap())).unwrap(),
        FormatVersion::V2,
    )
    .unwrap();
    let manifests: Vec<_> = list
        .consume_entries()
        .into_iter()
        .map(|mut m| {
            let name = Path::new(&m.manifest_path)
                .file_name()
                .unwrap()
                .to_str()
                .unwrap();
            assert!(
                dir.join(name).is_file(),
                "manifest {name} missing from the copy"
            );
            m.manifest_path = format!("{prefix}{name}");
            m
        })
        .collect();

    let file_io = FileIO::new_with_fs();
    let writer = file_io
        .new_output(&new_list)
        .unwrap()
        .writer()
        .await
        .unwrap();
    let mut list_writer = ManifestListWriter::v2(
        writer,
        snapshot["snapshot-id"].as_i64().unwrap(),
        snapshot["parent-snapshot-id"].as_i64(),
        snapshot["sequence-number"].as_i64().unwrap(),
    );
    list_writer.add_manifests(manifests.into_iter()).unwrap();
    list_writer.close().await.unwrap();

    let id = snapshot["snapshot-id"].as_i64().unwrap();
    for s in metadata["snapshots"].as_array_mut().unwrap() {
        if s["snapshot-id"].as_i64() == Some(id) {
            s["manifest-list"] = Value::String(new_list.clone());
        }
    }
    let stem = source
        .file_name()
        .unwrap()
        .to_str()
        .unwrap()
        .trim_end_matches(".metadata.json");
    let target = dir.join(format!("{stem}-{RELOCATED_SUFFIX}.metadata.json"));
    std::fs::write(&target, serde_json::to_vec(&metadata).unwrap()).unwrap();

    let (total, outside) = report_prefix(&target, &prefix);
    assert_eq!(
        outside, 0,
        "relocated metadata still points outside the copy"
    );
    let (control_total, control_outside) = report_prefix(&source, &prefix);
    assert_eq!(control_total, total);
    assert_eq!(
        control_outside, control_total,
        "positive control: original must be all outside"
    );
    println!("relocated: {}", target.display());
}

fn tempdir(tag: &str) -> PathBuf {
    let d = PathBuf::from(env!("CARGO_TARGET_TMPDIR"))
        .join(format!("health-{tag}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&d);
    std::fs::create_dir_all(&d).expect("create temp dir");
    d
}

/// A metadata-only table: one fast_append per batch of synthetic file sizes; no data file exists.
async fn fixture(tag: &str, appends: &[Vec<u64>]) -> String {
    fixture_versions(tag, appends).await.pop().unwrap()
}

/// The metadata location after each append, oldest first.
async fn fixture_versions(tag: &str, appends: &[Vec<u64>]) -> Vec<String> {
    let warehouse = format!("file://{}", tempdir(tag).display());
    let catalog = MemoryCatalogBuilder::default()
        .with_storage_factory(Arc::new(LocalFsStorageFactory))
        .load(
            "health",
            HashMap::from([(MEMORY_CATALOG_WAREHOUSE.to_string(), warehouse)]),
        )
        .await
        .unwrap();
    let ns = NamespaceIdent::new("ns".into());
    catalog.create_namespace(&ns, HashMap::new()).await.unwrap();
    let schema = Schema::builder()
        .with_fields(vec![NestedField::required(
            1,
            "id",
            Type::Primitive(PrimitiveType::Long),
        )
        .into()])
        .build()
        .unwrap();
    let mut table = catalog
        .create_table(
            &ns,
            TableCreation::builder()
                .name("t".into())
                .schema(schema)
                .build(),
        )
        .await
        .unwrap();
    let mut versions = Vec::new();
    for (i, sizes) in appends.iter().enumerate() {
        let files = sizes.iter().enumerate().map(|(j, &bytes)| {
            DataFileBuilder::default()
                .content(DataContentType::Data)
                .file_path(format!(
                    "{}/data/{i}-{j}.parquet",
                    table.metadata().location()
                ))
                .file_format(DataFileFormat::Parquet)
                .record_count(1)
                .file_size_in_bytes(bytes)
                .partition_spec_id(table.metadata().default_partition_spec_id())
                .build()
                .unwrap()
        });
        let tx = Transaction::new(&table);
        let tx = tx.fast_append().add_data_files(files).apply(tx).unwrap();
        table = tx.commit(&catalog).await.unwrap();
        versions.push(table.metadata_location().unwrap().to_string());
    }
    versions
}

// Port 1 refuses connections, so a test never writes into a developer's running SpurDB.
const NO_SERVER: &str = "127.0.0.1:1";

fn health(metadata: &str, args: &[&str], writer: &str, query: &str) -> String {
    let out = std::process::Command::new(env!("CARGO_BIN_EXE_spurdb"))
        .arg("health")
        .arg(metadata)
        .args(args)
        .env("SPURDB_WRITER_HOST", writer)
        .env("SPURDB_QUERY_HOST", query)
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "spurdb health failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8(out.stdout).unwrap()
}

fn health_json(metadata: &str) -> Value {
    serde_json::from_str(&health(metadata, &["--json"], NO_SERVER, NO_SERVER)).unwrap()
}

fn checks(report: &Value) -> Vec<String> {
    report["findings"]
        .as_array()
        .unwrap()
        .iter()
        .map(|f| f["check"].as_str().unwrap().to_string())
        .collect()
}

#[tokio::test]
async fn unhealthy_fixture_reports_small_files_and_snapshot_growth() {
    let appends: Vec<Vec<u64>> = (0..120).map(|i| vec![1_000 + i]).collect();
    let report = health_json(&fixture("unhealthy", &appends).await);
    let m = &report["metrics"];
    assert_eq!(
        (m["data_files"].as_u64(), m["snapshots"].as_u64()),
        (Some(120), Some(120))
    );
    assert!(m["max_file_bytes"].as_u64().unwrap() < 1 << 20);
    let found = checks(&report);
    for check in ["small_files", "snapshot_growth"] {
        assert!(
            found.iter().any(|c| c == check),
            "{check} missing: {found:?}"
        );
    }
}

#[tokio::test]
async fn healthy_fixture_reports_no_findings() {
    let report = health_json(&fixture("healthy", &[vec![256 << 20; 4]]).await);
    let m = &report["metrics"];
    assert_eq!(
        (m["data_files"].as_u64(), m["snapshots"].as_u64()),
        (Some(4), Some(1))
    );
    assert_eq!(checks(&report), Vec::<String>::new());
}

/// Criterion 2 on the real table; SPURDB_HEALTH_PINNED_METADATA names the relocated private copy.
#[test]
#[ignore]
fn pinned_02137_findings() {
    let path =
        std::env::var("SPURDB_HEALTH_PINNED_METADATA").expect("SPURDB_HEALTH_PINNED_METADATA");
    let report = health_json(&path);
    let m = &report["metrics"];
    assert!(m["max_file_bytes"].as_u64().unwrap() < 1 << 20);
    assert_eq!(m["snapshots"].as_u64(), Some(1_275));
    let found = checks(&report);
    for check in ["small_files", "snapshot_growth"] {
        assert!(
            found.iter().any(|c| c == check),
            "{check} missing: {found:?}"
        );
    }
    println!("{report}");
}

const START_SERVER_LINE: &str =
    "History is off: run \"spurdb start-server\" to keep a trend of this table.";
const AGENT_LINE_PREFIX: &str = "Your agent's own sessions can be traced here too";

#[tokio::test]
async fn without_a_server_history_is_off_and_the_footer_says_start_server() {
    let table = fixture("history-off", &[vec![256 << 20; 4]]).await;
    let report = health_json(&table);
    assert_eq!(report["history"]["status"], "off");
    assert_eq!(report["next_steps"], serde_json::json!([START_SERVER_LINE]));
    let text = health(&table, &[], NO_SERVER, NO_SERVER);
    assert_eq!(text.lines().last(), Some(START_SERVER_LINE), "{text}");
}

/// The listeners are dropped on return, so the ports are free for the server.
fn free_ports(n: usize) -> Vec<String> {
    let listeners: Vec<_> = (0..n)
        .map(|_| std::net::TcpListener::bind("127.0.0.1:0").unwrap())
        .collect();
    listeners
        .iter()
        .map(|l| l.local_addr().unwrap().to_string())
        .collect()
}

struct Server(tokio::process::Child, PathBuf);

impl Server {
    async fn start(tag: &str, writer: &str, query: &str) -> Server {
        let dir = tempdir(tag);
        let others = free_ports(3);
        let log = std::fs::File::create(dir.join("server.log")).unwrap();
        let child = tokio::process::Command::new(env!("CARGO_BIN_EXE_spurdb"))
            .arg("start-server")
            .arg("--storage-path")
            .arg(dir.join("iceberg"))
            .current_dir(&dir)
            .kill_on_drop(true)
            .env("SPURDB_WRITER_HOST", writer)
            .env("SPURDB_QUERY_HOST", query)
            .env("SPURDB_QUERY_METRICS_HOST", &others[0])
            .env("SPURDB_DASHBOARD_HOST", &others[1])
            .env("SPURDB_DASHBOARD_METRICS_ADDR", &others[2])
            .env("SPURDB_QUERY_CACHE_DIR", dir.join("cache"))
            .env("SPURDB_DASHBOARD_QUERY_URL", "http://127.0.0.1:1")
            .env("SPURDB_ICEBERG_COMMIT_INTERVAL_MS", "0")
            .env("SPURDB_QUERY_CATALOG_PRE_FETCH_MS", "0")
            .stdout(log.try_clone().unwrap())
            .stderr(log)
            .spawn()
            .unwrap();
        let mut server = Server(child, dir.join("server.log"));
        for _ in 0..300 {
            if let Some(status) = server.0.try_wait().unwrap() {
                panic!("server exited {status}: {}", server.log());
            }
            if reqwest::get(format!("http://{writer}/health"))
                .await
                .is_ok_and(|r| r.status().is_success())
            {
                return server;
            }
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        }
        panic!("server not ready: {}", server.log());
    }

    fn log(&self) -> String {
        std::fs::read_to_string(&self.1).unwrap_or_default()
    }
}

#[tokio::test]
async fn with_a_server_the_run_is_written_and_trend_reads_it_back() {
    let ports = free_ports(2);
    let (writer, query) = (ports[0].clone(), ports[1].clone());
    let server = Server::start("history-on", &writer, &query).await;
    let versions = fixture_versions(
        "history-on-table",
        &[vec![256 << 20; 4], vec![256 << 20; 4]],
    )
    .await;
    // Each commit writes a new metadata file; --trend must still link runs of the same table.
    let (table, after_second_commit) = (&versions[0], &versions[1]);

    let first: Value = serde_json::from_str(&health(table, &["--json"], &writer, &query)).unwrap();
    assert_eq!(first["history"]["status"], "written", "{}", server.log());
    let steps = first["next_steps"].as_array().unwrap();
    assert_eq!(steps.len(), 1);
    assert!(steps[0].as_str().unwrap().starts_with(AGENT_LINE_PREFIX));
    let text = health(table, &[], &writer, &query);
    assert!(
        text.lines().last().unwrap().starts_with(AGENT_LINE_PREFIX),
        "{text}"
    );

    // Another table's run, newest of all: --trend must not compare against it.
    let other = fixture("history-on-other", &[vec![1_000]]).await;
    let written: Value =
        serde_json::from_str(&health(&other, &["--json"], &writer, &query)).unwrap();
    assert_eq!(written["history"]["status"], "written");

    let read = spurdb::dashboard::ReadClient::connect(&format!("http://{query}"))
        .await
        .unwrap();
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    loop {
        let rows = read
            .query("SELECT count(*) FROM traces_latest WHERE service_name = 'spurdb-health'")
            .await;
        let n = rows.ok().and_then(|b| {
            b.first().map(|b| {
                b.column(0)
                    .as_any()
                    .downcast_ref::<arrow::array::Int64Array>()
                    .unwrap()
                    .value(0)
            })
        });
        if n == Some(3) {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "3 runs not readable within 10 s (saw {n:?})\n{}",
            server.log()
        );
        tokio::time::sleep(std::time::Duration::from_millis(250)).await;
    }
    // NO_SERVER as the writer: the trend run itself adds no span.
    let report: Value = serde_json::from_str(&health(
        after_second_commit,
        &["--json", "--trend"],
        NO_SERVER,
        &query,
    ))
    .unwrap();
    let trend = report["trend"].clone();
    assert_eq!(trend["runs"], 2, "{trend}");
    assert_eq!(
        trend["metrics"]["data_files"],
        serde_json::json!({"from": 4, "to": 8, "change": 4}),
        "{trend}"
    );
    assert!(trend["since"].is_string(), "{trend}");
}

/// Every file under `dir` with its size and modification time, sorted.
fn listing(dir: &Path) -> Vec<(PathBuf, u64, std::time::SystemTime)> {
    let mut out = Vec::new();
    for entry in std::fs::read_dir(dir).unwrap() {
        let entry = entry.unwrap();
        let meta = entry.metadata().unwrap();
        if meta.is_dir() {
            out.extend(listing(&entry.path()));
        } else {
            out.push((entry.path(), meta.len(), meta.modified().unwrap()));
        }
    }
    out.sort();
    out
}

#[tokio::test]
async fn a_table_directory_reads_its_newest_metadata_and_changes_nothing() {
    let versions = fixture_versions("table-dir", &[vec![1_000; 2], vec![1_000; 3]]).await;
    let metadata = local_path(&versions[1]);
    let table_dir = metadata.parent().unwrap().parent().unwrap().to_path_buf();
    let before = listing(&table_dir);

    // A bare path, not a URL: the CLI must turn it into one.
    let by_dir = health_json(table_dir.to_str().unwrap());
    assert_eq!(by_dir["metrics"]["data_files"], 5, "{by_dir}");
    assert_eq!(by_dir["metadata"], versions[1].as_str());
    let by_file = health_json(metadata.to_str().unwrap());
    assert_eq!(by_file["metrics"], by_dir["metrics"]);
    assert_eq!(
        listing(&table_dir),
        before,
        "health wrote into the table directory"
    );

    // Positive control: the listing does see a new file.
    std::fs::write(table_dir.join("probe"), "x").unwrap();
    assert_ne!(listing(&table_dir), before);
}

type Requests = Arc<std::sync::Mutex<Vec<String>>>;

/// A REST catalog that serves one table's metadata and records every request.
async fn fake_rest_catalog(metadata_location: String) -> (String, Requests) {
    use axum::routing::get;
    let metadata: Value =
        serde_json::from_slice(&std::fs::read(local_path(&metadata_location)).unwrap()).unwrap();
    let requests: Requests = Arc::default();
    let seen = Arc::clone(&requests);
    let app = axum::Router::new()
        .route(
            "/v1/config",
            get(|| async { axum::Json(serde_json::json!({"defaults": {}, "overrides": {}})) }),
        )
        .route(
            "/v1/namespaces/{ns}/tables/{table}",
            get(move || {
                let body = serde_json::json!({
                    "metadata-location": metadata_location,
                    "metadata": metadata,
                    "config": {},
                });
                async move { axum::Json(body) }
            }),
        )
        .layer(axum::middleware::from_fn(
            move |req: axum::extract::Request, next: axum::middleware::Next| {
                let seen = Arc::clone(&seen);
                async move {
                    seen.lock()
                        .unwrap()
                        .push(format!("{} {}", req.method(), req.uri().path()));
                    next.run(req).await
                }
            },
        ));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let uri = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    (uri, requests)
}

#[tokio::test(flavor = "multi_thread")]
async fn a_rest_catalog_table_is_loaded_with_get_requests_only() {
    let table = fixture("rest", &[vec![1_000; 3]]).await;
    let (uri, requests) = fake_rest_catalog(table.clone()).await;
    let out = tokio::process::Command::new(env!("CARGO_BIN_EXE_spurdb"))
        .args(["health", "prod.ns.t", "--json"])
        .env("SPURDB_ICEBERG_CATALOG", "rest")
        .env("SPURDB_ICEBERG_CATALOG_URI", &uri)
        .env("SPURDB_WRITER_HOST", NO_SERVER)
        .env("SPURDB_QUERY_HOST", NO_SERVER)
        .output()
        .await
        .unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let report: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(report["metrics"]["data_files"], 3, "{report}");
    assert_eq!(report["metadata"], table.as_str());
    let requests = requests.lock().unwrap().clone();
    assert!(
        requests.contains(&"GET /v1/namespaces/ns/tables/t".to_string()),
        "{requests:?}"
    );
    assert!(
        requests.iter().all(|r| r.starts_with("GET ")),
        "{requests:?}"
    );
}

#[test]
fn a_catalog_table_without_rest_config_is_refused() {
    let out = std::process::Command::new(env!("CARGO_BIN_EXE_spurdb"))
        .args(["health", "prod.ns.t", "--json"])
        .env_remove("SPURDB_ICEBERG_CATALOG")
        .env("SPURDB_WRITER_HOST", NO_SERVER)
        .output()
        .unwrap();
    assert!(!out.status.success());
    let err = String::from_utf8_lossy(&out.stderr);
    assert!(err.contains("SPURDB_ICEBERG_CATALOG=rest"), "{err}");
}

#[test]
fn a_missing_metadata_file_is_reported_as_missing_not_as_a_catalog_table() {
    let out = std::process::Command::new(env!("CARGO_BIN_EXE_spurdb"))
        .args(["health", "00003-abc.metadata.json", "--json"])
        .env("SPURDB_ICEBERG_CATALOG", "rest")
        .env("SPURDB_ICEBERG_CATALOG_URI", "http://127.0.0.1:1")
        .env("SPURDB_WRITER_HOST", NO_SERVER)
        .output()
        .unwrap();
    assert!(!out.status.success());
    let err = String::from_utf8_lossy(&out.stderr);
    assert!(err.contains("no such file or directory"), "{err}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_writer_that_never_answers_is_not_reported_as_missing() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let writer = listener.local_addr().unwrap().to_string();
    tokio::spawn(async move {
        let mut held = Vec::new();
        while let Ok((socket, _)) = listener.accept().await {
            held.push(socket);
        }
    });
    let table = fixture("slow-writer", &[vec![256 << 20; 4]]).await;
    let report: Value = serde_json::from_str(
        &tokio::task::spawn_blocking(move || health(&table, &["--json"], &writer, NO_SERVER))
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(report["history"]["status"], "error", "{report}");
    assert!(
        report["history"]["detail"]
            .as_str()
            .unwrap()
            .contains("did not acknowledge"),
        "{report}"
    );
    assert_eq!(report["next_steps"], serde_json::json!([]));
}
