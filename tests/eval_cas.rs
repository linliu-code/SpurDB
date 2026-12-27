// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

//! Compare-and-set commits on a table snapshot through a pinned-base catalog.
//! REST cases need `SPURDB_TEST_REST_URI` (apache/iceberg-rest-fixture, warehouse at the same host path).

use std::collections::HashMap;
use std::sync::Arc;

use iceberg::spec::{
    DataContentType, DataFile, DataFileBuilder, DataFileFormat, NestedField, PrimitiveType, Schema,
    Struct, Type,
};
use iceberg::table::Table;
use iceberg::transaction::{ApplyTransactionAction, Transaction};
use iceberg::{Catalog, CatalogBuilder, ErrorKind, NamespaceIdent, TableCreation, TableIdent};

/// Answers `load_table` with `base`, so a commit carries `main == base` and cannot rebase.
#[derive(Debug)]
struct PinnedBase {
    inner: Arc<dyn Catalog>,
    base: Table,
}

#[async_trait::async_trait]
impl Catalog for PinnedBase {
    async fn load_table(&self, t: &TableIdent) -> iceberg::Result<Table> {
        if t == self.base.identifier() {
            return Ok(self.base.clone());
        }
        self.inner.load_table(t).await
    }
    async fn update_table(&self, commit: iceberg::TableCommit) -> iceberg::Result<Table> {
        self.inner.update_table(commit).await
    }
    async fn list_namespaces(
        &self,
        parent: Option<&NamespaceIdent>,
    ) -> iceberg::Result<Vec<NamespaceIdent>> {
        self.inner.list_namespaces(parent).await
    }
    async fn create_namespace(
        &self,
        n: &NamespaceIdent,
        p: HashMap<String, String>,
    ) -> iceberg::Result<iceberg::Namespace> {
        self.inner.create_namespace(n, p).await
    }
    async fn get_namespace(&self, n: &NamespaceIdent) -> iceberg::Result<iceberg::Namespace> {
        self.inner.get_namespace(n).await
    }
    async fn namespace_exists(&self, n: &NamespaceIdent) -> iceberg::Result<bool> {
        self.inner.namespace_exists(n).await
    }
    async fn update_namespace(
        &self,
        n: &NamespaceIdent,
        p: HashMap<String, String>,
    ) -> iceberg::Result<()> {
        self.inner.update_namespace(n, p).await
    }
    async fn drop_namespace(&self, n: &NamespaceIdent) -> iceberg::Result<()> {
        self.inner.drop_namespace(n).await
    }
    async fn list_tables(&self, n: &NamespaceIdent) -> iceberg::Result<Vec<TableIdent>> {
        self.inner.list_tables(n).await
    }
    async fn create_table(&self, n: &NamespaceIdent, c: TableCreation) -> iceberg::Result<Table> {
        self.inner.create_table(n, c).await
    }
    async fn drop_table(&self, t: &TableIdent) -> iceberg::Result<()> {
        self.inner.drop_table(t).await
    }
    async fn purge_table(&self, t: &TableIdent) -> iceberg::Result<()> {
        self.inner.purge_table(t).await
    }
    async fn table_exists(&self, t: &TableIdent) -> iceberg::Result<bool> {
        self.inner.table_exists(t).await
    }
    async fn rename_table(&self, s: &TableIdent, d: &TableIdent) -> iceberg::Result<()> {
        self.inner.rename_table(s, d).await
    }
    async fn register_table(&self, t: &TableIdent, m: String) -> iceberg::Result<Table> {
        self.inner.register_table(t, m).await
    }
}

fn unique() -> String {
    static N: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let n = N.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let t = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    format!("{}_{t}_{n}", std::process::id())
}

struct TempDir(std::path::PathBuf);

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn tempdir(tag: &str) -> TempDir {
    let d = std::env::temp_dir().join(format!("spurdb-evalcas-{tag}-{}", unique()));
    std::fs::create_dir_all(&d).unwrap();
    TempDir(d)
}

async fn sql_catalog(dir: &std::path::Path) -> Arc<dyn Catalog> {
    let props = HashMap::from([
        (
            "uri".to_string(),
            format!("sqlite://{}/catalog.db?mode=rwc", dir.display()),
        ),
        ("warehouse".to_string(), format!("file://{}", dir.display())),
        (
            iceberg_catalog_sql::SQL_CATALOG_PROP_BIND_STYLE.to_string(),
            "QMark".to_string(),
        ),
    ]);
    Arc::new(
        iceberg_catalog_sql::SqlCatalogBuilder::default()
            .with_storage_factory(Arc::new(iceberg::io::LocalFsStorageFactory))
            .load("evalcas", props)
            .await
            .expect("sql catalog"),
    )
}

async fn rest_catalog(uri: &str) -> Arc<dyn Catalog> {
    Arc::new(
        iceberg_catalog_rest::RestCatalogBuilder::default()
            .with_storage_factory(Arc::new(iceberg::io::LocalFsStorageFactory))
            .load(
                "evalcas",
                HashMap::from([("uri".to_string(), uri.to_string())]),
            )
            .await
            .expect("rest catalog"),
    )
}

async fn table_with_base(catalog: &dyn Catalog) -> Table {
    let table = empty_table(catalog).await;
    append(catalog, &table, "f0").await.expect("base commit")
}

async fn empty_table(catalog: &dyn Catalog) -> Table {
    let ns = NamespaceIdent::new(format!("evalcas_{}", unique()));
    catalog
        .create_namespace(&ns, HashMap::new())
        .await
        .expect("namespace");
    let schema = Schema::builder()
        .with_fields(vec![NestedField::required(
            1,
            "id",
            Type::Primitive(PrimitiveType::String),
        )
        .into()])
        .build()
        .unwrap();
    let creation = TableCreation::builder()
        .name("scores".to_string())
        .schema(schema)
        .properties(HashMap::from([(
            "commit.retry.num-retries".to_string(),
            "0".to_string(),
        )]))
        .build();
    catalog.create_table(&ns, creation).await.expect("table")
}

fn file(table: &Table, name: &str) -> DataFile {
    DataFileBuilder::default()
        .content(DataContentType::Data)
        .file_path(format!(
            "{}/data/{name}.parquet",
            table.metadata().location()
        ))
        .file_format(DataFileFormat::Parquet)
        .partition(Struct::empty())
        .record_count(1)
        .file_size_in_bytes(1)
        .build()
        .unwrap()
}

async fn append(catalog: &dyn Catalog, from: &Table, name: &str) -> iceberg::Result<Table> {
    append_file(catalog, from, file(from, name)).await
}

async fn append_file(catalog: &dyn Catalog, from: &Table, f: DataFile) -> iceberg::Result<Table> {
    let tx = Transaction::new(from);
    tx.fast_append()
        .add_data_files(vec![f])
        .apply(tx)?
        .commit(catalog)
        .await
}

fn pinned(inner: &Arc<dyn Catalog>, base: &Table) -> PinnedBase {
    PinnedBase {
        inner: Arc::clone(inner),
        base: base.clone(),
    }
}

async fn live_files(table: &Table) -> Vec<String> {
    let Some(snap) = table.metadata().current_snapshot() else {
        return vec![];
    };
    let list = table
        .manifest_list_reader(snap)
        .load()
        .await
        .expect("manifest list");
    let mut out = Vec::new();
    for m in list.entries() {
        let manifest = table.manifest_reader().read(m).await.expect("manifest");
        for e in manifest.entries() {
            if e.is_alive() {
                let p = e.data_file().file_path();
                out.push(p.rsplit('/').next().unwrap().to_string());
            }
        }
    }
    out.sort();
    out
}

/// Both edits read `base`; the first lands, so the second's base is stale and must conflict.
async fn stale_edit_conflicts(catalog: Arc<dyn Catalog>, base: Table) {
    append(&pinned(&catalog, &base), &base, "fa")
        .await
        .expect("first edit");
    let err = append(&pinned(&catalog, &base), &base, "fb")
        .await
        .expect_err("an edit from a stale base must conflict, not rebase");
    assert_eq!(err.kind(), ErrorKind::CatalogCommitConflicts, "{err}");
    let now = catalog.load_table(base.identifier()).await.expect("load");
    let head = now.metadata().current_snapshot().unwrap();
    assert_eq!(
        head.parent_snapshot_id(),
        base.metadata().current_snapshot_id()
    );
    let mut want = live_files(&base).await;
    want.push("fa.parquet".to_string());
    assert_eq!(live_files(&now).await, want);
}

/// Under contention at most one edit from `base` lands. Not a pin test: without the pin it
/// still passes, but only because `commit.retry.num-retries=0` stops the loser's rebase retry.
async fn race(catalog: Arc<dyn Catalog>, base: Table) {
    let (a, b) = (pinned(&catalog, &base), pinned(&catalog, &base));
    let (ra, rb) = tokio::join!(append(&a, &base, "fa"), append(&b, &base, "fb"));
    let (won, lost) = match (ra, rb) {
        (Ok(t), Err(e)) => (("fa", t), e),
        (Err(e), Ok(t)) => (("fb", t), e),
        (ra, rb) => panic!(
            "want exactly one commit: a={:?} b={:?}",
            ra.map(|_| ()),
            rb.map(|_| ())
        ),
    };
    assert_eq!(lost.kind(), ErrorKind::CatalogCommitConflicts, "{lost}");

    let now = catalog.load_table(base.identifier()).await.expect("load");
    let head = now.metadata().current_snapshot().unwrap();
    assert_eq!(
        head.parent_snapshot_id(),
        base.metadata().current_snapshot_id()
    );
    assert_eq!(
        live_files(&now).await,
        vec!["f0.parquet".to_string(), format!("{}.parquet", won.0)]
    );
}

/// After a conflict nothing of the loser is committed, and its `DataFile` commits from a fresh base.
async fn loser_retries_from_a_fresh_base(catalog: Arc<dyn Catalog>, base: Table) {
    append(&pinned(&catalog, &base), &base, "fa")
        .await
        .expect("first edit");
    let stale = file(&base, "fb");
    let err = append_file(&pinned(&catalog, &base), &base, stale.clone())
        .await
        .expect_err("stale base must conflict");
    assert_eq!(err.kind(), ErrorKind::CatalogCommitConflicts, "{err}");

    let fresh = catalog.load_table(base.identifier()).await.expect("reload");
    let done = append_file(&pinned(&catalog, &fresh), &fresh, stale)
        .await
        .expect("retry from the fresh base");
    assert_eq!(
        live_files(&done).await,
        vec!["f0.parquet", "fa.parquet", "fb.parquet"]
    );
}

/// Without the pin iceberg-rust rebases: a second edit from the same stale base also lands.
async fn unpinned_both_land(catalog: Arc<dyn Catalog>, base: Table) {
    append(catalog.as_ref(), &base, "fa")
        .await
        .expect("first edit");
    append(catalog.as_ref(), &base, "fb")
        .await
        .expect("rebased onto the first edit");
    let now = catalog.load_table(base.identifier()).await.expect("load");
    assert_eq!(
        live_files(&now).await,
        vec!["f0.parquet", "fa.parquet", "fb.parquet"]
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn sql_concurrent_edits_from_one_base_land_once() {
    for _ in 0..20 {
        let dir = tempdir("sql-race");
        let catalog = sql_catalog(&dir.0).await;
        let base = table_with_base(catalog.as_ref()).await;
        race(catalog, base).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn sql_an_edit_from_a_stale_base_conflicts() {
    let dir = tempdir("sql-stale");
    let catalog = sql_catalog(&dir.0).await;
    let base = table_with_base(catalog.as_ref()).await;
    stale_edit_conflicts(catalog, base).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn sql_an_edit_racing_the_first_commit_conflicts() {
    let dir = tempdir("sql-empty");
    let catalog = sql_catalog(&dir.0).await;
    let base = empty_table(catalog.as_ref()).await;
    stale_edit_conflicts(catalog, base).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn sql_loser_retries_from_a_fresh_base() {
    let dir = tempdir("sql-retry");
    let catalog = sql_catalog(&dir.0).await;
    let base = table_with_base(catalog.as_ref()).await;
    loser_retries_from_a_fresh_base(catalog, base).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn sql_without_the_pin_both_land() {
    let dir = tempdir("sql-unpinned");
    let catalog = sql_catalog(&dir.0).await;
    let base = table_with_base(catalog.as_ref()).await;
    unpinned_both_land(catalog, base).await;
}

fn rest_uri() -> Option<String> {
    std::env::var("SPURDB_TEST_REST_URI").ok()
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs SPURDB_TEST_REST_URI (apache/iceberg-rest-fixture)"]
async fn rest_concurrent_edits_from_one_base_land_once() {
    let uri = rest_uri().expect("SPURDB_TEST_REST_URI");
    for _ in 0..20 {
        let catalog = rest_catalog(&uri).await;
        let base = table_with_base(catalog.as_ref()).await;
        race(catalog, base).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs SPURDB_TEST_REST_URI (apache/iceberg-rest-fixture)"]
async fn rest_an_edit_from_a_stale_base_conflicts() {
    let catalog = rest_catalog(&rest_uri().expect("SPURDB_TEST_REST_URI")).await;
    let base = table_with_base(catalog.as_ref()).await;
    stale_edit_conflicts(catalog, base).await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs SPURDB_TEST_REST_URI (apache/iceberg-rest-fixture)"]
async fn rest_an_edit_racing_the_first_commit_conflicts() {
    let catalog = rest_catalog(&rest_uri().expect("SPURDB_TEST_REST_URI")).await;
    let base = empty_table(catalog.as_ref()).await;
    stale_edit_conflicts(catalog, base).await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs SPURDB_TEST_REST_URI (apache/iceberg-rest-fixture)"]
async fn rest_loser_retries_from_a_fresh_base() {
    let catalog = rest_catalog(&rest_uri().expect("SPURDB_TEST_REST_URI")).await;
    let base = table_with_base(catalog.as_ref()).await;
    loser_retries_from_a_fresh_base(catalog, base).await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs SPURDB_TEST_REST_URI (apache/iceberg-rest-fixture)"]
async fn rest_without_the_pin_both_land() {
    let catalog = rest_catalog(&rest_uri().expect("SPURDB_TEST_REST_URI")).await;
    let base = table_with_base(catalog.as_ref()).await;
    unpinned_both_land(catalog, base).await;
}
