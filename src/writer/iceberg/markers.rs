// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

//! Marker files: ack when the data file is durable, commit in the background
//! Workers claim and write the marker before the data file; both must finish before ack.
//! Delete markers only after confirmed publication.
//! Across replicas the min age and the catalog CAS prevent double commits.

use std::sync::Arc;

use iceberg::io::FileIO;
use iceberg::spec::{DataFile, FormatVersion, StructType, TableMetadata};
use iceberg::transaction::ApplyTransactionAction;

use crate::writer::sink::SinkError;

/// Relative to the table location; `.spurdb/` holds SpurDB's own files. A leftover entry means a crash.
const MARKER_DIR: &str = ".spurdb/markers";

/// Leads a body carrying the avro `DataFile`; any other body is a bare path.
const MAGIC: &[u8; 4] = b"SPM1";

/// Names the data file it stands for, with its manifest-encoded `DataFile`.
pub struct Marker {
    pub path: String,
    pub data_file_path: String,
    /// From the listing; `None` when written in this process.
    pub modified_ms: Option<i64>,
    encoded: Option<bytes::Bytes>,
}

/// The avro schema embeds the partition type, so an empty one cannot carry the day.
fn partition_type(meta: &TableMetadata) -> Result<StructType, SinkError> {
    meta.default_partition_spec()
        .partition_type(meta.current_schema())
        .map_err(|e| SinkError::Storage(format!("marker partition type: {e}")))
}

fn encode(df: &DataFile, partition_type: &StructType) -> Result<Vec<u8>, SinkError> {
    let mut body = MAGIC.to_vec();
    iceberg::spec::write_data_files_to_avro(
        &mut body,
        [df.clone()],
        partition_type,
        FormatVersion::V2,
    )
    .map_err(|e| SinkError::Storage(format!("encode marker for {}: {e}", df.file_path())))?;
    Ok(body)
}

fn decode(avro: &[u8], meta: &TableMetadata) -> Result<DataFile, String> {
    let ptype = partition_type(meta).map_err(|e| e.to_string())?;
    decode_as(
        avro,
        meta.current_schema(),
        meta.default_partition_spec_id(),
        &ptype,
    )
}

fn decode_as(
    avro: &[u8],
    schema: &iceberg::spec::Schema,
    spec_id: i32,
    partition_type: &StructType,
) -> Result<DataFile, String> {
    let mut r = avro;
    let mut v = iceberg::spec::read_data_files_from_avro(
        &mut r,
        schema,
        spec_id,
        partition_type,
        FormatVersion::V2,
    )
    .map_err(|e| e.to_string())?;
    match v.len() {
        1 => Ok(v.remove(0)),
        n => Err(format!("{n} data files, expected 1")),
    }
}

pub(crate) fn prepare_marker(
    meta: &TableMetadata,
    file: &DataFile,
) -> Result<(Marker, Vec<u8>), SinkError> {
    let body = encode(file, &partition_type(meta)?)?;
    let marker = Marker {
        path: marker_path(meta.location(), file.file_path()),
        data_file_path: file.file_path().to_string(),
        modified_ms: None,
        encoded: Some(bytes::Bytes::copy_from_slice(&body[MAGIC.len()..])),
    };
    Ok((marker, body))
}

/// After the files and before the ack. Failure fails the flush.
#[cfg(any(test, feature = "test-util"))]
pub async fn write_markers(
    file_io: &FileIO,
    meta: &TableMetadata,
    files: &[DataFile],
) -> Result<Vec<Marker>, SinkError> {
    let partition_type = partition_type(meta)?;
    let mut out = Vec::with_capacity(files.len());
    for df in files {
        let body = bytes::Bytes::from(encode(df, &partition_type)?);
        let path = marker_path(meta.location(), df.file_path());
        write_marker_body(file_io, &path, body.clone()).await?;
        out.push(Marker {
            path,
            data_file_path: df.file_path().to_string(),
            modified_ms: None,
            encoded: Some(body.slice(MAGIC.len()..)),
        });
    }
    Ok(out)
}

#[cfg(any(test, feature = "test-util"))]
pub async fn write_path_only_marker(
    file_io: &FileIO,
    table_location: &str,
    data_file_path: &str,
) -> Result<(), SinkError> {
    let path = marker_path(table_location, data_file_path);
    write_marker_body(file_io, &path, data_file_path.to_string().into()).await
}

fn marker_path(table_location: &str, data_file_path: &str) -> String {
    format!(
        "{}/{}/{}",
        table_location.trim_end_matches('/'),
        MARKER_DIR,
        marker_name(table_location, data_file_path)
    )
}

#[cfg(any(test, feature = "test-util"))]
async fn write_marker_body(
    file_io: &FileIO,
    path: &str,
    body: bytes::Bytes,
) -> Result<(), SinkError> {
    file_io
        .new_output(path)
        .map_err(|e| SinkError::Storage(format!("marker output {path}: {e}")))?
        .write(body)
        .await
        .map_err(|e| SinkError::Storage(format!("write marker {path}: {e}")))?;
    Ok(())
}

/// Named by the path under `data/`: a name holding the whole path passes the 255-byte filesystem limit.
fn marker_name(table_location: &str, data_file_path: &str) -> String {
    let data_dir = format!("{}/data/", table_location.trim_end_matches('/'));
    let file = data_file_path
        .strip_prefix(&data_dir)
        .unwrap_or(data_file_path);
    format!("{}.marker", file.replace(['/', ':'], "_"))
}

/// Call after the commit. Best effort: a leftover marker costs a duplicate attempt.
pub async fn delete_markers(file_io: &FileIO, markers: &[Marker]) {
    for m in markers {
        if let Err(e) = file_io.delete(&m.path).await {
            tracing::warn!(marker = %m.path, error = %e,
                "marker delete failed; it will be re-listed and its file re-committed");
        }
    }
}

static OWNED: std::sync::LazyLock<std::sync::Mutex<std::collections::HashSet<String>>> =
    std::sync::LazyLock::new(Default::default);

fn owned() -> std::sync::MutexGuard<'static, std::collections::HashSet<String>> {
    OWNED
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// Released on drop unless [`Claim::hand_off`] moved the files to the commit tier.
pub struct Claim(Vec<String>);

impl Claim {
    pub fn new(paths: Vec<String>) -> Self {
        owned().extend(paths.iter().cloned());
        Self(paths)
    }

    pub fn hand_off(mut self) {
        self.0.clear();
    }
}

impl Drop for Claim {
    fn drop(&mut self) {
        release(&self.0);
    }
}

#[cfg(any(test, feature = "test-util"))]
pub fn is_claimed(data_file_path: &str) -> bool {
    live_owned(data_file_path)
}

pub fn claimed_count() -> usize {
    owned().len()
}

pub fn release<S: AsRef<str>>(paths: impl IntoIterator<Item = S>) {
    let mut o = owned();
    for p in paths {
        o.remove(p.as_ref());
    }
}

fn live_owned(data_file_path: &str) -> bool {
    owned().contains(data_file_path)
}

/// A missing data file is a writer that died between the two writes; never commit it.
#[cfg(any(test, feature = "test-util"))]
pub async fn scan(
    file_io: &FileIO,
    table_location: &str,
) -> Result<Vec<(Marker, bool)>, SinkError> {
    MarkerStore::new(file_io.clone(), table_location)
        .scan()
        .await
}

async fn probe(
    file_io: &FileIO,
    listed: Vec<crate::writer::iceberg::fs::Listed>,
) -> (Vec<(Marker, bool)>, usize) {
    use futures::StreamExt;

    const PROBES: usize = 32;
    let probed: Vec<_> = futures::stream::iter(listed)
        .map(|l| async move {
            let path = l.url;
            let Some(mut m) = read_marker(file_io, path.clone()).await else {
                if let Ok(false) = file_io.exists(&path).await {
                    return Ok(None);
                }
                tracing::warn!(marker = %path, "unreadable marker; left in place for a later pass");
                return Err(());
            };
            m.modified_ms = l.last_modified_ms;
            let exists = file_io.exists(&m.data_file_path).await.unwrap_or(false);
            Ok(Some((m, exists)))
        })
        .buffer_unordered(PROBES)
        .collect()
        .await;
    let unreadable = probed.iter().filter(|r| r.is_err()).count();
    (probed.into_iter().flatten().flatten().collect(), unreadable)
}

async fn read_marker(file_io: &FileIO, path: String) -> Option<Marker> {
    let bs = file_io.new_input(&path).ok()?.read().await.ok()?;
    if let Some(avro) = bs.strip_prefix(MAGIC.as_slice()) {
        // Empty schema and partition type: a scan needs only the path.
        let schema = iceberg::spec::Schema::builder().build().ok()?;
        let df = decode_as(avro, &schema, 0, &StructType::new(vec![])).ok()?;
        return Some(Marker {
            path,
            data_file_path: df.file_path().to_string(),
            modified_ms: None,
            encoded: Some(bs.slice(MAGIC.len()..)),
        });
    }
    let s = String::from_utf8(bs.to_vec()).ok()?;
    let s = s.trim();
    (!s.is_empty()).then(|| Marker {
        path,
        data_file_path: s.to_string(),
        modified_ms: None,
        encoded: None,
    })
}

pub fn paths_of(files: &[DataFile]) -> Vec<String> {
    files.iter().map(|f| f.file_path().to_string()).collect()
}

#[derive(Clone)]
pub struct MarkerStore {
    pub file_io: FileIO,
    pub table_location: Arc<String>,
    lister: Arc<std::sync::OnceLock<crate::writer::iceberg::fs::Lister>>,
}

impl MarkerStore {
    pub fn new(file_io: FileIO, table_location: impl Into<String>) -> Self {
        Self {
            file_io,
            table_location: Arc::new(table_location.into()),
            lister: Default::default(),
        }
    }

    pub(crate) fn dir(&self) -> String {
        format!(
            "{}/{}/",
            self.table_location.trim_end_matches('/'),
            MARKER_DIR
        )
    }

    /// Any listing error is returned, never read as "no markers".
    #[cfg(any(test, feature = "test-util"))]
    pub async fn scan(&self) -> Result<Vec<(Marker, bool)>, SinkError> {
        Ok(self.scan_counted().await?.0)
    }

    pub(crate) async fn scan_counted(&self) -> Result<(Vec<(Marker, bool)>, usize), SinkError> {
        let dir = self.dir();
        // Vended or static credentials can change per load: never cached.
        let opts = crate::writer::iceberg::fs::store_options(self.file_io.config().props());
        let fresh;
        let lister = if !opts.is_empty() {
            fresh = crate::writer::iceberg::fs::Lister::with_options(&dir, opts)?;
            &fresh
        } else if let Some(l) = self.lister.get() {
            l
        } else {
            let l = crate::writer::iceberg::fs::Lister::for_url(&dir)?;
            self.lister.get_or_init(|| l)
        };
        let listed = lister
            .list_under(&dir)
            .await
            .map_err(|e| SinkError::Storage(format!("list markers: {e}")))?;
        Ok(probe(&self.file_io, listed).await)
    }
}

async fn data_file_of(
    file_io: &FileIO,
    metadata: &TableMetadata,
    m: &Marker,
) -> Result<DataFile, SinkError> {
    if let Some(avro) = &m.encoded {
        return decode(avro, metadata)
            .map_err(|e| SinkError::Storage(format!("decode marker {}: {e}", m.path)));
    }
    data_file_from_footer(file_io, metadata, &m.data_file_path).await
}

type Counts = std::collections::HashMap<i32, u64>;

/// A null count is omitted unless every row group has one: an undercount can prune `IS NULL`.
fn footer_counts(pm: &parquet::file::metadata::ParquetMetaData) -> (Counts, Counts, Counts) {
    let (mut sizes, mut values, mut nulls) = (Counts::new(), Counts::new(), Counts::new());
    let mut unknown = std::collections::HashSet::new();
    for rg in pm.row_groups() {
        for cc in rg.columns() {
            let info = cc.column_descr().self_type().get_basic_info();
            if !info.has_id() {
                continue;
            }
            let id = info.id();
            *sizes.entry(id).or_insert(0) += cc.compressed_size() as u64;
            *values.entry(id).or_insert(0) += cc.num_values() as u64;
            match cc.statistics().and_then(|s| s.null_count_opt()) {
                Some(n) => *nulls.entry(id).or_insert(0) += n,
                None => {
                    unknown.insert(id);
                }
            }
        }
    }
    nulls.retain(|id, _| !unknown.contains(id));
    (sizes, values, nulls)
}

/// A file spanning two days is an error, never a guess.
fn footer_day(
    pm: &parquet::file::metadata::ParquetMetaData,
    metadata: &TableMetadata,
) -> Result<iceberg::spec::Struct, String> {
    use parquet::file::statistics::Statistics;
    let id = metadata
        .current_schema()
        .field_by_name("start_time")
        .ok_or("schema has no start_time")?
        .id;
    let mut range: Option<(i64, i64)> = None;
    for rg in pm.row_groups() {
        let cc = rg
            .columns()
            .iter()
            .find(|c| {
                let i = c.column_descr().self_type().get_basic_info();
                i.has_id() && i.id() == id
            })
            .ok_or("no start_time column")?;
        let Some(Statistics::Int64(s)) = cc.statistics() else {
            return Err("no start_time statistics".into());
        };
        let (Some(&lo), Some(&hi)) = (s.min_opt(), s.max_opt()) else {
            return Err("no start_time min/max".into());
        };
        range = Some(range.map_or((lo, hi), |(a, b)| (a.min(lo), b.max(hi))));
    }
    let (lo, hi) = range.ok_or("no row groups")?;
    let (d_lo, d_hi) = (
        crate::writer::partition::day_of(lo),
        crate::writer::partition::day_of(hi),
    );
    if d_lo != d_hi {
        return Err(format!("spans more than one day ({d_lo}..{d_hi})"));
    }
    Ok(crate::writer::iceberg::table::day_partition(d_lo))
}

/// No column bounds: a wrong one could prune the file.
pub async fn data_file_from_footer(
    file_io: &FileIO,
    metadata: &TableMetadata,
    path: &str,
) -> Result<DataFile, SinkError> {
    use parquet::arrow::async_reader::AsyncFileReader;

    let err = |e: &dyn std::fmt::Display| SinkError::Storage(format!("footer of {path}: {e}"));
    let input = file_io.new_input(path).map_err(|e| err(&e))?;
    let size = input.metadata().await.map_err(|e| err(&e))?.size;
    let mut reader = iceberg::arrow::ArrowFileReader::new(
        iceberg::io::FileMetadata { size },
        input.reader().await.map_err(|e| err(&e))?,
    );
    let pm = reader.get_metadata(None).await.map_err(|e| err(&e))?;

    let (sizes, values, nulls) = footer_counts(&pm);
    let partition = footer_day(&pm, metadata).map_err(|e| err(&e))?;
    iceberg::spec::DataFileBuilder::default()
        .content(iceberg::spec::DataContentType::Data)
        .file_path(path.to_string())
        .file_format(iceberg::spec::DataFileFormat::Parquet)
        .partition(partition)
        .partition_spec_id(metadata.default_partition_spec_id())
        .record_count(pm.file_metadata().num_rows() as u64)
        .file_size_in_bytes(size)
        .column_sizes(sizes)
        .value_counts(values)
        .null_value_counts(nulls)
        .split_offsets(Some(
            pm.row_groups()
                .iter()
                .filter_map(|g| g.file_offset())
                .collect(),
        ))
        .build()
        .map_err(|e| err(&e))
}

/// Returns (adopted, skipped). Skipped markers stay: a HEAD can miss a file that exists.
/// Markers younger than `min_age` are neither: a live writer may still commit them.
pub async fn recover_once(
    catalog: &dyn iceberg::Catalog,
    ident: &iceberg::TableIdent,
    min_age: std::time::Duration,
) -> Result<(usize, usize), SinkError> {
    recover_with(catalog, ident, &mut None, min_age).await
}

/// No timestamp counts as old: never adopting would strand acked spans.
fn old_enough(m: &Marker, now_ms: i64, min_age: std::time::Duration) -> bool {
    let min = i64::try_from(min_age.as_millis()).unwrap_or(i64::MAX);
    m.modified_ms
        .is_none_or(|t| now_ms.saturating_sub(t) >= min)
}

fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as i64)
}

async fn recover_with(
    catalog: &dyn iceberg::Catalog,
    ident: &iceberg::TableIdent,
    cache: &mut Option<MarkerStore>,
    min_age: std::time::Duration,
) -> Result<(usize, usize), SinkError> {
    let started = std::time::Instant::now();
    tracing::info!(%ident, "marker recovery pass starting");
    let table = catalog
        .load_table(ident)
        .await
        .map_err(|e| SinkError::Storage(format!("recover: load {ident:?}: {e}")))?;
    // On another layout, stamping `day(start_time)` would be a wrong commit.
    crate::writer::iceberg::table::check_table_version(&table)?;
    let file_io = table.file_io().clone();
    let location = table.metadata().location().to_string();
    let store = match cache.take() {
        Some(s) if *s.table_location == location => MarkerStore {
            file_io: file_io.clone(),
            ..s
        },
        _ => MarkerStore::new(file_io.clone(), location),
    };
    *cache = Some(store.clone());
    let (found, unreadable) = store.scan_counted().await?;
    tracing::info!(
        %ident,
        markers = found.len(),
        scan_ms = started.elapsed().as_millis(),
        "marker recovery scanned"
    );
    let now = now_ms();
    let (found, young): (Vec<_>, Vec<_>) = found
        .into_iter()
        .partition(|(m, _)| old_enough(m, now, min_age));
    if !young.is_empty() {
        tracing::info!(
            %ident,
            count = young.len(),
            min_age_ms = min_age.as_millis(),
            "markers younger than the minimum age; left for a later pass"
        );
    }
    if found.is_empty() {
        return Ok((0, unreadable));
    }

    let (landed, missing): (Vec<_>, Vec<_>) = found.into_iter().partition(|(_, ok)| *ok);
    let skipped = missing.len() + unreadable;
    for (m, _) in &missing {
        tracing::warn!(marker = %m.path, file = %m.data_file_path,
            "marker with no data file; left in place for a later pass");
    }
    if landed.is_empty() {
        return Ok((0, skipped));
    }

    // Claim check before the catalog read, or a file landed during the scan is re-appended.
    let (live, landed): (Vec<_>, Vec<_>) = landed
        .into_iter()
        .partition(|(m, _)| live_owned(&m.data_file_path));
    if !live.is_empty() {
        tracing::debug!(
            count = live.len(),
            "markers the live commit tier still owns; left to it"
        );
    }
    if landed.is_empty() {
        return Ok((0, skipped));
    }
    let table = catalog
        .load_table(ident)
        .await
        .map_err(|e| SinkError::Storage(format!("recover: reload {ident:?}: {e}")))?;

    // `fast_append` rejects a batch containing any already-committed file.
    let already = crate::writer::iceberg::metadata::committed_paths(&table).await?;
    let (stale, to_adopt): (Vec<_>, Vec<_>) = landed
        .into_iter()
        .partition(|(m, _)| already.contains(&m.data_file_path));
    if !stale.is_empty() {
        tracing::info!(
            count = stale.len(),
            "markers whose files are already committed; deleting without re-appending"
        );
        let ms: Vec<Marker> = stale.into_iter().map(|(m, _)| m).collect();
        delete_markers(&file_io, &ms).await;
    }
    if to_adopt.is_empty() {
        return Ok((0, skipped));
    }

    let mut skipped = skipped;
    let mut data_files = Vec::with_capacity(to_adopt.len());
    let mut adopting = Vec::with_capacity(to_adopt.len());
    for (m, _) in to_adopt {
        match data_file_of(&file_io, table.metadata(), &m).await {
            Ok(df) => {
                data_files.push(df);
                adopting.push(m);
            }
            Err(e) => {
                skipped += 1;
                tracing::warn!(marker = %m.path, error = %e, "marker not adoptable; left in place");
            }
        }
    }
    if data_files.is_empty() {
        return Ok((0, skipped));
    }

    let adopted = data_files.len();
    let tx = iceberg::transaction::Transaction::new(&table);
    let action = tx.fast_append().add_data_files(data_files);
    let committed = action
        .apply(tx)
        .map_err(|e| SinkError::Flush(format!("recover: stage fast_append: {e}")))?
        .commit(catalog)
        .await
        .map_err(|e| SinkError::Flush(format!("recover: commit: {e}")))?;
    crate::writer::iceberg::metadata::delete_dropped_metadata(&table, &committed).await;

    // After the commit, never before.
    delete_markers(&file_io, &adopting).await;

    tracing::info!(
        %ident, adopted, skipped,
        total_ms = started.elapsed().as_millis(),
        "adopted data files a crashed writer left"
    );
    Ok((adopted, skipped))
}

/// Logs and continues on failure: the files are durable and the loop retries.
pub async fn startup_pass(
    catalog: &dyn iceberg::Catalog,
    ident: &iceberg::TableIdent,
    min_age: std::time::Duration,
    budget: std::time::Duration,
) -> Option<(usize, usize)> {
    match tokio::time::timeout(budget, recover_once(catalog, ident, min_age)).await {
        Ok(Ok((adopted, skipped))) => {
            tracing::info!(%ident, adopted, skipped, "startup marker recovery done");
            Some((adopted, skipped))
        }
        Ok(Err(e)) => {
            crate::common::telemetry::record_maintenance_failure("marker_recover");
            tracing::error!(%ident, error = %e,
                "STARTUP MARKER RECOVERY FAILED; starting anyway, the periodic pass retries");
            None
        }
        Err(_) => {
            crate::common::telemetry::record_maintenance_failure("marker_recover");
            tracing::error!(%ident, budget_ms = budget.as_millis(),
                "STARTUP MARKER RECOVERY TIMED OUT; starting anyway, the periodic pass retries");
            None
        }
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn markers_live_under_the_tables_spurdb_directory() {
        let path = super::marker_path("s3://b/t/", "s3://b/t/data/x.parquet");
        assert!(path.starts_with("s3://b/t/.spurdb/markers/"), "{path}");
        assert!(path.ends_with(".marker"), "{path}");
    }

    use super::*;

    #[test]
    fn a_claim_releases_on_drop_unless_handed_off() {
        let dropped = "s3://b/t/data/claim-dropped.parquet".to_string();
        let handed = "s3://b/t/data/claim-handed.parquet".to_string();
        {
            let _c = Claim::new(vec![dropped.clone()]);
            assert!(live_owned(&dropped));
        }
        assert!(!live_owned(&dropped), "dropped claim must release");
        Claim::new(vec![handed.clone()]).hand_off();
        assert!(live_owned(&handed), "handed-off claim stays with the tier");
        release([&handed]);
    }

    #[test]
    fn only_markers_past_the_minimum_age_are_old_enough() {
        let at = |t| Marker {
            path: "m".into(),
            data_file_path: "f".into(),
            modified_ms: t,
            encoded: None,
        };
        let min = std::time::Duration::from_secs(60);
        let now = 1_000_000_000;
        assert!(!old_enough(&at(Some(now - 59_999)), now, min));
        assert!(old_enough(&at(Some(now - 60_000)), now, min));
        assert!(!old_enough(&at(Some(now + 5_000)), now, min), "clock skew");
        assert!(old_enough(&at(None), now, min));
        assert!(old_enough(&at(Some(now)), now, std::time::Duration::ZERO));
    }

    #[test]
    fn marker_names_are_flat_and_distinct() {
        let a = marker_name("s3://b/tbl", "s3://b/tbl/data/00000-1-abc.parquet");
        let b = marker_name("s3://b/tbl", "s3://b/tbl/data/00001-1-abc.parquet");
        assert!(!a.contains('/'), "marker name must not nest: {a}");
        assert!(!a.contains(':'), "marker name must not carry a scheme: {a}");
        assert_ne!(a, b, "two data files must not share a marker");
        assert!(a.ends_with(".marker"));
    }

    #[test]
    fn marker_names_do_not_grow_with_the_table_location() {
        let table = format!("file:///{}tbl", "nested/".repeat(60));
        let name = marker_name(&table, &format!("{table}/data/day=1/traces-0.parquet"));
        assert_eq!(name, "day=1_traces-0.parquet.marker");
        let slash = marker_name(
            &format!("{table}/"),
            &format!("{table}/data/day=1/traces-0.parquet"),
        );
        assert_eq!(name, slash, "a trailing slash on the location");
    }

    #[test]
    fn one_file_name_in_two_partitions_gets_two_markers() {
        let a = marker_name("s3://b/tbl", "s3://b/tbl/data/day=1/traces-0.parquet");
        let b = marker_name("s3://b/tbl", "s3://b/tbl/data/day=2/traces-0.parquet");
        assert_ne!(a, b);
    }

    #[test]
    fn a_null_count_missing_from_any_row_group_is_omitted() {
        use parquet::basic::{Repetition, Type as Phys};
        use parquet::file::metadata::{
            ColumnChunkMetaData, FileMetaData, ParquetMetaData, RowGroupMetaData,
        };
        use parquet::file::statistics::Statistics;
        use parquet::schema::types::{SchemaDescriptor, Type};
        let col = |name: &str, id| {
            Arc::new(
                Type::primitive_type_builder(name, Phys::INT32)
                    .with_repetition(Repetition::OPTIONAL)
                    .with_id(Some(id))
                    .build()
                    .unwrap(),
            )
        };
        let schema = Type::group_type_builder("schema")
            .with_fields(vec![col("a", 1), col("b", 2)])
            .build()
            .unwrap();
        let descr = Arc::new(SchemaDescriptor::new(Arc::new(schema)));
        let stats = |n| Some(Statistics::int32(Some(0), Some(9), None, n, false));
        let rg = |a, b| {
            let cc = |i, s: Option<Statistics>| {
                let mut c = ColumnChunkMetaData::builder(descr.column(i))
                    .set_num_values(10)
                    .set_total_compressed_size(100);
                if let Some(s) = s {
                    c = c.set_statistics(s);
                }
                c.build().unwrap()
            };
            RowGroupMetaData::builder(Arc::clone(&descr))
                .set_num_rows(10)
                .set_column_metadata(vec![cc(0, a), cc(1, b)])
                .build()
                .unwrap()
        };
        let pm = ParquetMetaData::new(
            FileMetaData::new(2, 20, None, None, Arc::clone(&descr), None),
            vec![rg(stats(Some(1)), stats(Some(3))), rg(stats(Some(2)), None)],
        );
        let (sizes, values, nulls) = footer_counts(&pm);
        assert_eq!(sizes, [(1, 200), (2, 200)].into());
        assert_eq!(values, [(1, 20), (2, 20)].into());
        assert_eq!(
            nulls,
            [(1, 3)].into(),
            "b's count is unknown in one row group"
        );
    }

    #[test]
    fn a_marker_body_round_trips_its_data_file() {
        use iceberg::spec::{
            Datum, Literal, NestedField, PrimitiveType, Schema, Struct, Transform, Type,
        };
        let schema = Schema::builder()
            .with_fields(vec![
                NestedField::optional(1, "a", Type::Primitive(PrimitiveType::Long)).into(),
                NestedField::optional(2, "b", Type::Primitive(PrimitiveType::String)).into(),
                NestedField::required(3, "t", Type::Primitive(PrimitiveType::Timestamp)).into(),
            ])
            .build()
            .unwrap();
        let ptype = iceberg::spec::PartitionSpec::builder(schema.clone())
            .add_partition_field("t", "t_day", Transform::Day)
            .unwrap()
            .build()
            .unwrap()
            .partition_type(&schema)
            .unwrap();
        let df = iceberg::spec::DataFileBuilder::default()
            .content(iceberg::spec::DataContentType::Data)
            .file_path("s3://b/t/data/x.parquet".into())
            .file_format(iceberg::spec::DataFileFormat::Parquet)
            .partition(Struct::from_iter([Some(Literal::date(20495))]))
            .partition_spec_id(1)
            .record_count(7)
            .file_size_in_bytes(1234)
            .column_sizes([(1, 10), (2, 20)].into())
            .value_counts([(1, 7), (2, 7)].into())
            .null_value_counts([(1, 0), (2, 3)].into())
            .lower_bounds([(1, Datum::long(-5)), (2, Datum::string("aa"))].into())
            .upper_bounds([(1, Datum::long(9)), (2, Datum::string("zz"))].into())
            .split_offsets(Some(vec![4]))
            .build()
            .unwrap();
        let body = encode(&df, &ptype).unwrap();
        assert!(body.starts_with(MAGIC));
        let avro = &body[MAGIC.len()..];
        assert_eq!(decode_as(avro, &schema, 1, &ptype), Ok(df));
        let bare = Schema::builder().build().unwrap();
        let path = decode_as(avro, &bare, 0, &StructType::new(vec![])).unwrap();
        assert_eq!(path.file_path(), "s3://b/t/data/x.parquet");
    }
}
