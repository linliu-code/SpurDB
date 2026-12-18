// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

//! `spurdb health`: read-only table health for Iceberg.

mod checks;
mod history;
mod scan;

use iceberg::io::FileIOBuilder;
use iceberg::table::{StaticTable, Table};
use iceberg::TableIdent;

type Result<T> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;

/// A metadata.json path or URL, a local table directory, or `catalog.namespace.table` in a REST catalog.
pub(crate) async fn open(location: &str) -> Result<Table> {
    let path = std::path::Path::new(location);
    if location.contains("://") || path.is_file() {
        return open_metadata(location).await;
    }
    if path.is_dir() {
        return open_metadata(&newest_metadata(path)?.to_string_lossy()).await;
    }
    if location.contains('/') || location.ends_with(".json") {
        return Err(format!("{location}: no such file or directory").into());
    }
    let parts: Vec<&str> = location.split('.').collect();
    if parts.len() < 3 || parts.iter().any(|p| p.is_empty()) {
        return Err(format!(
            "{location}: not a metadata.json path or URL, a table directory, or catalog.namespace.table"
        )
        .into());
    }
    open_rest(parts[0], &parts[1..parts.len() - 1], parts[parts.len() - 1]).await
}

async fn open_metadata(location: &str) -> Result<Table> {
    let url = if location.contains("://") {
        location.to_string()
    } else {
        crate::common::config::file_url(std::path::Path::new(location))?
    };
    let file_io = FileIOBuilder::new(crate::common::catalog::storage_factory(true)).build();
    let ident = TableIdent::from_strs(["health", "table"])?;
    Ok(StaticTable::from_metadata_file(&url, ident, file_io)
        .await?
        .into_table())
}

/// The version in `00012-<uuid>.metadata.json` or `v12.metadata.json`.
fn metadata_version(name: &str) -> Option<u64> {
    let stem = name.strip_suffix(".metadata.json")?;
    let digits = stem.strip_prefix('v').unwrap_or(stem);
    let digits = digits.split('-').next()?;
    digits.parse().ok()
}

/// The highest-versioned metadata file in `dir/metadata`, or in `dir` itself.
fn newest_metadata(dir: &std::path::Path) -> Result<std::path::PathBuf> {
    let metadata_dir = dir.join("metadata");
    let dir = if metadata_dir.is_dir() {
        metadata_dir
    } else {
        dir.to_path_buf()
    };
    let mut best: Option<(u64, std::path::PathBuf)> = None;
    let mut tied = false;
    for entry in std::fs::read_dir(&dir)? {
        let path = entry?.path();
        let Some(version) = path
            .file_name()
            .and_then(|n| n.to_str())
            .and_then(metadata_version)
        else {
            continue;
        };
        match &best {
            Some((v, _)) if *v > version => {}
            Some((v, _)) if *v == version => tied = true,
            _ => {
                best = Some((version, path));
                tied = false;
            }
        }
    }
    match best {
        None => Err(format!("no *.metadata.json in {}", dir.display()).into()),
        Some((v, _)) if tied => Err(format!(
            "{}: more than one metadata file has version {v}; pass the metadata.json path",
            dir.display()
        )
        .into()),
        Some((_, path)) => Ok(path),
    }
}

/// v1 reads REST catalogs only: building the SQL catalog creates tables, and that would write.
async fn open_rest(catalog: &str, namespace: &[&str], name: &str) -> Result<Table> {
    use iceberg::{Catalog, CatalogBuilder};

    let kind = std::env::var("SPURDB_ICEBERG_CATALOG").unwrap_or_default();
    if kind.trim() != "rest" {
        return Err(format!(
            "{catalog}.{}.{name}: catalog tables need SPURDB_ICEBERG_CATALOG=rest and \
             SPURDB_ICEBERG_CATALOG_URI; for other catalogs pass a metadata.json path or table directory",
            namespace.join(".")
        )
        .into());
    }
    let uri = std::env::var("SPURDB_ICEBERG_CATALOG_URI")
        .map_err(|_| "SPURDB_ICEBERG_CATALOG=rest needs SPURDB_ICEBERG_CATALOG_URI")?;
    let props = std::collections::HashMap::from([("uri".to_string(), uri)]);
    let rest = iceberg_catalog_rest::RestCatalogBuilder::default()
        .with_storage_factory(crate::common::catalog::storage_factory(false))
        .load(catalog, props)
        .await?;
    let ident = TableIdent::new(
        iceberg::NamespaceIdent::from_strs(namespace)?,
        name.to_string(),
    );
    Ok(rest.load_table(&ident).await?)
}

pub(crate) async fn run(location: &str, json: bool, trend: bool) -> Result<()> {
    let started_ns = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos());
    let table = open(location).await?;
    let metrics = scan::scan(&table).await?;
    let mut report = serde_json::json!({
        // The table's base location is stable across commits; the metadata file is not.
        "table": table.metadata().location(),
        "metadata": table.metadata_location().unwrap_or(location),
        "snapshot_id": table.metadata().current_snapshot_id(),
        "metrics": metrics,
        "findings": checks::evaluate(&metrics),
    });
    // Read before writing, so the trend compares against an earlier run, not this one.
    if trend {
        let table_id = report["table"].as_str().unwrap_or(location).to_string();
        report["trend"] = history::trend(&table_id, &report["metrics"]).await;
    }
    let history = history::write(&report, started_ns).await;
    report["next_steps"] = serde_json::json!(history.next_steps());
    report["history"] = serde_json::to_value(&history)?;
    if json {
        println!("{}", serde_json::to_string(&report)?);
    } else {
        print!("{}", text(&report));
    }
    Ok(())
}

fn text(report: &serde_json::Value) -> String {
    use std::fmt::Write;
    let mut out = String::new();
    let _ = writeln!(out, "table: {}", report["table"].as_str().unwrap_or(""));
    let _ = writeln!(out, "snapshot: {}", report["snapshot_id"]);
    for (name, value) in report["metrics"].as_object().into_iter().flatten() {
        let _ = writeln!(out, "  {name}: {value}");
    }
    let findings = report["findings"].as_array().cloned().unwrap_or_default();
    if findings.is_empty() {
        let _ = writeln!(out, "no findings");
    }
    for f in &findings {
        let _ = writeln!(
            out,
            "[{}] {}: {}\n    recommendation: {}",
            f["severity"].as_str().unwrap_or(""),
            f["check"].as_str().unwrap_or(""),
            f["evidence"].as_str().unwrap_or(""),
            f["recommendation"].as_str().unwrap_or("")
        );
    }
    let trend = &report["trend"];
    if let Some(changes) = trend["metrics"].as_object() {
        let _ = writeln!(
            out,
            "trend since {}:",
            trend["since"].as_str().unwrap_or("?")
        );
        for (name, c) in changes {
            let change = c["change"]
                .as_i64()
                .map_or("n/a".to_string(), |d| format!("{d:+}"));
            let _ = writeln!(out, "  {name}: {} -> {} ({change})", c["from"], c["to"]);
        }
    } else if let Some(note) = trend["note"].as_str().or(trend["error"].as_str()) {
        let _ = writeln!(out, "trend: {note}");
    }
    let _ = writeln!(
        out,
        "history: {}",
        report["history"]["detail"].as_str().unwrap_or("")
    );
    for line in report["next_steps"].as_array().into_iter().flatten() {
        let _ = writeln!(out, "{}", line.as_str().unwrap_or(""));
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn metadata_version_reads_both_naming_schemes() {
        assert_eq!(metadata_version("00012-1a2b.metadata.json"), Some(12));
        assert_eq!(metadata_version("v7.metadata.json"), Some(7));
        assert_eq!(metadata_version("snap-1-0-1a2b.avro"), None);
        assert_eq!(metadata_version("version-hint.text"), None);
    }

    #[test]
    fn newest_metadata_picks_the_highest_version_and_refuses_a_tie() {
        let dir = std::env::temp_dir().join(format!("spurdb-health-newest-{}", std::process::id()));
        let metadata = dir.join("metadata");
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&metadata).unwrap();
        for name in [
            "00002-b.metadata.json",
            "00010-c.metadata.json",
            "00009-a.metadata.json",
        ] {
            std::fs::write(metadata.join(name), "{}").unwrap();
        }
        assert_eq!(
            newest_metadata(&dir).unwrap(),
            metadata.join("00010-c.metadata.json")
        );
        std::fs::write(metadata.join("00010-d.metadata.json"), "{}").unwrap();
        assert!(newest_metadata(&dir).is_err());
        let _ = std::fs::remove_dir_all(&dir);
    }
}
