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
    let m = &report["metrics"];
    let n = |k: &str| m[k].as_u64().unwrap_or(0);
    let table = report["table"].as_str().unwrap_or("");
    let name = table
        .trim_end_matches('/')
        .rsplit('/')
        .next()
        .unwrap_or(table);
    let findings = report["findings"].as_array().cloned().unwrap_or_default();
    let mut out = String::new();
    if findings.is_empty() {
        let _ = writeln!(out, "{name}: healthy, no findings");
    } else {
        let checks: Vec<_> = findings
            .iter()
            .filter_map(|f| f["check"].as_str())
            .collect();
        let s = if findings.len() == 1 { "" } else { "s" };
        let _ = writeln!(
            out,
            "{name}: {} finding{s} ({})",
            findings.len(),
            checks.join(", ")
        );
    }
    for f in &findings {
        let _ = writeln!(
            out,
            "\n{} {}\n  {}\n  fix: {}",
            f["severity"].as_str().unwrap_or(""),
            f["check"].as_str().unwrap_or(""),
            f["evidence"].as_str().unwrap_or(""),
            f["recommendation"].as_str().unwrap_or("")
        );
    }
    let _ = writeln!(
        out,
        "\nfiles      {} data files, {} records, {}; median file {}, largest {}",
        count(n("data_files")),
        count(n("records")),
        bytes(n("total_bytes")),
        bytes(n("median_file_bytes")),
        bytes(n("max_file_bytes"))
    );
    let _ = writeln!(
        out,
        "snapshots  {}, oldest {}; {} manifests, average {}",
        count(n("snapshots")),
        age(n("oldest_snapshot_age_secs")),
        count(n("manifests")),
        bytes(n("avg_manifest_bytes"))
    );
    let _ = writeln!(
        out,
        "layout     {} partitions, largest {}, median {}; {} delete files",
        count(n("partitions")),
        bytes(n("max_partition_bytes")),
        bytes(n("median_partition_bytes")),
        count(n("delete_files"))
    );
    let trend = &report["trend"];
    if let Some(changes) = trend["metrics"].as_object() {
        let since = trend["since"].as_str().unwrap_or("?");
        let moved: Vec<_> = changes
            .iter()
            .filter(|(_, c)| c["change"].as_i64() != Some(0))
            .collect();
        if moved.is_empty() {
            let _ = writeln!(out, "\ntrend since {since}: no change");
        } else {
            let _ = writeln!(out, "\ntrend since {since}:");
        }
        for (name, c) in moved {
            let (from, to) = (c["from"].as_u64(), c["to"].as_u64());
            let change = c["change"].as_i64().map_or("n/a".to_string(), |d| {
                let sign = if d < 0 { "-" } else { "+" };
                format!("{sign}{}", metric(name, d.unsigned_abs()))
            });
            let show = |v: Option<u64>| v.map_or("n/a".to_string(), |v| metric(name, v));
            let _ = writeln!(out, "  {name}: {} -> {} ({change})", show(from), show(to));
        }
    } else if let Some(note) = trend["note"].as_str().or(trend["error"].as_str()) {
        let _ = writeln!(out, "\ntrend: {note}");
    }
    let _ = writeln!(out, "\ntable      {table}");
    let _ = writeln!(out, "snapshot   {}", report["snapshot_id"]);
    let _ = writeln!(
        out,
        "history    {}",
        report["history"]["detail"].as_str().unwrap_or("")
    );
    for line in report["next_steps"].as_array().into_iter().flatten() {
        let _ = writeln!(out, "{}", line.as_str().unwrap_or(""));
    }
    out
}

fn metric(name: &str, v: u64) -> String {
    if name.ends_with("_bytes") {
        bytes(v)
    } else if name.ends_with("_secs") {
        age(v)
    } else {
        count(v)
    }
}

fn count(n: u64) -> String {
    let digits = n.to_string();
    let mut out = String::new();
    for (i, c) in digits.chars().enumerate() {
        if i > 0 && (digits.len() - i).is_multiple_of(3) {
            out.push(',');
        }
        out.push(c);
    }
    out
}

fn bytes(n: u64) -> String {
    const UNITS: [&str; 4] = ["KB", "MB", "GB", "TB"];
    if n < 1024 {
        return format!("{n} B");
    }
    let mut v = n as f64 / 1024.0;
    let mut unit = 0;
    while v >= 1024.0 && unit < UNITS.len() - 1 {
        v /= 1024.0;
        unit += 1;
    }
    format!("{v:.1} {}", UNITS[unit])
}

fn age(secs: u64) -> String {
    let (n, unit) = match secs {
        s if s >= 86_400 => (s / 86_400, "day"),
        s if s >= 3_600 => (s / 3_600, "hour"),
        s => (s / 60, "minute"),
    };
    format!("{n} {unit}{}", if n == 1 { "" } else { "s" })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn report(findings: serde_json::Value) -> serde_json::Value {
        serde_json::json!({
            "table": "file:///wh/db/events",
            "snapshot_id": 7,
            "metrics": {"data_files": 14050, "records": 17357, "total_bytes": 296710371,
                "median_file_bytes": 20439, "max_file_bytes": 24880, "snapshots": 2359,
                "oldest_snapshot_age_secs": 86481, "manifests": 4924, "avg_manifest_bytes": 10645,
                "partitions": 4, "max_partition_bytes": 122306721, "median_partition_bytes": 64638326,
                "delete_files": 0},
            "findings": findings,
            "history": {"detail": "off"},
            "next_steps": ["last line"],
        })
    }

    #[test]
    fn text_leads_with_the_verdict_then_findings_then_readable_metrics() {
        let out = text(&report(serde_json::json!([
            {"check": "small_files", "severity": "warning", "evidence": "e1", "recommendation": "r1"},
            {"check": "manifest_bloat", "severity": "warning", "evidence": "e2", "recommendation": "r2"},
        ])));
        let lines: Vec<_> = out.lines().collect();
        assert_eq!(
            lines[0], "events: 2 findings (small_files, manifest_bloat)",
            "{out}"
        );
        assert_eq!(
            lines[1..5],
            ["", "warning small_files", "  e1", "  fix: r1"],
            "{out}"
        );
        let files = out.find("files ").unwrap();
        assert!(out.find("fix: r2").unwrap() < files, "{out}");
        assert!(
            out.contains("14,050 data files, 17,357 records, 283.0 MB; median file 20.0 KB"),
            "{out}"
        );
        assert!(
            out.contains("2,359, oldest 1 day; 4,924 manifests"),
            "{out}"
        );
        assert_eq!(lines.last(), Some(&"last line"), "{out}");
    }

    #[test]
    fn trend_shows_only_what_moved_in_readable_units() {
        let mut r = report(serde_json::json!([]));
        r["trend"] = serde_json::json!({"since": "t0", "metrics": {
            "data_files": {"from": 14050, "to": 14228, "change": 178},
            "total_bytes": {"from": 2 << 20, "to": 1 << 20, "change": -(1 << 20)},
            "delete_files": {"from": 0, "to": 0, "change": 0},
        }});
        let out = text(&r);
        assert!(out.contains("trend since t0:\n  data_files: 14,050 -> 14,228 (+178)\n  total_bytes: 2.0 MB -> 1.0 MB (-1.0 MB)\n"), "{out}");
        assert!(!out.contains("delete_files:"), "{out}");
    }

    #[test]
    fn a_table_with_no_findings_says_healthy() {
        let out = text(&report(serde_json::json!([])));
        assert_eq!(
            out.lines().next(),
            Some("events: healthy, no findings"),
            "{out}"
        );
    }

    #[test]
    fn units_are_human_readable() {
        assert_eq!(count(1_234_567), "1,234,567");
        assert_eq!(count(999), "999");
        assert_eq!(bytes(1023), "1023 B");
        assert_eq!(bytes(16 << 20), "16.0 MB");
        assert_eq!(age(3 * 86_400), "3 days");
        assert_eq!(age(7_200), "2 hours");
        assert_eq!(metric("total_bytes", 3 << 20), "3.0 MB");
        assert_eq!(metric("oldest_snapshot_age_secs", 86_400), "1 day");
        assert_eq!(metric("data_files", 14_228), "14,228");
    }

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
