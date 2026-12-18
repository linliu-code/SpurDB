// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

use std::hash::{BuildHasher, Hasher};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use arrow::array::{Array, StringArray};
use arrow::datatypes::DataType;
use serde::Serialize;
use serde_json::{json, Map, Value};

pub(crate) const SERVICE: &str = "spurdb-health";
const SPAN_NAME: &str = "health";
const WRITE_TIMEOUT: Duration = Duration::from_secs(2);
const TREND_TIMEOUT: Duration = Duration::from_secs(10);
const TREND_DAYS: u32 = 90;
pub(crate) const START_SERVER_LINE: &str =
    "History is off: run \"spurdb start-server\" to keep a trend of this table.";
pub(crate) const AGENT_LINE: &str = "Your agent's own sessions can be traced here too: see \
     \"Example: Claude Code\" in the SpurDB README \
     (https://github.com/onehouseinc/SpurDB#connect-your-own-agents)";
const NOT_YET_QUERYABLE: &str = "no earlier run of this table is queryable yet; a run becomes \
     queryable after the writer's next snapshot publication (2 s by default)";

#[derive(Debug, Serialize)]
pub(crate) struct History {
    pub status: &'static str,
    pub detail: String,
}

impl History {
    pub(crate) fn next_steps(&self) -> Vec<&'static str> {
        match self.status {
            "written" => vec![AGENT_LINE],
            "off" => vec![START_SERVER_LINE],
            _ => vec![],
        }
    }
}

// The server binds 0.0.0.0 by default; a client has to dial loopback.
fn local(addr: String) -> String {
    match addr.strip_prefix("0.0.0.0:") {
        Some(port) => format!("127.0.0.1:{port}"),
        None => addr,
    }
}

fn writer_url() -> String {
    let addr = crate::common::config::string("SPURDB_WRITER_HOST", "0.0.0.0:4318");
    format!("http://{}/v1/traces", local(addr))
}

fn query_url() -> String {
    let addr = crate::common::config::string("SPURDB_QUERY_HOST", "0.0.0.0:8815");
    format!("http://{}", local(addr))
}

fn random_hex(words: usize) -> String {
    let state = std::collections::hash_map::RandomState::new();
    (0..words)
        .map(|i| {
            let mut h = state.build_hasher();
            h.write_usize(i);
            h.write_u128(now_nanos());
            format!("{:016x}", h.finish() | 1)
        })
        .collect()
}

fn now_nanos() -> u128 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos())
}

fn span(report: &Value, started_ns: u128, ended_ns: u128) -> Value {
    let mut attributes = vec![
        json!({"key": "health.table", "value": {"stringValue": report["table"]}}),
        // trace_name is a plain column, so --trend can filter on it in SQL.
        json!({"key": "trace.name", "value": {"stringValue": report["table"]}}),
        json!({"key": "trace.observation.output", "value": {"stringValue": report.to_string()}}),
    ];
    if let Some(id) = report["snapshot_id"].as_i64() {
        attributes
            .push(json!({"key": "health.snapshot_id", "value": {"intValue": id.to_string()}}));
    }
    if let Some(metrics) = report["metrics"].as_object() {
        for (name, value) in metrics {
            attributes.push(
                json!({"key": format!("health.{name}"), "value": {"intValue": value.to_string()}}),
            );
        }
    }
    let checks: Vec<&str> = report["findings"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|f| f["check"].as_str())
        .collect();
    attributes.push(json!({"key": "health.findings", "value": {"stringValue": checks.join(",")}}));
    json!({"resourceSpans": [{
        "resource": {"attributes": [{"key": "service.name", "value": {"stringValue": SERVICE}}]},
        "scopeSpans": [{
            "scope": {"name": SERVICE},
            "spans": [{
                "traceId": random_hex(2),
                "spanId": random_hex(1),
                "name": SPAN_NAME,
                "kind": 1,
                "startTimeUnixNano": started_ns.to_string(),
                "endTimeUnixNano": ended_ns.to_string(),
                "attributes": attributes,
            }],
        }],
    }]})
}

/// Writes the run as one span. An unreachable writer turns history off; it never fails the run.
pub(crate) async fn write(report: &Value, started_ns: u128) -> History {
    let url = writer_url();
    let body = span(report, started_ns, now_nanos());
    let sent = reqwest::Client::new()
        .post(&url)
        .header(reqwest::header::CONTENT_TYPE, "application/json")
        .body(body.to_string())
        .timeout(WRITE_TIMEOUT)
        .send()
        .await;
    let response = match sent {
        Ok(r) => r,
        Err(e) if e.is_connect() => {
            return History {
                status: "off",
                detail: format!("no SpurDB writer at {url}"),
            }
        }
        Err(e) if e.is_timeout() => {
            return History {
                status: "error",
                detail: format!(
                    "the writer at {url} did not acknowledge within {}s; this run may still be recorded",
                    WRITE_TIMEOUT.as_secs()
                ),
            }
        }
        Err(e) => {
            return History {
                status: "error",
                detail: format!("write to {url} failed: {e}"),
            }
        }
    };
    let status = response.status();
    let reply = response.text().await.unwrap_or_default();
    if !status.is_success() || reply.contains("\"rejectedSpans\"") {
        return History {
            status: "error",
            detail: format!(
                "write to {url}: HTTP {status} {}",
                reply.chars().take(300).collect::<String>()
            ),
        };
    }
    History {
        status: "written",
        detail: format!("run written to {url} as service {SERVICE}"),
    }
}

fn strings(column: &dyn Array) -> Result<StringArray, String> {
    let cast = arrow::compute::cast(column, &DataType::Utf8).map_err(|e| e.to_string())?;
    Ok(cast
        .as_any()
        .downcast_ref::<StringArray>()
        .ok_or("not a string column")?
        .clone())
}

/// Earlier runs of `table` within TREND_DAYS, newest first, as (start time, report).
async fn earlier_runs(table: &str) -> Result<Vec<(String, Value)>, String> {
    let url = query_url();
    let client = crate::dashboard::client::ReadClient::connect(&url)
        .await
        .map_err(|e| format!("{e:?}"))?
        .with_timeout(TREND_TIMEOUT);
    let sql = format!(
        "SELECT CAST(start_time AS VARCHAR), output FROM traces_latest \
         WHERE service_name = '{SERVICE}' AND name = '{SPAN_NAME}' AND trace_name = '{}' \
         AND start_time >= now() - INTERVAL {TREND_DAYS} DAY \
         ORDER BY start_time DESC",
        table.replace('\'', "''")
    );
    let batches = client
        .query(&sql)
        .await
        .map_err(|e| format!("query {url}: {e:?}"))?;
    let mut runs = Vec::new();
    for batch in batches {
        let (times, outputs) = (strings(batch.column(0))?, strings(batch.column(1))?);
        for i in 0..batch.num_rows() {
            if outputs.is_null(i) {
                continue;
            }
            if let Ok(report) = serde_json::from_str::<Value>(outputs.value(i)) {
                runs.push((times.value(i).to_string(), report));
            }
        }
    }
    Ok(runs)
}

/// The change per metric since the newest earlier run that is queryable.
pub(crate) async fn trend(table: &str, metrics: &Value) -> Value {
    let runs = match earlier_runs(table).await {
        Ok(runs) => runs,
        Err(e) => return json!({"error": e}),
    };
    let Some((since, previous)) = runs.first() else {
        return json!({"runs": 0, "note": NOT_YET_QUERYABLE});
    };
    let mut changes = Map::new();
    for (name, now) in metrics.as_object().into_iter().flatten() {
        let before = &previous["metrics"][name];
        let change = match (before.as_i64(), now.as_i64()) {
            (Some(b), Some(n)) => json!(n - b),
            _ => Value::Null,
        };
        changes.insert(
            name.clone(),
            json!({"from": before, "to": now, "change": change}),
        );
    }
    json!({"runs": runs.len(), "since": since, "metrics": changes})
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn local_dials_loopback_for_a_wildcard_bind() {
        assert_eq!(local("0.0.0.0:4318".into()), "127.0.0.1:4318");
        assert_eq!(local("10.0.0.5:4318".into()), "10.0.0.5:4318");
    }

    #[test]
    fn span_carries_table_metrics_and_findings() {
        let report = json!({
            "table": "file:///t/metadata/v1.metadata.json",
            "snapshot_id": 7,
            "metrics": {"data_files": 3},
            "findings": [{"check": "small_files"}, {"check": "snapshot_growth"}],
        });
        let body = span(&report, 1, 2);
        let s = &body["resourceSpans"][0]["scopeSpans"][0]["spans"][0];
        assert_eq!(s["traceId"].as_str().unwrap().len(), 32);
        assert_eq!(s["spanId"].as_str().unwrap().len(), 16);
        let attr = |k: &str| {
            s["attributes"]
                .as_array()
                .unwrap()
                .iter()
                .find(|a| a["key"] == k)
                .map(|a| a["value"].clone())
                .unwrap()
        };
        assert_eq!(attr("health.data_files"), json!({"intValue": "3"}));
        assert_eq!(
            attr("trace.name"),
            json!({"stringValue": "file:///t/metadata/v1.metadata.json"})
        );
        assert_eq!(attr("health.snapshot_id"), json!({"intValue": "7"}));
        assert_eq!(
            attr("health.findings"),
            json!({"stringValue": "small_files,snapshot_growth"})
        );
        let output: Value = serde_json::from_str(
            attr("trace.observation.output")["stringValue"]
                .as_str()
                .unwrap(),
        )
        .unwrap();
        assert_eq!(output, report);
    }
}
