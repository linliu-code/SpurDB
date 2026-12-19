// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

//! `spurdb mcp`: a read-only stdio MCP server over the query service's Flight SQL.

use std::time::Duration;

use arrow::record_batch::RecordBatch;
use rmcp::handler::server::wrapper::Parameters;
use rmcp::model::{CallToolResult, ContentBlock, Implementation, ServerCapabilities, ServerConfig};
use rmcp::{schemars, tool, tool_handler, tool_router, ErrorData, ServerHandler, ServiceExt};
use serde_json::{json, Map, Value};

use crate::dashboard::{json, ReadClient, UiError};

pub(super) const DEFAULT_QUERY: &str = "http://127.0.0.1:8815";
pub(super) const DEFAULT_MAX_ROWS: usize = 50;
pub(super) const DEFAULT_MAX_BYTES: usize = 32 * 1024;
pub(super) const DEFAULT_TIMEOUT_SECS: u64 = 30;
/// Per cell, after `json::rows`: its map and list cells have no entry limit of their own.
const MAX_CELL_BYTES: usize = 2048;

#[derive(Debug, PartialEq, Eq)]
pub(super) struct Options {
    pub query: String,
    pub max_rows: usize,
    pub max_bytes: usize,
    pub timeout: Duration,
}

pub(super) async fn serve(opts: Options) -> super::Result<()> {
    let read = ReadClient::connect(&opts.query)
        .await?
        .with_timeout(opts.timeout);
    let server = Spur {
        read,
        max_rows: opts.max_rows,
        max_bytes: opts.max_bytes,
    };
    server
        .serve(rmcp::transport::stdio())
        .await?
        .waiting()
        .await?;
    Ok(())
}

struct Spur {
    read: ReadClient,
    max_rows: usize,
    max_bytes: usize,
}

#[derive(serde::Deserialize, schemars::JsonSchema)]
struct QueryArgs {
    /// One SELECT (or EXPLAIN SELECT) over the `traces` table, in DuckDB SQL.
    sql: String,
    /// Most rows to return; the server's --max-rows when omitted.
    max_rows: Option<usize>,
}

#[derive(serde::Deserialize, schemars::JsonSchema)]
struct FailedArgs {
    /// Look back this many hours; 24 when omitted.
    hours: Option<u32>,
    /// Most sessions to return; 20 when omitted.
    limit: Option<u32>,
}

#[derive(serde::Deserialize, schemars::JsonSchema)]
struct UsageArgs {
    /// Look back this many hours; 24 when omitted.
    hours: Option<u32>,
}

#[tool_router]
impl Spur {
    #[tool(
        description = "Run one read-only SQL query (SELECT or EXPLAIN SELECT) over `traces_latest` (one row per span) or `traces` (every stored write, retries included); see describe_traces for columns. A function allowlist applies, and an error names the rejected function. Returns {rows, truncated}: rows are capped by count and size, and truncated: true means narrow the query.",
        annotations(read_only_hint = true)
    )]
    async fn query(
        &self,
        Parameters(QueryArgs { sql, max_rows }): Parameters<QueryArgs>,
    ) -> Result<CallToolResult, ErrorData> {
        // A row is at least 2 bytes of JSON, so more rows than bytes can never be returned.
        let max_rows = max_rows.unwrap_or(self.max_rows).clamp(1, self.max_bytes);
        Ok(self.rows(&sql, max_rows).await)
    }

    #[tool(
        description = "Columns of `traces` and `traces_latest`, which share one schema, with their types.",
        annotations(read_only_hint = true)
    )]
    async fn describe_traces(&self) -> Result<CallToolResult, ErrorData> {
        Ok(match self.read.schema("SELECT * FROM traces").await {
            Ok(schema) => {
                let columns: Vec<Value> = schema
                    .fields()
                    .iter()
                    .map(|f| {
                        json!({
                            "name": f.name(),
                            "type": f.data_type().to_string(),
                            "nullable": f.is_nullable(),
                        })
                    })
                    .collect();
                success(json!({ "columns": columns }))
            }
            Err(e) => failure(e),
        })
    }

    #[tool(
        description = "Sessions with ERROR spans in the last `hours`, newest first: session_id, errors, first_at, last_at and one status_message.",
        annotations(read_only_hint = true)
    )]
    async fn recent_failed_sessions(
        &self,
        Parameters(FailedArgs { hours, limit }): Parameters<FailedArgs>,
    ) -> Result<CallToolResult, ErrorData> {
        let (hours, limit) = (hours.unwrap_or(24), limit.unwrap_or(20));
        // max(), not any_value(): the query service's allowlist has no any_value.
        let sql = format!(
            "SELECT session_id, count(*) AS errors, min(start_time) AS first_at, \
             max(start_time) AS last_at, max(status_message) AS status_message FROM traces_latest \
             WHERE observation_level = 'ERROR' AND session_id IS NOT NULL \
             AND start_time > now() - INTERVAL {hours} HOUR \
             GROUP BY session_id ORDER BY last_at DESC LIMIT {limit}"
        );
        Ok(self.rows(&sql, self.max_rows).await)
    }

    #[tool(
        description = "Token usage and provided cost per model over the last `hours`: model, spans, input, output, total, cost.",
        annotations(read_only_hint = true)
    )]
    async fn token_usage_by_model(
        &self,
        Parameters(UsageArgs { hours }): Parameters<UsageArgs>,
    ) -> Result<CallToolResult, ErrorData> {
        let hours = hours.unwrap_or(24);
        let sql = format!(
            "SELECT provided_model_name AS model, count(*) AS spans, sum(usage_input) AS input, \
             sum(usage_output) AS output, sum(usage_total) AS total, sum(cost_total) AS cost \
             FROM traces_latest WHERE start_time > now() - INTERVAL {hours} HOUR \
             GROUP BY 1 ORDER BY total DESC NULLS LAST"
        );
        Ok(self.rows(&sql, self.max_rows).await)
    }
}

#[tool_handler]
impl ServerHandler for Spur {
    fn get_info(&self) -> ServerConfig {
        ServerConfig::new(ServerCapabilities::builder().enable_tools().build())
            .with_server_info(Implementation::new("spurdb", env!("CARGO_PKG_VERSION")))
            .with_instructions(
                "SpurDB stores agent traces as spans. Query `traces_latest` for one row per \
                 span; `traces` also keeps retried writes. Start with describe_traces; results \
                 are capped, so filter and aggregate rather than selecting everything.",
            )
    }
}

impl Spur {
    async fn rows(&self, sql: &str, max_rows: usize) -> CallToolResult {
        match self.read.query_capped(sql, max_rows).await {
            Ok(batches) => success(page(&batches, max_rows, self.max_bytes)),
            Err(e) => failure(e),
        }
    }
}

fn success(v: Value) -> CallToolResult {
    CallToolResult::success(vec![ContentBlock::text(v.to_string())])
}

/// The query service's own wording, e.g. "rejected: only SELECT ...", not the UI's "query failed".
fn failure(e: UiError) -> CallToolResult {
    CallToolResult::error(vec![ContentBlock::text(e.to_string())])
}

/// Whole rows up to `max_rows` or `max_bytes` of JSON; the first row is always returned.
fn page(batches: &[RecordBatch], max_rows: usize, max_bytes: usize) -> Value {
    let head = head(batches, max_rows.saturating_add(1));
    let all = json::rows(&head);
    let mut truncated = all.len() > max_rows;
    let mut rows = Vec::new();
    let mut bytes = 2; // []
    for row in all.into_iter().take(max_rows) {
        let row = Value::Object(cap_cells(row));
        let n = row.to_string().len() + usize::from(!rows.is_empty());
        if !rows.is_empty() && bytes + n > max_bytes {
            truncated = true;
            break;
        }
        bytes += n;
        rows.push(row);
    }
    json!({ "rows": rows, "truncated": truncated })
}

/// The first `n` rows, so JSON is built only for rows that can be returned.
fn head(batches: &[RecordBatch], n: usize) -> Vec<RecordBatch> {
    let mut left = n;
    let mut out = Vec::new();
    for b in batches {
        if left == 0 {
            break;
        }
        let take = b.num_rows().min(left);
        out.push(b.slice(0, take));
        left -= take;
    }
    out
}

/// A cell over the cap becomes its JSON text, cut at a char boundary, plus `<col>_truncated`.
fn cap_cells(row: json::Row) -> json::Row {
    let mut out = Map::new();
    for (k, v) in row {
        let text = match v {
            Value::String(s) if s.len() <= MAX_CELL_BYTES => {
                out.insert(k, Value::String(s));
                continue;
            }
            Value::String(s) => s,
            other => {
                let s = other.to_string();
                if s.len() <= MAX_CELL_BYTES {
                    out.insert(k, other);
                    continue;
                }
                s
            }
        };
        let mut end = MAX_CELL_BYTES;
        while !text.is_char_boundary(end) {
            end -= 1;
        }
        out.insert(k.clone(), Value::String(text[..end].to_string()));
        out.insert(format!("{k}_truncated"), Value::Bool(true));
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{Int64Array, StringArray};
    use std::sync::Arc;

    fn ids(n: i64) -> RecordBatch {
        RecordBatch::try_from_iter([("id", Arc::new(Int64Array::from_iter_values(0..n)) as _)])
            .unwrap()
    }

    #[test]
    fn rows_stop_at_the_row_cap_or_the_byte_budget_but_never_return_none() {
        let p = page(&[ids(10)], 3, 1 << 20);
        assert_eq!(
            (p["rows"].as_array().unwrap().len(), &p["truncated"]),
            (3, &json!(true))
        );
        let p = page(&[ids(3)], 3, 1 << 20);
        assert_eq!(
            (p["rows"].as_array().unwrap().len(), &p["truncated"]),
            (3, &json!(false))
        );
        // {"id":0} is 8 bytes: [ + 8 + , + 8 + ] = 19 fits two rows, not three.
        let p = page(&[ids(10)], 10, 19);
        assert_eq!(p["rows"].to_string().len(), 19);
        assert_eq!(p["truncated"], true);
        let p = page(&[ids(10)], 10, 1);
        assert_eq!(p["rows"].as_array().unwrap().len(), 1, "first row always");
    }

    #[test]
    fn an_oversized_cell_is_cut_to_text_at_a_char_boundary() {
        let big = format!("{}€", "a".repeat(MAX_CELL_BYTES - 1));
        let b = RecordBatch::try_from_iter([(
            "s",
            Arc::new(StringArray::from(vec![big.as_str(), "small"])) as _,
        )])
        .unwrap();
        let p = page(&[b], 10, 1 << 20);
        assert_eq!(
            p["rows"][0]["s"].as_str().unwrap().len(),
            MAX_CELL_BYTES - 1
        );
        assert_eq!(p["rows"][0]["s_truncated"], true);
        assert_eq!(p["rows"][1]["s"], "small");
        assert!(p["rows"][1].get("s_truncated").is_none());

        let mut row = Map::new();
        row.insert("m".into(), json!({"k": "v".repeat(3 * MAX_CELL_BYTES)}));
        let row = cap_cells(row);
        assert!(row["m"].as_str().unwrap().starts_with(r#"{"k":"vvv"#));
        assert_eq!(row["m"].as_str().unwrap().len(), MAX_CELL_BYTES);
        assert_eq!(row["m_truncated"], true);
    }
}
