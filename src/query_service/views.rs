// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

//! Bodies of the read-side views (`docs/storage-and-data-models.md`, "Views").
//! Each scans `traces_latest` once with no CTE: DuckDB materializes a twice-used
//! CTE, which its Iceberg scan cannot serialize.

use crate::pricing::Prices;

pub const NAMES: [&str; 7] = [
    "llm_calls",
    "tool_calls",
    "errors",
    "turns",
    "sessions",
    "agent_writes",
    "agent_write_reverts",
];

/// Write mints `t-<trace_id>` as a parentless span's parent (`dashboard/sql.rs` ROOT).
const ROOT: &str =
    "(parent_span_id IS NULL OR parent_span_id = '' OR parent_span_id = concat('t-', trace_id))";

const CACHE_READ_KEYS: &[&str] = &["cache_read.input", "cache_read_input", "input_cache_read"];
const CACHE_WRITE_KEYS: &[&str] = &[
    "cache_write.input",
    "cache_write_input",
    "input_cache_write",
];

fn quote(s: &str) -> String {
    format!("'{}'", s.replace('\'', "''"))
}

/// Keys are quoted in the path: unquoted, a dotted key reads as nested.
fn first_number(col: &str, keys: &[&str]) -> String {
    let picks: Vec<String> = keys
        .iter()
        .map(|k| {
            let path = format!("{col}, {}", quote(&format!("$.\"{k}\"")));
            format!(
                "CASE WHEN json_type({path}) IN ('BIGINT', 'UBIGINT', 'DOUBLE') \
                 THEN TRY_CAST(json_extract({path}) AS DOUBLE) END"
            )
        })
        .collect();
    format!(
        "CASE WHEN json_valid({col}) THEN coalesce({}) END",
        picks.join(", ")
    )
}

/// `Prices::lookup` as CASE arms, in its winning order: longest pattern, then the later entry.
fn price(prices: &Prices, model: &str, output: bool) -> String {
    let mut entries: Vec<(usize, String, f64, f64)> = prices
        .entries()
        .enumerate()
        .map(|(i, (pat, pi, po))| (i, pat.to_ascii_lowercase(), pi, po))
        .collect();
    entries.sort_by(|a, b| b.1.len().cmp(&a.1.len()).then(b.0.cmp(&a.0)));
    let arms: Vec<String> = entries
        .iter()
        .map(|(_, pat, pi, po)| {
            let hit = match pat.strip_suffix('*') {
                Some(prefix) => format!("starts_with({model}, {})", quote(prefix)),
                None => format!("{model} = {}", quote(pat)),
            };
            let p = if output { po } else { pi };
            format!("WHEN {hit} THEN CAST({p:e} AS DOUBLE)")
        })
        .collect();
    if arms.is_empty() {
        return "CAST(NULL AS DOUBLE)".into();
    }
    format!("CASE {} END", arms.join(" "))
}

/// `bedrock_base`: strip `anthropic.`, or a non-empty `<region>.` followed by it.
fn bedrock_base(m: &str) -> String {
    format!(
        "CASE WHEN starts_with({m}, 'anthropic.') THEN substr({m}, 11) \
         WHEN strpos({m}, '.') > 1 AND starts_with(substr({m}, strpos({m}, '.') + 1), 'anthropic.') \
         THEN substr({m}, strpos({m}, '.') + 11) END"
    )
}

/// One row per span of `traces_latest`, plus the trace-level columns every view needs.
fn base(latest: &str, prices: &Prices) -> String {
    let w = "PARTITION BY trace_id ORDER BY is_root DESC, start_time, span_id \
             ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING";
    let first = |col: &str| format!("first_value({col} IGNORE NULLS) OVER ({w})");
    format!(
        "(SELECT *, coalesce({pi_m}, {pi_b}) AS price_in, coalesce({po_m}, {po_b}) AS price_out \
         FROM (SELECT *, {lb} AS lb, \
         {tu} AS trace_user, {ts} AS trace_session, first_value(name) OVER ({w}) AS trace_root_name, \
         bool_or(is_root) OVER (PARTITION BY trace_id) AS trace_has_root, \
         list(parent_span_id) FILTER (WHERE observation_level = 'ERROR') OVER (PARTITION BY trace_id) AS err_parents \
         FROM (SELECT *, {ROOT} AS is_root, lower(provided_model_name) AS lm FROM {latest} AS t) AS l1) AS l2)",
        lb = bedrock_base("lm"),
        tu = first("nullif(user_id, '')"),
        ts = first("nullif(session_id, '')"),
        pi_m = price(prices, "lm", false),
        pi_b = price(prices, "lb", false),
        po_m = price(prices, "lm", true),
        po_b = price(prices, "lb", true),
    )
}

/// `pricing::cost` for one span: a provided cost wins, else priced usage, else NULL.
const SPAN_COST: &str = "CASE WHEN cost_total IS NOT NULL THEN cost_total \
     WHEN usage_input IS NULL AND usage_output IS NULL THEN NULL \
     WHEN price_in IS NOT NULL THEN coalesce(usage_input, 0) * price_in + coalesce(usage_output, 0) * price_out END";
const SPAN_ESTIMATED: &str =
    "(cost_total IS NULL AND (usage_input IS NOT NULL OR usage_output IS NOT NULL) \
     AND price_in IS NOT NULL)";

const OWN_IDS: &str = "coalesce(nullif(user_id, ''), trace_user) AS user_id, \
     coalesce(nullif(session_id, ''), trace_session) AS session_id";

/// `(name, body)`: each body is a parenthesized subquery over `latest`, the expanded `traces_latest`.
pub fn bodies(latest: &str, prices: &Prices) -> Vec<(&'static str, String)> {
    let base = base(latest, prices);
    let llm_calls = format!(
        "(SELECT trace_id, span_id, parent_span_id, name, start_time, end_time, {OWN_IDS}, \
         provided_model_name AS model, usage_input AS input_tokens, usage_output AS output_tokens, \
         {cr} AS cache_read_tokens, {cw} AS cache_write_tokens, usage_total AS total_tokens, \
         {SPAN_COST} AS cost, {SPAN_ESTIMATED} AS cost_estimated \
         FROM {base} AS b WHERE \"type\" = 'GENERATION')",
        cr = first_number("provided_usage_details", CACHE_READ_KEYS),
        cw = first_number("provided_usage_details", CACHE_WRITE_KEYS),
    );
    let tool_calls = format!(
        "(SELECT trace_id, span_id, parent_span_id, name, start_time, end_time, {OWN_IDS}, \
         attributes['gen_ai.tool.name'] AS tool_name, \
         coalesce(observation_level = 'ERROR' OR list_contains(err_parents, span_id), false) AS failed \
         FROM {base} AS b WHERE \"type\" = 'TOOL' AND attributes['gen_ai.tool.name'] IS NOT NULL)"
    );
    let errors = format!(
        "(SELECT trace_id, span_id, parent_span_id, name, \"type\", start_time, end_time, {OWN_IDS}, \
         status_message FROM {base} AS b WHERE observation_level = 'ERROR')"
    );
    let turns = group(
        &base,
        "trace_id",
        "trace_id, any_value(trace_session) AS session_id, any_value(trace_user) AS user_id, \
         min(start_time) AS start_time, max(end_time) AS end_time, sum(spans) AS spans, \
         sum(tokens_in) AS input_tokens, sum(tokens_out) AS output_tokens",
        "trace_session, trace_user, count(*) AS spans, min(start_time) AS start_time, max(end_time) AS end_time, \
         sum(usage_input) AS tokens_in, sum(usage_output) AS tokens_out",
        "trace_session, trace_user",
        "trace_has_root AND trace_root_name = 'claude_code.interaction'",
    );
    let sessions = group(
        &base,
        "trace_session",
        "trace_session AS session_id, max(trace_user) AS user_id, \
         count(DISTINCT trace_id) AS traces, \
         count(DISTINCT trace_id) FILTER (WHERE is_turn) AS turns, \
         min(start_time) AS start_time, max(end_time) AS end_time, sum(spans) AS spans, \
         sum(tokens_in) AS input_tokens, sum(tokens_out) AS output_tokens",
        "trace_id, trace_user, \
         bool_or(trace_has_root AND trace_root_name = 'claude_code.interaction') AS is_turn, \
         count(*) AS spans, min(start_time) AS start_time, max(end_time) AS end_time, \
         sum(usage_input) AS tokens_in, sum(usage_output) AS tokens_out",
        "trace_id, trace_user",
        "true",
    );
    // Committed outputs of runs an agent started (src/writer/lineage.rs); the snapshot id
    // OpenLineage reported, as text, exact where a JSON number would not be.
    let writes = format!(
        "(SELECT trace_id, session_id, user_id, tool_span_id, job, run_id, committed_at, \
         json_extract_string(d, '$.facets.catalog.name') AS catalog, \
         json_extract_string(d, '$.facets.symlinks.identifiers[0].name') AS table_name, \
         json_extract_string(d, '$.namespace') AS dataset_namespace, \
         json_extract_string(d, '$.name') AS dataset_name, \
         json_extract_string(d, '$.facets.version.datasetVersion') AS reported_snapshot_id, \
         TRY_CAST(json_extract(d, '$.outputFacets.outputStatistics.rowCount') AS BIGINT) AS \"rows\" \
         FROM (SELECT trace_id, {OWN_IDS}, parent_span_id AS tool_span_id, name AS job, \
         attributes['openlineage.run_id'] AS run_id, start_time AS committed_at, \
         unnest(CASE WHEN json_valid(output) AND json_type(output) = 'ARRAY' \
         THEN CAST(json(output) AS JSON[]) END) AS d \
         FROM {base} AS b WHERE scope_name = 'openlineage' \
         AND attributes['openlineage.event_type'] = 'COMPLETE') AS o \
         WHERE json_extract_string(d, '$.facets.version.datasetVersion') IS NOT NULL)"
    );
    let reverts = format!(
        "(SELECT w.*, a.spark_app_ids, a.agent_started_at FROM \
         (SELECT trace_id, any_value(session_id) AS session_id, any_value(user_id) AS user_id, \
         catalog, table_name, dataset_namespace, dataset_name, \
         list(DISTINCT reported_snapshot_id ORDER BY reported_snapshot_id) AS reported_snapshot_ids, \
         min(committed_at) AS first_committed_at, max(committed_at) AS last_committed_at \
         FROM {writes} AS w \
         GROUP BY trace_id, catalog, table_name, dataset_namespace, dataset_name) AS w \
         LEFT JOIN (SELECT trace_id, list(DISTINCT attributes['openlineage.spark.app_id'] \
         ORDER BY attributes['openlineage.spark.app_id']) AS spark_app_ids, \
         min(start_time) AS agent_started_at \
         FROM {latest} AS t WHERE scope_name = 'openlineage' \
         AND attributes['openlineage.spark.app_id'] IS NOT NULL GROUP BY trace_id) AS a \
         USING (trace_id))"
    );
    vec![
        ("llm_calls", llm_calls),
        ("tool_calls", tool_calls),
        ("errors", errors),
        ("turns", turns),
        ("sessions", sessions),
        ("agent_writes", writes),
        ("agent_write_reverts", reverts),
    ]
}

/// Two levels over one scan: per (key, model) parts as the dashboard prices them, then per key.
/// `inner` and `inner_keys` carry what the outer level needs; `filter` picks the spans' traces.
fn group(
    base: &str,
    key: &str,
    outer: &str,
    inner: &str,
    inner_keys: &str,
    filter: &str,
) -> String {
    format!(
        "(SELECT {outer}, \
         CASE WHEN sum(provided) IS NULL AND sum(part_cost) IS NULL THEN NULL \
         ELSE coalesce(sum(provided), 0) + coalesce(sum(part_cost), 0) END AS cost, \
         coalesce(bool_or(part_cost IS NOT NULL), false) AS cost_estimated, \
         coalesce(bool_or(has_usage AND part_cost IS NULL), false) AS cost_partial \
         FROM (SELECT {key}, {inner}, sum(cost_total) AS provided, \
         (count(usage_input) FILTER (WHERE cost_total IS NULL) > 0 \
          OR count(usage_output) FILTER (WHERE cost_total IS NULL) > 0) AS has_usage, \
         CASE WHEN count(usage_input) FILTER (WHERE cost_total IS NULL) > 0 \
          OR count(usage_output) FILTER (WHERE cost_total IS NULL) > 0 THEN \
         coalesce(sum(usage_input) FILTER (WHERE cost_total IS NULL), 0) * max(price_in) \
         + coalesce(sum(usage_output) FILTER (WHERE cost_total IS NULL), 0) * max(price_out) END AS part_cost \
         FROM {base} AS b WHERE {filter} GROUP BY {key}, {inner_keys}, provided_model_name) AS parts \
         GROUP BY {key})"
    )
}
