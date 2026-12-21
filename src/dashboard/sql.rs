// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

//! SQL templates for the list endpoints. Pure: typed filters in, one statement out.

use super::errors::UiError;
use super::params::{
    sql_like, sql_string, sql_ts, sql_value, Cursor, GroupFilter, ObservationFilter, TimeRange,
    TraceFilter,
};

pub const PAGE: usize = 50;
const FETCH: usize = PAGE + 1;

/// Write mints `t-<trace_id>` as a parentless span's parent, never empty.
const ROOT: &str =
    "(parent_span_id IS NULL OR parent_span_id = '' OR parent_span_id = concat('t-', trace_id))";

/// Inlined per use: DuckDB materializes a twice-used CTE, which its Iceberg scan cannot serialize.
fn in_range(alias: &str, r: &TimeRange) -> String {
    format!(
        "{alias}start_time >= {} AND {alias}start_time < {}",
        sql_ts(r.from),
        sql_ts(r.to)
    )
}

fn contains(col: &str, s: &str) -> Result<String, UiError> {
    Ok(format!(
        "lower({col}) LIKE lower({}) ESCAPE '\\'",
        sql_like(s)?
    ))
}

fn below(cols: &[&str], c: &Cursor) -> Result<String, UiError> {
    let mut vals = vec![sql_ts(c.ts), sql_value(&c.key)?];
    if cols.len() == 3 {
        let sub = c
            .sub
            .as_deref()
            .ok_or_else(|| UiError::BadRequest("invalid cursor".into()))?;
        vals.push(sql_value(sub)?);
    }
    Ok(format!("({}) < ({})", cols.join(", "), vals.join(", ")))
}

fn clause(keyword: &str, preds: &[String]) -> String {
    if preds.is_empty() {
        String::new()
    } else {
        format!(" {keyword} {}", preds.join(" AND "))
    }
}

fn trace_attr(col: &str) -> String {
    format!("max(nullif({col}, ''))")
}

/// One service and how many there are: list functions are outside the read allowlist.
fn services(prefix: &str) -> String {
    format!(
        "max(nullif({prefix}service_name, '')) AS service, count(DISTINCT nullif({prefix}service_name, '')) AS service_count"
    )
}

/// Matches a trace or group with any span from `s`, not only the one `service` shows.
fn service_hit(prefix: &str, s: &str) -> Result<String, UiError> {
    Ok(format!(
        "max(CASE WHEN {prefix}service_name = {} THEN 1 ELSE 0 END) = 1",
        sql_string(s)?
    ))
}

const TRACE_NAME: &str = "coalesce(a.trace_name, r.name)";

/// One row per trace; start, tags and fallback name from its earliest root, else earliest span.
pub fn traces(f: &TraceFilter) -> Result<String, UiError> {
    let mut w = vec!["r.rn = 1".to_string()];
    if let Some(n) = &f.name {
        w.push(contains(TRACE_NAME, n)?);
    }
    if let Some(u) = &f.user_id {
        w.push(format!("a.user_id = {}", sql_string(u)?));
    }
    if let Some(s) = &f.session_id {
        w.push(format!("a.session_id = {}", sql_string(s)?));
    }
    let hit = match &f.service {
        Some(s) => {
            w.push("a.service_hit".into());
            format!(", {} AS service_hit", service_hit("", s)?)
        }
        None => String::new(),
    };
    if let Some(t) = &f.tag {
        w.push(format!("r.tags @> [{}]", sql_string(t)?));
    }
    if f.has_error {
        w.push("a.level_rank = 3".into());
    }
    if let Some(c) = &f.cursor {
        w.push(below(&["r.start_time", "r.trace_id"], c)?);
    }
    Ok(format!(
        "WITH agg AS (SELECT trace_id, count(*) AS spans, epoch_ms(max(end_time)) - epoch_ms(min(start_time)) AS duration_ms, \
         max(CASE observation_level WHEN 'ERROR' THEN 3 WHEN 'WARNING' THEN 2 WHEN 'DEFAULT' THEN 1 ELSE 0 END) AS level_rank, \
         sum(usage_total) AS usage_total, sum(cost_total) AS cost_total, \
         {user} AS user_id, {session} AS session_id, {svc}, {tname} AS trace_name{hit} FROM traces_latest WHERE {range} GROUP BY trace_id),\n\
         pick AS (SELECT trace_id, start_time, name, tags, \
         row_number() OVER (PARTITION BY trace_id ORDER BY CASE WHEN {ROOT} THEN 1 ELSE 0 END DESC, start_time, span_id) AS rn \
         FROM traces_latest WHERE {range})\n\
         SELECT r.trace_id, r.start_time, {TRACE_NAME} AS name, a.user_id, a.session_id, a.service, a.service_count, r.tags, \
         a.spans, a.duration_ms, a.level_rank, a.usage_total, a.cost_total\n\
         FROM pick r JOIN agg a ON a.trace_id = r.trace_id\n\
         WHERE {}\n\
         ORDER BY r.start_time DESC, r.trace_id DESC LIMIT {FETCH}",
        w.join(" AND "),
        range = in_range("", &f.range),
        user = trace_attr("user_id"),
        session = trace_attr("session_id"),
        svc = services(""),
        tname = trace_attr("trace_name"),
    ))
}

pub fn observations(f: &ObservationFilter) -> Result<String, UiError> {
    let mut w = vec![in_range("", &f.range)];
    if let Some(t) = f.r#type {
        w.push(format!("\"type\" = {}", sql_string(t.as_str())?));
    }
    if let Some(n) = &f.name {
        w.push(contains("name", n)?);
    }
    if let Some(m) = &f.model {
        w.push(format!("provided_model_name = {}", sql_string(m)?));
    }
    if let Some(min) = f.min_level.filter(|l| *l > super::params::Level::Debug) {
        let levels: Vec<String> = super::params::Level::ALL
            .into_iter()
            .filter(|l| *l >= min)
            .map(|l| format!("'{}'", l.as_str()))
            .collect();
        w.push(format!("observation_level IN ({})", levels.join(", ")));
    }
    if let Some(c) = &f.cursor {
        w.push(below(&["start_time", "trace_id", "span_id"], c)?);
    }
    Ok(format!(
        "SELECT trace_id, span_id, start_time, end_time, \"type\", name, provided_model_name AS model, observation_level AS level, \
         epoch_ms(end_time) - epoch_ms(start_time) AS latency_ms, usage_input, usage_output, usage_total, cost_total\n\
         FROM traces_latest\n\
         WHERE {}\n\
         ORDER BY start_time DESC, trace_id DESC, span_id DESC LIMIT {FETCH}",
        w.join(" AND ")
    ))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Group {
    Trace,
    Session,
    User,
}

impl Group {
    fn col(self) -> &'static str {
        match self {
            Group::Trace => "trace_id",
            Group::Session => "session_id",
            Group::User => "user_id",
        }
    }
}

/// SDKs often stamp user and session on the root only, so a child inherits its trace's.
fn trace_keys(g: Group, r: &TimeRange) -> String {
    let c = g.col();
    format!(
        "tk AS (SELECT trace_id, {} AS gkey FROM traces_latest WHERE {} AND {c} IS NOT NULL AND {c} <> '' GROUP BY trace_id)",
        trace_attr(c),
        in_range("", r)
    )
}

/// Summed per trace, so a group is not the span of the gap between its traces.
fn trace_durations(r: &TimeRange, keep: &[String]) -> String {
    format!(
        "td AS (SELECT trace_id, epoch_ms(max(end_time)) - epoch_ms(min(start_time)) AS d FROM traces_latest WHERE {} AND trace_id IN (SELECT t.trace_id FROM tk t{}) GROUP BY trace_id),\n\
         gd AS (SELECT t.gkey, sum(td.d) AS dur FROM td JOIN tk t ON t.trace_id = td.trace_id GROUP BY t.gkey)",
        in_range("", r),
        clause("WHERE", keep)
    )
}

fn groups(g: Group, f: &GroupFilter) -> Result<String, UiError> {
    let mut w = vec![in_range("w.", &f.range)];
    let mut having = Vec::new();
    let mut keep = Vec::new();
    if let Some(t) = &f.text {
        keep.push(contains("t.gkey", t)?);
    }
    let extra = match g {
        Group::Session => {
            if let Some(u) = &f.user_id {
                having.push(format!(
                    "max(CASE WHEN w.user_id = {} THEN 1 ELSE 0 END) = 1",
                    sql_string(u)?
                ));
            }
            ""
        }
        Group::User => {
            if let Some(u) = &f.user_id {
                keep.push(format!("t.gkey = {}", sql_string(u)?));
            }
            "count(DISTINCT nullif(w.session_id, '')) AS sessions, "
        }
        Group::Trace => unreachable!("traces are not a group list"),
    };
    if let Some(s) = &f.service {
        having.push(service_hit("w.", s)?);
    }
    let outer = f
        .cursor
        .as_ref()
        .map(|c| below(&["last_seen", "gkey"], c))
        .transpose()?
        .into_iter()
        .collect::<Vec<_>>();
    w.extend(keep.iter().cloned());
    let extra_col = if g == Group::User { "sessions, " } else { "" };
    Ok(format!(
        "WITH {},\n\
         {td},\n\
         g AS (SELECT t.gkey, count(DISTINCT w.trace_id) AS traces, {extra}{svc}, \
         min(w.start_time) AS first_seen, max(w.start_time) AS last_seen, \
         CAST(gd.dur AS BIGINT) AS duration_ms, \
         sum(w.usage_total) AS usage_total, sum(w.cost_total) AS cost_total \
         FROM traces_latest w JOIN tk t ON t.trace_id = w.trace_id JOIN gd ON gd.gkey = t.gkey{} GROUP BY t.gkey, gd.dur{})\n\
         SELECT gkey AS {}, traces, {extra_col}service, service_count, first_seen, last_seen, duration_ms, usage_total, cost_total\n\
         FROM g{}\n\
         ORDER BY last_seen DESC, gkey DESC LIMIT {FETCH}",
        trace_keys(g, &f.range),
        clause("WHERE", &w),
        clause("HAVING", &having),
        g.col(),
        clause("WHERE", &outer),
        td = trace_durations(&f.range, &keep),
        svc = services("w."),
    ))
}

pub fn sessions(f: &GroupFilter) -> Result<String, UiError> {
    groups(Group::Session, f)
}

pub fn users(f: &GroupFilter) -> Result<String, UiError> {
    groups(Group::User, f)
}

pub fn usage_by_model(range: &TimeRange, g: Group, keys: &[String]) -> Result<String, UiError> {
    if keys.is_empty() || keys.len() > PAGE {
        return Err(UiError::Internal(format!(
            "usage_by_model takes 1..={PAGE} keys, got {}",
            keys.len()
        )));
    }
    let list = keys
        .iter()
        .map(|k| sql_value(k))
        .collect::<Result<Vec<_>, _>>()?
        .join(", ");
    let (with, from, key) = match g {
        Group::Trace => (String::new(), "traces_latest w", "w.trace_id"),
        _ => (
            format!("WITH {}\n", trace_keys(g, range)),
            "traces_latest w JOIN tk t ON t.trace_id = w.trace_id",
            "t.gkey",
        ),
    };
    Ok(format!(
        "{with}\
         SELECT {key} AS gkey, w.provided_model_name AS model, sum(w.usage_input) AS usage_input, sum(w.usage_output) AS usage_output\n\
         FROM {from}\n\
         WHERE {} AND {key} IN ({list}) AND w.cost_total IS NULL AND (w.usage_input IS NOT NULL OR w.usage_output IS NOT NULL)\n\
         GROUP BY {key}, w.provided_model_name",
        in_range("w.", range)
    ))
}

/// Per-trace rows, so a trace with two roots or none counts once.
pub fn dash_tiles(r: &TimeRange) -> String {
    format!(
        "SELECT count(*) AS traces, CAST(coalesce(sum(spans), 0) AS BIGINT) AS observations, \
         percentile_cont(0.95) WITHIN GROUP (ORDER BY duration_ms) AS p95_duration_ms, \
         coalesce(100.0 * avg(CASE WHEN has_error THEN 1.0 ELSE 0.0 END), 0) AS error_pct, sum(cost_total) AS cost_total\n\
         FROM (SELECT trace_id, count(*) AS spans, epoch_ms(max(end_time)) - epoch_ms(min(start_time)) AS duration_ms, \
         max(CASE observation_level WHEN 'ERROR' THEN 1 ELSE 0 END) = 1 AS has_error, sum(cost_total) AS cost_total \
         FROM traces_latest WHERE {} GROUP BY trace_id) t",
        in_range("", r)
    )
}

pub fn dash_traces_per_hour(r: &TimeRange) -> String {
    format!(
        "SELECT date_trunc('hour', started) AS hour, count(*) AS traces\n\
         FROM (SELECT trace_id, coalesce(min(CASE WHEN {ROOT} THEN start_time END), min(start_time)) AS started \
         FROM traces_latest WHERE {} GROUP BY trace_id) t\n\
         GROUP BY 1 ORDER BY 1",
        in_range("", r)
    )
}

pub fn dash_top_names(r: &TimeRange) -> String {
    format!(
        "SELECT name, count(*) AS n, percentile_cont(0.5) WITHIN GROUP (ORDER BY epoch_ms(end_time) - epoch_ms(start_time)) AS p50_ms\n\
         FROM traces_latest\n\
         WHERE {}\n\
         GROUP BY name ORDER BY n DESC, name LIMIT 10",
        in_range("", r)
    )
}

pub fn dash_latency_by_model(r: &TimeRange) -> String {
    format!(
        "SELECT provided_model_name AS model, count(*) AS n, \
         percentile_cont(0.5) WITHIN GROUP (ORDER BY epoch_ms(end_time) - epoch_ms(start_time)) AS p50_ms, \
         percentile_cont(0.95) WITHIN GROUP (ORDER BY epoch_ms(end_time) - epoch_ms(start_time)) AS p95_ms, \
         percentile_cont(0.99) WITHIN GROUP (ORDER BY epoch_ms(end_time) - epoch_ms(start_time)) AS p99_ms\n\
         FROM traces_latest\n\
         WHERE {} AND \"type\" = 'GENERATION' AND provided_model_name IS NOT NULL AND provided_model_name <> ''\n\
         GROUP BY provided_model_name ORDER BY n DESC, model LIMIT 20",
        in_range("", r)
    )
}

pub fn dash_errors_per_hour(r: &TimeRange) -> String {
    format!(
        "SELECT date_trunc('hour', start_time) AS hour, \
         count(CASE WHEN observation_level = 'ERROR' THEN 1 END) AS errors, count(CASE WHEN observation_level = 'WARNING' THEN 1 END) AS warnings\n\
         FROM traces_latest\n\
         WHERE {} AND observation_level IN ('ERROR', 'WARNING')\n\
         GROUP BY 1 ORDER BY 1",
        in_range("", r)
    )
}

pub fn dash_cost_by_model(r: &TimeRange) -> String {
    format!(
        "SELECT provided_model_name AS model, sum(cost_total) AS cost_provided, \
         sum(CASE WHEN cost_total IS NULL THEN usage_input END) AS usage_input, \
         sum(CASE WHEN cost_total IS NULL THEN usage_output END) AS usage_output\n\
         FROM traces_latest\n\
         WHERE {}\n\
         GROUP BY provided_model_name",
        in_range("", r)
    )
}

pub const MAX_TRACE_SPANS: usize = 5000;

/// Path ids are checked here, before they are quoted.
pub fn valid_id(id: &str) -> Result<&str, UiError> {
    let ok = (1..=128).contains(&id.len())
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b':' | b'.'));
    if ok {
        Ok(id)
    } else {
        Err(UiError::BadRequest("invalid id".into()))
    }
}

/// `traces_latest` keeps one row per span, so every page counts a re-sent span once.
fn latest(trace_id: &str, r: &TimeRange) -> Result<String, UiError> {
    Ok(format!(
        "(SELECT * FROM traces_latest WHERE trace_id = {} AND {})",
        sql_string(valid_id(trace_id)?)?,
        in_range("", r)
    ))
}

pub fn trace_header(trace_id: &str, r: &TimeRange) -> Result<String, UiError> {
    let from = latest(trace_id, r)?;
    Ok(format!(
        "WITH agg AS (SELECT trace_id, count(*) AS spans, epoch_ms(max(end_time)) - epoch_ms(min(start_time)) AS duration_ms, \
         sum(usage_total) AS usage_total, sum(cost_total) AS cost_total, \
         {user} AS user_id, {session} AS session_id, {tname} AS trace_name FROM {from} GROUP BY trace_id),\n\
         pick AS (SELECT trace_id, start_time, name, \
         row_number() OVER (PARTITION BY trace_id ORDER BY CASE WHEN {ROOT} THEN 1 ELSE 0 END DESC, start_time, span_id) AS rn \
         FROM {from})\n\
         SELECT r.trace_id, r.start_time, {TRACE_NAME} AS name, a.user_id, a.session_id, \
         a.spans, a.duration_ms, a.usage_total, a.cost_total\n\
         FROM pick r JOIN agg a ON a.trace_id = r.trace_id\n\
         WHERE r.rn = 1",
        user = trace_attr("user_id"),
        session = trace_attr("session_id"),
        tname = trace_attr("trace_name"),
    ))
}

pub fn trace_usage(trace_id: &str, r: &TimeRange) -> Result<String, UiError> {
    let from = latest(trace_id, r)?;
    Ok(format!(
        "SELECT provided_model_name AS model, sum(usage_input) AS usage_input, sum(usage_output) AS usage_output\n\
         FROM {from}\n\
         WHERE cost_total IS NULL AND (usage_input IS NOT NULL OR usage_output IS NOT NULL)\n\
         GROUP BY provided_model_name"
    ))
}

pub fn trace_spans(trace_id: &str, r: &TimeRange) -> Result<String, UiError> {
    let from = latest(trace_id, r)?;
    Ok(format!(
        "SELECT trace_id, span_id, parent_span_id, name, \"type\", observation_level AS level, start_time, end_time, \
         provided_model_name, usage_input, usage_output, usage_total, cost_total\n\
         FROM {from}\n\
         ORDER BY start_time, span_id LIMIT {}",
        MAX_TRACE_SPANS + 1
    ))
}

pub fn span_payload(trace_id: &str, span_id: &str, r: &TimeRange) -> Result<String, UiError> {
    let t = sql_string(valid_id(trace_id)?)?;
    let s = sql_string(valid_id(span_id)?)?;
    Ok(format!(
        "SELECT input, output, metadata, \
         status_message, model_parameters, environment, release, version, service_name, service_version, \
         scope_name, scope_version, prompt_name, prompt_version, telemetry_sdk_name, telemetry_sdk_language, telemetry_sdk_version, \
         provider_name, attributes, resource_attributes, scope_attributes, events\n\
         FROM traces_latest\n\
         WHERE trace_id = {t} AND span_id = {s} AND {}\n\
         LIMIT 1",
        in_range("", r)
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::dashboard::params::{Level, ObsType};
    use chrono::{DateTime, Utc};

    fn t(s: &str) -> DateTime<Utc> {
        DateTime::parse_from_rfc3339(s).unwrap().with_timezone(&Utc)
    }

    fn range() -> TimeRange {
        TimeRange {
            from: t("2026-09-28T12:00:00Z"),
            to: t("2026-09-29T12:00:00Z"),
        }
    }

    fn cur(sub: Option<&str>) -> Cursor {
        Cursor {
            range: range(),
            ts: t("2026-09-29T11:00:00.25Z"),
            key: "k'1".into(),
            sub: sub.map(Into::into),
        }
    }

    const RANGE: &str = "start_time >= TIMESTAMP '2026-09-28 12:00:00.000000' AND start_time < TIMESTAMP '2026-09-29 12:00:00.000000'";
    const W_RANGE: &str = "w.start_time >= TIMESTAMP '2026-09-28 12:00:00.000000' AND w.start_time < TIMESTAMP '2026-09-29 12:00:00.000000'";
    const AGG: &str = "agg AS (SELECT trace_id, count(*) AS spans, epoch_ms(max(end_time)) - epoch_ms(min(start_time)) AS duration_ms, max(CASE observation_level WHEN 'ERROR' THEN 3 WHEN 'WARNING' THEN 2 WHEN 'DEFAULT' THEN 1 ELSE 0 END) AS level_rank, sum(usage_total) AS usage_total, sum(cost_total) AS cost_total, max(nullif(user_id, '')) AS user_id, max(nullif(session_id, '')) AS session_id, max(nullif(service_name, '')) AS service, count(DISTINCT nullif(service_name, '')) AS service_count, max(nullif(trace_name, '')) AS trace_name FROM traces_latest WHERE start_time >= TIMESTAMP '2026-09-28 12:00:00.000000' AND start_time < TIMESTAMP '2026-09-29 12:00:00.000000' GROUP BY trace_id)";
    const PICK: &str = "pick AS (SELECT trace_id, start_time, name, tags, row_number() OVER (PARTITION BY trace_id ORDER BY CASE WHEN (parent_span_id IS NULL OR parent_span_id = '' OR parent_span_id = concat('t-', trace_id)) THEN 1 ELSE 0 END DESC, start_time, span_id) AS rn FROM traces_latest WHERE start_time >= TIMESTAMP '2026-09-28 12:00:00.000000' AND start_time < TIMESTAMP '2026-09-29 12:00:00.000000')";
    const TRACE_SELECT: &str = "SELECT r.trace_id, r.start_time, coalesce(a.trace_name, r.name) AS name, a.user_id, a.session_id, a.service, a.service_count, r.tags, a.spans, a.duration_ms, a.level_rank, a.usage_total, a.cost_total\nFROM pick r JOIN agg a ON a.trace_id = r.trace_id";
    const TRACE_ORDER: &str = "ORDER BY r.start_time DESC, r.trace_id DESC LIMIT 51";
    const OBS_SELECT: &str = "SELECT trace_id, span_id, start_time, end_time, \"type\", name, provided_model_name AS model, observation_level AS level, epoch_ms(end_time) - epoch_ms(start_time) AS latency_ms, usage_input, usage_output, usage_total, cost_total\nFROM traces_latest";
    const OBS_ORDER: &str = "ORDER BY start_time DESC, trace_id DESC, span_id DESC LIMIT 51";
    const CURSOR_TS: &str = "TIMESTAMP '2026-09-29 11:00:00.250000'";

    fn group_sql(
        col: &str,
        extra: &str,
        extra_col: &str,
        w: &str,
        having: &str,
        outer: &str,
    ) -> String {
        let keep = w.replacen(" AND ", " WHERE ", 1);
        format!(
            "WITH tk AS (SELECT trace_id, max(nullif({col}, '')) AS gkey FROM traces_latest WHERE {RANGE} AND {col} IS NOT NULL AND {col} <> '' GROUP BY trace_id),\n\
             td AS (SELECT trace_id, epoch_ms(max(end_time)) - epoch_ms(min(start_time)) AS d FROM traces_latest WHERE {RANGE} AND trace_id IN (SELECT t.trace_id FROM tk t{keep}) GROUP BY trace_id),\n\
             gd AS (SELECT t.gkey, sum(td.d) AS dur FROM td JOIN tk t ON t.trace_id = td.trace_id GROUP BY t.gkey),\n\
             g AS (SELECT t.gkey, count(DISTINCT w.trace_id) AS traces, {extra}max(nullif(w.service_name, '')) AS service, count(DISTINCT nullif(w.service_name, '')) AS service_count, min(w.start_time) AS first_seen, max(w.start_time) AS last_seen, \
             CAST(gd.dur AS BIGINT) AS duration_ms, sum(w.usage_total) AS usage_total, sum(w.cost_total) AS cost_total \
             FROM traces_latest w JOIN tk t ON t.trace_id = w.trace_id JOIN gd ON gd.gkey = t.gkey WHERE {W_RANGE}{w} GROUP BY t.gkey, gd.dur{having})\n\
             SELECT gkey AS {col}, traces, {extra_col}service, service_count, first_seen, last_seen, duration_ms, usage_total, cost_total\n\
             FROM g{outer}\n\
             ORDER BY last_seen DESC, gkey DESC LIMIT 51"
        )
    }

    fn cases() -> Vec<(&'static str, String, String)> {
        let tf = |name: Option<&str>, all: bool, cursor: Option<Cursor>| TraceFilter {
            range: range(),
            name: name.map(Into::into),
            user_id: all.then(|| "u'1".into()),
            session_id: all.then(|| "s1".into()),
            service: all.then(|| "claude-code".into()),
            tag: all.then(|| "prod".into()),
            has_error: all,
            cursor,
        };
        let of = |all: bool, cursor: Option<Cursor>| ObservationFilter {
            range: range(),
            r#type: all.then_some(ObsType::Generation),
            name: all.then(|| "50%_".into()),
            model: all.then(|| "gpt-4o".into()),
            min_level: all.then_some(Level::Warning),
            cursor,
        };
        let gf = |all: bool, cursor: Option<Cursor>| GroupFilter {
            range: range(),
            text: all.then(|| "ab_".into()),
            user_id: all.then(|| "u1".into()),
            service: all.then(|| "svc'1".into()),
            cursor,
        };
        let session_cursor = format!(" WHERE (last_seen, gkey) < ({CURSOR_TS}, 'k''1')");
        vec![
            (
                "traces: none",
                traces(&tf(None, false, None)).unwrap(),
                format!("WITH {AGG},\n{PICK}\n{TRACE_SELECT}\nWHERE r.rn = 1\n{TRACE_ORDER}"),
            ),
            (
                "traces: all",
                traces(&tf(Some("a%b"), true, None)).unwrap(),
                format!(
                    "WITH {},\n{PICK}\n{TRACE_SELECT}\nWHERE r.rn = 1 AND lower(coalesce(a.trace_name, r.name)) LIKE lower('%a\\%b%') ESCAPE '\\' \
                     AND a.user_id = 'u''1' AND a.session_id = 's1' AND a.service_hit AND r.tags @> ['prod'] AND a.level_rank = 3\n{TRACE_ORDER}",
                    AGG.replacen(
                        " FROM traces_latest WHERE",
                        ", max(CASE WHEN service_name = 'claude-code' THEN 1 ELSE 0 END) = 1 AS service_hit FROM traces_latest WHERE",
                        1
                    )
                ),
            ),
            (
                "traces: cursor",
                traces(&tf(None, false, Some(cur(None)))).unwrap(),
                format!(
                    "WITH {AGG},\n{PICK}\n{TRACE_SELECT}\nWHERE r.rn = 1 AND (r.start_time, r.trace_id) < ({CURSOR_TS}, 'k''1')\n{TRACE_ORDER}"
                ),
            ),
            (
                "observations: none",
                observations(&of(false, None)).unwrap(),
                format!("{OBS_SELECT}\nWHERE {RANGE}\n{OBS_ORDER}"),
            ),
            (
                "observations: all",
                observations(&of(true, None)).unwrap(),
                format!(
                    "{OBS_SELECT}\nWHERE {RANGE} AND \"type\" = 'GENERATION' AND lower(name) LIKE lower('%50\\%\\_%') ESCAPE '\\' \
                     AND provided_model_name = 'gpt-4o' AND observation_level IN ('WARNING', 'ERROR')\n{OBS_ORDER}"
                ),
            ),
            (
                "observations: observation_level DEBUG is no filter",
                observations(&ObservationFilter {
                    min_level: Some(Level::Debug),
                    ..of(false, None)
                })
                .unwrap(),
                format!("{OBS_SELECT}\nWHERE {RANGE}\n{OBS_ORDER}"),
            ),
            (
                "observations: cursor",
                observations(&of(false, Some(cur(Some("s'2"))))).unwrap(),
                format!(
                    "{OBS_SELECT}\nWHERE {RANGE} AND (start_time, trace_id, span_id) < ({CURSOR_TS}, 'k''1', 's''2')\n{OBS_ORDER}"
                ),
            ),
            (
                "sessions: none",
                sessions(&gf(false, None)).unwrap(),
                group_sql("session_id", "", "", "", "", ""),
            ),
            (
                "sessions: all",
                sessions(&gf(true, None)).unwrap(),
                group_sql(
                    "session_id",
                    "",
                    "",
                    " AND lower(t.gkey) LIKE lower('%ab\\_%') ESCAPE '\\'",
                    " HAVING max(CASE WHEN w.user_id = 'u1' THEN 1 ELSE 0 END) = 1 AND max(CASE WHEN w.service_name = 'svc''1' THEN 1 ELSE 0 END) = 1",
                    "",
                ),
            ),
            (
                "sessions: cursor",
                sessions(&gf(false, Some(cur(None)))).unwrap(),
                group_sql("session_id", "", "", "", "", &session_cursor),
            ),
            (
                "users: none",
                users(&gf(false, None)).unwrap(),
                group_sql("user_id", "count(DISTINCT nullif(w.session_id, '')) AS sessions, ", "sessions, ", "", "", ""),
            ),
            (
                "users: all",
                users(&gf(true, None)).unwrap(),
                group_sql(
                    "user_id",
                    "count(DISTINCT nullif(w.session_id, '')) AS sessions, ",
                    "sessions, ",
                    " AND lower(t.gkey) LIKE lower('%ab\\_%') ESCAPE '\\' AND t.gkey = 'u1'",
                    " HAVING max(CASE WHEN w.service_name = 'svc''1' THEN 1 ELSE 0 END) = 1",
                    "",
                ),
            ),
            (
                "users: cursor",
                users(&gf(false, Some(cur(None)))).unwrap(),
                group_sql(
                    "user_id",
                    "count(DISTINCT nullif(w.session_id, '')) AS sessions, ",
                    "sessions, ",
                    "",
                    "",
                    &session_cursor,
                ),
            ),
            (
                "usage_by_model: traces",
                usage_by_model(&range(), Group::Trace, &["t1".into(), "t'2".into()]).unwrap(),
                format!(
                    "SELECT w.trace_id AS gkey, w.provided_model_name AS model, sum(w.usage_input) AS usage_input, sum(w.usage_output) AS usage_output\n\
                     FROM traces_latest w\n\
                     WHERE {W_RANGE} AND w.trace_id IN ('t1', 't''2') AND w.cost_total IS NULL AND (w.usage_input IS NOT NULL OR w.usage_output IS NOT NULL)\n\
                     GROUP BY w.trace_id, w.provided_model_name"
                ),
            ),
            (
                "usage_by_model: sessions",
                usage_by_model(&range(), Group::Session, &["s1".into()]).unwrap(),
                format!(
                    "WITH tk AS (SELECT trace_id, max(nullif(session_id, '')) AS gkey FROM traces_latest WHERE {RANGE} AND session_id IS NOT NULL AND session_id <> '' GROUP BY trace_id)\n\
                     SELECT t.gkey AS gkey, w.provided_model_name AS model, sum(w.usage_input) AS usage_input, sum(w.usage_output) AS usage_output\n\
                     FROM traces_latest w JOIN tk t ON t.trace_id = w.trace_id\n\
                     WHERE {W_RANGE} AND t.gkey IN ('s1') AND w.cost_total IS NULL AND (w.usage_input IS NOT NULL OR w.usage_output IS NOT NULL)\n\
                     GROUP BY t.gkey, w.provided_model_name"
                ),
            ),
            (
                "dash_tiles",
                dash_tiles(&range()),
                format!(
                    "SELECT count(*) AS traces, CAST(coalesce(sum(spans), 0) AS BIGINT) AS observations, percentile_cont(0.95) WITHIN GROUP (ORDER BY duration_ms) AS p95_duration_ms, coalesce(100.0 * avg(CASE WHEN has_error THEN 1.0 ELSE 0.0 END), 0) AS error_pct, sum(cost_total) AS cost_total\n\
                     FROM (SELECT trace_id, count(*) AS spans, epoch_ms(max(end_time)) - epoch_ms(min(start_time)) AS duration_ms, max(CASE observation_level WHEN 'ERROR' THEN 1 ELSE 0 END) = 1 AS has_error, sum(cost_total) AS cost_total FROM traces_latest WHERE {RANGE} GROUP BY trace_id) t"
                ),
            ),
            (
                "dash_traces_per_hour",
                dash_traces_per_hour(&range()),
                format!(
                    "SELECT date_trunc('hour', started) AS hour, count(*) AS traces\n\
                     FROM (SELECT trace_id, coalesce(min(CASE WHEN (parent_span_id IS NULL OR parent_span_id = '' OR parent_span_id = concat('t-', trace_id)) THEN start_time END), min(start_time)) AS started FROM traces_latest WHERE {RANGE} GROUP BY trace_id) t\n\
                     GROUP BY 1 ORDER BY 1"
                ),
            ),
            (
                "dash_top_names",
                dash_top_names(&range()),
                format!(
                    "SELECT name, count(*) AS n, percentile_cont(0.5) WITHIN GROUP (ORDER BY epoch_ms(end_time) - epoch_ms(start_time)) AS p50_ms\n\
                     FROM traces_latest\n\
                     WHERE {RANGE}\n\
                     GROUP BY name ORDER BY n DESC, name LIMIT 10"
                ),
            ),
            (
                "dash_latency_by_model",
                dash_latency_by_model(&range()),
                format!(
                    "SELECT provided_model_name AS model, count(*) AS n, percentile_cont(0.5) WITHIN GROUP (ORDER BY epoch_ms(end_time) - epoch_ms(start_time)) AS p50_ms, percentile_cont(0.95) WITHIN GROUP (ORDER BY epoch_ms(end_time) - epoch_ms(start_time)) AS p95_ms, percentile_cont(0.99) WITHIN GROUP (ORDER BY epoch_ms(end_time) - epoch_ms(start_time)) AS p99_ms\n\
                     FROM traces_latest\n\
                     WHERE {RANGE} AND \"type\" = 'GENERATION' AND provided_model_name IS NOT NULL AND provided_model_name <> ''\n\
                     GROUP BY provided_model_name ORDER BY n DESC, model LIMIT 20"
                ),
            ),
            (
                "dash_errors_per_hour",
                dash_errors_per_hour(&range()),
                format!(
                    "SELECT date_trunc('hour', start_time) AS hour, count(CASE WHEN observation_level = 'ERROR' THEN 1 END) AS errors, count(CASE WHEN observation_level = 'WARNING' THEN 1 END) AS warnings\n\
                     FROM traces_latest\n\
                     WHERE {RANGE} AND observation_level IN ('ERROR', 'WARNING')\n\
                     GROUP BY 1 ORDER BY 1"
                ),
            ),
            (
                "dash_cost_by_model",
                dash_cost_by_model(&range()),
                format!(
                    "SELECT provided_model_name AS model, sum(cost_total) AS cost_provided, sum(CASE WHEN cost_total IS NULL THEN usage_input END) AS usage_input, sum(CASE WHEN cost_total IS NULL THEN usage_output END) AS usage_output\n\
                     FROM traces_latest\n\
                     WHERE {RANGE}\n\
                     GROUP BY provided_model_name"
                ),
            ),
        ]
    }

    #[test]
    fn golden_sql_per_endpoint() {
        for (label, got, want) in cases() {
            assert_eq!(got, want, "{label}");
        }
    }

    #[test]
    fn every_golden_passes_the_read_validator() {
        for (label, got, _) in cases() {
            crate::query_service::sql_policy::validate_and_scope(&got)
                .unwrap_or_else(|e| panic!("{label}: {e}\n{got}"));
        }
    }

    #[test]
    fn each_dashboard_query_scans_spans_once() {
        let r = range();
        for q in [
            dash_tiles(&r),
            dash_traces_per_hour(&r),
            dash_top_names(&r),
            dash_latency_by_model(&r),
            dash_errors_per_hour(&r),
            dash_cost_by_model(&r),
        ] {
            assert_eq!(q.matches("FROM traces_latest").count(), 1, "{q}");
            assert!(
                !q.contains("WITH "),
                "a CTE invites a second reference: {q}"
            );
        }
    }

    #[test]
    fn a_cursor_without_its_span_is_rejected_for_observations() {
        let f = ObservationFilter {
            range: range(),
            r#type: None,
            name: None,
            model: None,
            min_level: None,
            cursor: Some(cur(None)),
        };
        assert!(matches!(observations(&f), Err(UiError::BadRequest(_))));
    }

    #[test]
    fn usage_by_model_is_bounded_to_a_page() {
        let keys: Vec<String> = (0..=PAGE).map(|i| i.to_string()).collect();
        assert!(usage_by_model(&range(), Group::Trace, &keys).is_err());
        assert!(usage_by_model(&range(), Group::Trace, &[]).is_err());
        let long = vec!["k".repeat(300)];
        assert!(usage_by_model(&range(), Group::Session, &long).is_ok());
    }

    #[test]
    fn ids_are_checked_before_quoting() {
        for ok in ["a", "A-b_c:d.e", &"x".repeat(128)] {
            assert!(trace_spans(ok, &range()).is_ok(), "{ok}");
        }
        for bad in ["", "a'b", "a b", "a/b", "é", "a;b", &"x".repeat(129)] {
            assert!(trace_spans(bad, &range()).is_err(), "{bad}");
            assert!(span_payload("ok", bad, &range()).is_err(), "{bad}");
            assert!(span_payload(bad, "ok", &range()).is_err(), "{bad}");
        }
    }

    #[test]
    fn every_trace_query_dedups_and_is_time_bounded() {
        let r = range();
        let bound = sql_ts(r.from);
        let payload = span_payload("t", "s", &r).unwrap();
        for q in [
            trace_header("t", &r).unwrap(),
            trace_usage("t", &r).unwrap(),
            trace_spans("t", &r).unwrap(),
            payload.clone(),
        ] {
            crate::query_service::sql_policy::validate_and_scope(&q)
                .unwrap_or_else(|e| panic!("{e}\n{q}"));
        }
        for q in [
            trace_header("t", &r).unwrap(),
            trace_usage("t", &r).unwrap(),
            trace_spans("t", &r).unwrap(),
            payload,
        ] {
            assert!(q.contains("FROM traces_latest"), "{q}");
            assert!(q.contains(&bound), "{q}");
        }
    }
}
