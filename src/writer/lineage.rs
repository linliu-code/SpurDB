// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

//! OpenLineage run events from jobs an agent started, stored as spans in the agent's trace.
//! See docs/storage-and-data-models.md#agent-write-lineage.

use crate::writer::otlp::{AnyValue, Span};
use serde_json::Value;
use sha2::{Digest, Sha256};

/// The parent job namespace `spurdb run` sets; events without it are not an agent's.
pub const NAMESPACE: &str = "spurdb";

/// `Ok(None)` for a well-formed event that no agent started.
pub fn to_span(event: &Value) -> Result<Option<Span>, String> {
    let obj = event
        .as_object()
        .ok_or("an OpenLineage event is a JSON object")?;
    let text = |k: &str| obj.get(k).and_then(Value::as_str);
    let time = text("eventTime").ok_or("eventTime is required")?;
    let time = chrono::DateTime::parse_from_rfc3339(time)
        .map_err(|e| format!("eventTime {time:?}: {e}"))?;
    text("producer").ok_or("producer is required")?;
    text("schemaURL").ok_or("schemaURL is required")?;
    let datasets = |k: &str| match obj.get(k) {
        None | Some(Value::Null) => Ok(Value::Array(vec![])),
        Some(v @ Value::Array(_)) => Ok(v.clone()),
        Some(_) => Err(format!("{k} must be an array")),
    };
    let (inputs, outputs) = (datasets("inputs")?, datasets("outputs")?);
    // A JobEvent or DatasetEvent has no run, so nothing to attribute.
    let Some(run) = obj.get("run") else {
        return Ok(None);
    };
    let run_id = run["runId"].as_str().ok_or("run.runId is required")?;
    let job = &obj["job"];
    let (Some(job_namespace), Some(job_name)) = (job["namespace"].as_str(), job["name"].as_str())
    else {
        return Err("job.namespace and job.name are required".into());
    };
    let parent = &run["facets"]["parent"];
    // `spurdb run` sets both; root reaches the per-action runs Spark nests under its app run.
    let Some(agent) = [&parent["root"], parent]
        .into_iter()
        .find(|p| p["job"]["namespace"] == NAMESPACE)
    else {
        return Ok(None);
    };
    let trace_id = trace_id(agent["run"]["runId"].as_str().unwrap_or_default())?;
    let tool_span = agent["job"]["name"]
        .as_str()
        .unwrap_or_default()
        .to_ascii_lowercase();
    if !is_hex_id(&tool_span, 16) {
        return Err(format!(
            "a {NAMESPACE} parent job name is the tool call's span id, got {tool_span:?}"
        ));
    }
    let event_type = text("eventType").unwrap_or("OTHER");
    let nanos = time
        .timestamp_nanos_opt()
        .and_then(|n| u64::try_from(n).ok())
        .ok_or("eventTime is out of range")?;

    let mut attributes = crate::writer::otlp::Attrs::default();
    let mut put = |k: &str, v: String| {
        attributes.insert(k.into(), AnyValue::Str(v));
    };
    put("trace.observation.type", "event".into());
    put("trace.observation.input", canonical(&inputs));
    put("trace.observation.output", canonical(&outputs));
    put("openlineage.event_type", event_type.into());
    put("openlineage.run_id", run_id.into());
    put("openlineage.job.namespace", job_namespace.into());
    if let Some(p) = parent["run"]["runId"].as_str() {
        put("openlineage.parent_run_id", p.into());
    }
    // Iceberg stamps every Spark commit with this id; a reported snapshot can be a later one.
    // Only the application run `spurdb run` parented may name it: the revert trusts it.
    let app = run["facets"]["spark_applicationDetails"]["applicationId"].as_str();
    if let Some(app) = app.filter(|_| parent["job"]["namespace"] == NAMESPACE) {
        put("openlineage.spark.app_id", app.into());
    }
    let failed = matches!(event_type, "FAIL" | "ABORT");
    if failed {
        put("trace.observation.level", "ERROR".into());
    }
    Ok(Some(Span {
        trace_id,
        span_id: span_id(run_id, event_type),
        parent_span_id: tool_span,
        name: job_name.into(),
        start_time_unix_nano: nanos,
        end_time_unix_nano: nanos,
        attributes,
        status_code: failed.then_some(2),
        status_message: run["facets"]["errorMessage"]["message"]
            .as_str()
            .filter(|_| failed)
            .map(str::to_string),
        scope_name: Some("openlineage".into()),
        ..Span::default()
    }))
}

/// A run id is a UUID; `spurdb run` writes the trace id there.
fn trace_id(run_id: &str) -> Result<String, String> {
    let hex: String = run_id.chars().filter(|c| *c != '-').collect();
    if run_id.len() != 36 || !is_hex_id(&hex, 32) {
        return Err(format!(
            "a {NAMESPACE} parent run id is a trace id as a UUID, got {run_id:?}"
        ));
    }
    Ok(hex.to_ascii_lowercase())
}

fn is_hex_id(s: &str, len: usize) -> bool {
    s.len() == len && s.bytes().all(|b| b.is_ascii_hexdigit()) && s.bytes().any(|b| b != b'0')
}

/// One row per run and event type, so a replay dedups and START never hides COMPLETE.
fn span_id(run_id: &str, event_type: &str) -> String {
    let digest = Sha256::digest(format!("{run_id}/{event_type}"));
    crate::writer::otlp::hex(&digest[..8])
}

/// Sorted keys, so identical events store byte-identical text.
fn canonical(v: &Value) -> String {
    fn sort(v: &Value) -> Value {
        match v {
            Value::Object(m) => {
                let mut keys: Vec<_> = m.keys().collect();
                keys.sort();
                Value::Object(keys.into_iter().map(|k| (k.clone(), sort(&m[k]))).collect())
            }
            Value::Array(a) => Value::Array(a.iter().map(sort).collect()),
            other => other.clone(),
        }
    }
    sort(v).to_string()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::writer::otlp::AnyValue;
    use serde_json::{json, Value};

    const TRACE: &str = "0807b9ea03f0e4d8c54908749c9350b8";
    const TOOL_SPAN: &str = "1d3bb9877134f5cc";

    fn fixture(name: &str) -> Value {
        let text = match name {
            "start" => include_str!("../../tests/fixtures/openlineage/spark_app_start.json"),
            _ => {
                include_str!("../../tests/fixtures/openlineage/spark_iceberg_append_complete.json")
            }
        };
        serde_json::from_str(text).unwrap()
    }

    fn attr(span: &Span, key: &str) -> String {
        match span.attributes.get(key) {
            Some(AnyValue::Str(s)) => s.clone(),
            other => panic!("{key}: {other:?}"),
        }
    }

    #[test]
    fn an_agent_started_run_lands_in_the_agent_trace_under_its_tool_call() {
        for name in ["start", "complete"] {
            let span = to_span(&fixture(name)).unwrap().expect(name);
            assert_eq!(span.trace_id, TRACE, "{name}");
            assert_eq!(span.parent_span_id, TOOL_SPAN, "{name}");
            assert_eq!(span.span_id.len(), 16, "{name}");
            assert_eq!(attr(&span, "trace.observation.type"), "event");
        }
    }

    #[test]
    fn the_snapshot_id_survives_exactly_as_the_engine_reported_it() {
        let span = to_span(&fixture("complete")).unwrap().unwrap();
        let out: Value = serde_json::from_str(&attr(&span, "trace.observation.output")).unwrap();
        assert_eq!(
            out[0]["facets"]["version"]["datasetVersion"],
            json!("3003766085535232901")
        );
        assert_eq!(attr(&span, "openlineage.event_type"), "COMPLETE");
        assert_eq!(
            attr(&span, "openlineage.run_id"),
            "01a29cf9-d612-7138-926d-c2839c49a36e"
        );
        assert_eq!(span.name, "v_spark_iceberg_py.append_data.lake_db_orders");
        // 2026-12-22T08:59:09.245Z
        assert_eq!(span.start_time_unix_nano, 1_797_929_949_245_000_000);
    }

    #[test]
    fn a_replayed_event_keeps_its_key_and_each_event_type_gets_its_own() {
        let complete = to_span(&fixture("complete")).unwrap().unwrap();
        let again = to_span(&fixture("complete")).unwrap().unwrap();
        assert_eq!(complete.span_id, again.span_id);
        let mut running = fixture("complete");
        running["eventType"] = json!("RUNNING");
        let running = to_span(&running).unwrap().unwrap();
        assert_ne!(running.span_id, complete.span_id);
    }

    #[test]
    fn key_order_does_not_change_the_stored_json() {
        let a = to_span(&fixture("complete")).unwrap().unwrap();
        let mut reordered = fixture("complete");
        let first = reordered["outputs"][0].as_object().unwrap().clone();
        let reversed: serde_json::Map<_, _> = first.into_iter().rev().collect();
        reordered["outputs"][0] = Value::Object(reversed);
        let b = to_span(&reordered).unwrap().unwrap();
        assert_eq!(
            attr(&a, "trace.observation.output"),
            attr(&b, "trace.observation.output")
        );
    }

    #[test]
    fn an_event_no_agent_started_is_dropped() {
        let mut e = fixture("complete");
        e["run"]["facets"]["parent"]["root"]["job"]["namespace"] = json!("airflow");
        assert!(to_span(&e).unwrap().is_none());
        let mut e = fixture("complete");
        e["run"]["facets"] = json!({});
        assert!(to_span(&e).unwrap().is_none());
        let job_event = json!({"eventTime": "2026-12-22T08:59:09Z", "producer": "p",
            "schemaURL": "https://openlineage.io/spec/2-0-2/OpenLineage.json#/$defs/JobEvent",
            "job": {"namespace": "n", "name": "j"}});
        assert!(to_span(&job_event).unwrap().is_none());
    }

    #[test]
    fn a_spurdb_parent_that_does_not_name_a_trace_and_tool_call_is_refused() {
        for (path, bad) in [
            ("run", json!({"runId": "not-a-uuid"})),
            (
                "run",
                json!({"runId": "00000000-0000-0000-0000-000000000000"}),
            ),
            ("job", json!({"namespace": "spurdb", "name": "tool"})),
        ] {
            let mut e = fixture("complete");
            e["run"]["facets"]["parent"]["root"][path] = bad.clone();
            assert!(to_span(&e).is_err(), "{path} {bad}");
        }
    }

    #[test]
    fn a_malformed_event_is_refused() {
        for field in ["eventTime", "producer", "schemaURL"] {
            let mut e = fixture("complete");
            e.as_object_mut().unwrap().remove(field);
            assert!(to_span(&e).is_err(), "{field}");
        }
        for field in ["outputs", "inputs"] {
            let mut e = fixture("complete");
            e[field] = json!({});
            assert!(to_span(&e).is_err(), "{field} must be an array");
        }
        let mut e = fixture("complete");
        e["eventTime"] = json!("yesterday");
        assert!(to_span(&e).is_err());
        let mut e = fixture("complete");
        e["run"].as_object_mut().unwrap().remove("runId");
        assert!(to_span(&e).is_err());
        assert!(to_span(&json!([1, 2])).is_err());
    }

    #[test]
    fn the_spark_application_is_kept_to_find_every_commit_it_made() {
        let span = to_span(&fixture("start")).unwrap().unwrap();
        assert_eq!(
            attr(&span, "openlineage.spark.app_id"),
            "local-1797929943902"
        );
        let span = to_span(&fixture("complete")).unwrap().unwrap();
        assert!(!span.attributes.contains_key("openlineage.spark.app_id"));
    }

    #[test]
    fn ids_are_lowercased_so_the_tool_call_joins() {
        let mut e = fixture("complete");
        e["run"]["facets"]["parent"]["root"]["job"]["name"] = json!("1D3BB9877134F5CC");
        assert_eq!(to_span(&e).unwrap().unwrap().parent_span_id, TOOL_SPAN);
    }

    #[test]
    fn only_the_application_run_an_agent_started_names_its_spark_app() {
        // An action run nests under the app run, so only its root is the agent's.
        let mut e = fixture("complete");
        e["run"]["facets"]["spark_applicationDetails"] = json!({"applicationId": "etl-prod"});
        let span = to_span(&e).unwrap().unwrap();
        assert!(!span.attributes.contains_key("openlineage.spark.app_id"));
    }

    #[test]
    fn a_failed_run_is_an_error_with_its_message() {
        let mut e = fixture("complete");
        e["eventType"] = json!("FAIL");
        e["run"]["facets"]["errorMessage"] =
            json!({"message": "Table not found: db.orders", "programmingLanguage": "JAVA"});
        let span = to_span(&e).unwrap().unwrap();
        assert_eq!(attr(&span, "trace.observation.level"), "ERROR");
        assert_eq!(span.status_code, Some(2));
        assert_eq!(
            span.status_message.as_deref(),
            Some("Table not found: db.orders")
        );
    }
}
