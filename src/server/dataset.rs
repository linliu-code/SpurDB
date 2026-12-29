// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

//! `spurdb dataset add-span`: copies a stored span into a dataset as an item (design §3.2).

use arrow::array::{Array, StringArray, TimestampMicrosecondArray};
use arrow::datatypes::{DataType, TimeUnit};
use serde_json::{json, Value};

use crate::dashboard::ReadClient;

#[derive(Debug, PartialEq, Eq)]
pub(super) struct AddSpan {
    pub dataset_id: String,
    pub trace_id: String,
    pub span_id: String,
    pub item_id: Option<String>,
    pub url: String,
    pub query_url: String,
}

/// `add-span DATASET_ID TRACE_ID:SPAN_ID [--item-id ID] [--url URL] [--query-url URL]`.
pub(super) fn parse(args: &[String]) -> Result<AddSpan, String> {
    let (mut positional, mut item_id) = (Vec::new(), None);
    let mut url = "http://127.0.0.1:4318".to_string();
    let mut query_url = "http://127.0.0.1:8815".to_string();
    let mut rest = args.iter();
    while let Some(arg) = rest.next() {
        let mut value = || {
            rest.next()
                .cloned()
                .ok_or_else(|| format!("{arg} needs a value"))
        };
        match arg.as_str() {
            "--item-id" => item_id = Some(value()?),
            "--url" => url = value()?,
            "--query-url" => query_url = value()?,
            flag if flag.starts_with("--") => {
                return Err(format!(
                    "unknown dataset add-span flag {flag}; use spurdb --help"
                ))
            }
            _ => positional.push(arg.clone()),
        }
    }
    let [dataset_id, span] = positional.as_slice() else {
        return Err("dataset add-span needs DATASET_ID TRACE_ID:SPAN_ID".into());
    };
    if matches!(dataset_id.as_str(), "." | "..") {
        return Err(format!("{dataset_id} is not a dataset id"));
    }
    let (trace_id, span_id) = span
        .split_once(':')
        .filter(|(t, s)| is_hex(t, 32) && is_hex(s, 16))
        .ok_or_else(|| {
            format!("{span} is not TRACE_ID:SPAN_ID (32 and 16 hexadecimal characters)")
        })?;
    Ok(AddSpan {
        dataset_id: dataset_id.clone(),
        trace_id: trace_id.to_ascii_lowercase(),
        span_id: span_id.to_ascii_lowercase(),
        item_id,
        url,
        query_url,
    })
}

fn is_hex(id: &str, len: usize) -> bool {
    id.len() == len && id.bytes().all(|b| b.is_ascii_hexdigit())
}

/// The span's `input` and `output` columns cannot tell a string from a JSON value, so only
/// a JSON object or array is read as JSON: "4" or "null" stays the text the span stored.
fn json_of(text: &str) -> Value {
    match serde_json::from_str(text) {
        Ok(value @ (Value::Object(_) | Value::Array(_))) => value,
        _ => Value::String(text.to_string()),
    }
}

struct Span {
    input: Option<String>,
    output: Option<String>,
    written_at: String,
}

fn item(a: &AddSpan, span: &Span) -> Result<Value, String> {
    let input = span.input.as_deref().ok_or_else(|| {
        format!(
            "span {}:{} has no input; nothing was added",
            a.trace_id, a.span_id
        )
    })?;
    let mut item = json!({
        "input": json_of(input),
        "source_trace_id": a.trace_id,
        "source_span_id": a.span_id,
        "source_written_at": span.written_at,
    });
    if let Some(output) = &span.output {
        item["expected_output"] = json_of(output);
    }
    if let Some(id) = &a.item_id {
        item["item_id"] = json!(id);
    }
    Ok(json!({ "items": [item] }))
}

async fn read_span(a: &AddSpan) -> Result<Span, String> {
    let client = ReadClient::connect(&a.query_url)
        .await
        .map_err(|e| e.to_string())?;
    // The ids are validated hexadecimal, so they cannot break out of the literals.
    let sql = format!(
        "SELECT input, output, written_at FROM traces_latest \
         WHERE trace_id = '{}' AND span_id = '{}' ORDER BY written_at DESC LIMIT 1",
        a.trace_id, a.span_id
    );
    let batches = client.query(&sql).await.map_err(|e| {
        format!(
            "could not read the span from a SpurDB query service at {}: {e}; pass --query-url",
            a.query_url
        )
    })?;
    let Some(batch) = batches.iter().find(|b| b.num_rows() > 0) else {
        return Err(format!(
            "no span {}:{} in traces; nothing was added",
            a.trace_id, a.span_id
        ));
    };
    let text = |i: usize| -> Result<Option<String>, String> {
        let col =
            arrow::compute::cast(batch.column(i), &DataType::Utf8).map_err(|e| e.to_string())?;
        let col = col
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or("not text")?;
        Ok((!col.is_null(0)).then(|| col.value(0).to_string()))
    };
    let micros = arrow::compute::cast(
        batch.column(2),
        &DataType::Timestamp(TimeUnit::Microsecond, None),
    )
    .map_err(|e| e.to_string())?;
    let micros = micros
        .as_any()
        .downcast_ref::<TimestampMicrosecondArray>()
        .ok_or("written_at is not a timestamp")?
        .value(0);
    let written_at = chrono::DateTime::from_timestamp_micros(micros)
        .ok_or("written_at out of range")?
        .to_rfc3339_opts(chrono::SecondsFormat::Micros, true);
    Ok(Span {
        input: text(0)?,
        output: text(1)?,
        written_at,
    })
}

/// Reads the span, then adds it in one write; prints the item id and revision.
pub(super) async fn add_span(a: &AddSpan) -> Result<String, String> {
    let body = item(a, &read_span(a).await?)?;
    let mut endpoint = reqwest::Url::parse(&a.url).map_err(|e| format!("--url {}: {e}", a.url))?;
    endpoint
        .path_segments_mut()
        .map_err(|_| format!("--url {} cannot take a path", a.url))?
        .pop_if_empty()
        .extend(["api", "v1", "datasets", &a.dataset_id, "items"]);
    let client = reqwest::Client::new();
    let mut busy_retries = 1;
    let reply = loop {
        let response = client
            .post(endpoint.clone())
            .header(reqwest::header::CONTENT_TYPE, "application/json")
            .body(body.to_string())
            .timeout(std::time::Duration::from_secs(30))
            .send()
            .await
            .map_err(|e| {
                format!(
                    "could not reach a SpurDB writer at {}: {e}; pass --url",
                    a.url
                )
            })?;
        let status = response.status();
        let reply = response.text().await.unwrap_or_default();
        let reply: Value = serde_json::from_str(&reply).unwrap_or(Value::String(reply));
        // The add is idempotent: the same span gives the same item id and content.
        if status == reqwest::StatusCode::SERVICE_UNAVAILABLE && busy_retries > 0 {
            busy_retries -= 1;
            tokio::time::sleep(std::time::Duration::from_secs(1)).await;
            continue;
        }
        if status.is_success() {
            break reply;
        }
        let error = reply["error"]
            .as_str()
            .map_or(reply.to_string(), str::to_string);
        let hint = if status == reqwest::StatusCode::CONFLICT && a.item_id.is_none() {
            "; an item with this input already exists, pass --item-id to add the span as another item"
        } else {
            ""
        };
        return Err(format!("the writer answered {status}: {error}{hint}"));
    };
    let added = &reply["items"][0];
    Ok(format!(
        "added item {} (revision {}) to dataset {}",
        added["item_id"].as_str().unwrap_or("?"),
        added["revision"],
        a.dataset_id
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    const T: &str = "4bf92f3577b34da6a3ce929d0e0e4736";
    const S: &str = "a1b2c3d4e5f60718";

    fn args(a: &[&str]) -> Vec<String> {
        a.iter().map(|s| s.to_string()).collect()
    }

    #[test]
    fn arguments_take_one_span_and_optional_flags() {
        let span = format!("{}:{}", T.to_uppercase(), S);
        let a = parse(&args(&["d", &span, "--item-id", "x", "--url", "http://w"])).unwrap();
        assert_eq!(
            a,
            AddSpan {
                dataset_id: "d".into(),
                trace_id: T.into(),
                span_id: S.into(),
                item_id: Some("x".into()),
                url: "http://w".into(),
                query_url: "http://127.0.0.1:8815".into(),
            }
        );
        let bad_trace = format!("{}':{S}", &T[..31]);
        let short_span = format!("{T}:{}", &S[..15]);
        for bad in [
            vec!["d"],
            vec!["d", T],
            vec!["d", &bad_trace],
            vec!["d", &short_span],
            vec!["d", "x", "y"],
            vec!["d", "--url"],
            vec!["d", "--bogus", "1"],
            vec!["..", &format!("{T}:{S}")],
        ] {
            assert!(parse(&args(&bad)).is_err(), "{bad:?}");
        }
    }

    #[test]
    fn span_text_becomes_json_and_an_absent_output_is_omitted() {
        assert_eq!(json_of("hello"), json!("hello"));
        assert_eq!(json_of(r#"{"q":1}"#), json!({"q": 1}));
        assert_eq!(json_of("[1]"), json!([1]));
        for kept in ["4", "null", "12345678901234567890123", " 7 ", "\"s\""] {
            assert_eq!(json_of(kept), json!(kept), "{kept}");
        }
        let a = parse(&args(&["d", &format!("{T}:{S}")])).unwrap();
        let span = |input: Option<&str>, output: Option<&str>| Span {
            input: input.map(str::to_string),
            output: output.map(str::to_string),
            written_at: "2026-01-01T00:00:00.000001Z".into(),
        };
        let body = item(&a, &span(Some("hello"), None)).unwrap();
        assert_eq!(
            body,
            json!({ "items": [{
                "input": "hello",
                "source_trace_id": T,
                "source_span_id": S,
                "source_written_at": "2026-01-01T00:00:00.000001Z",
            }] })
        );
        let body = item(&a, &span(Some("[1]"), Some(r#"{"a":"b"}"#))).unwrap();
        assert_eq!(body["items"][0]["expected_output"], json!({"a": "b"}));
        assert!(item(&a, &span(None, Some("x"))).is_err());
    }
}
