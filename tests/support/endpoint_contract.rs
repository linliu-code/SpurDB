// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

// HTTP-to-Parquet contract for the worker flow.

use arrow::array::{Array, StringArray};
use axum::body::Body;
use axum::http::{header, Request, StatusCode};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use spurdb::writer::workers::{WorkerConfig, Workers};
use spurdb::writer::endpoint::{router, AppState};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;
use tower::ServiceExt;

const BASIC: &str = "Basic cGstdGVzdC0xOnNrLXRlc3QtMQ==";

const EXPORT: &str = r#"{"resourceSpans":[{
  "resource":{"attributes":[{"key":"service.name","value":{"stringValue":"travel-agent"}}]},
  "scopeSpans":[{"scope":{"name":"test-sdk","version":"1.0"},
    "spans":[{
      "traceId":"9f36cbb09e1e0d3dc63e363a6c9a5f1e",
      "spanId":"b7ad6b7169203331",
      "name":"llm-call",
      "startTimeUnixNano":"1770757802596000000",
      "endTimeUnixNano":"1770757803796000000",
      "attributes":[
        {"key":"trace.observation.type","value":{"stringValue":"generation"}},
        {"key":"user.id","value":{"stringValue":"user-42"}},
        {"key":"trace.observation.input","value":{"stringValue":"hello"}}
      ]}]}]}]}"#;

#[tokio::test]
async fn otlp_success_responses_match_request_encoding() {
    use opentelemetry_proto::tonic::collector::trace::v1::{
        ExportTraceServiceRequest, ExportTraceServiceResponse,
    };
    use opentelemetry_proto::tonic::trace::v1::{ResourceSpans, ScopeSpans, Span};
    use prost::Message;

    let protobuf = ExportTraceServiceRequest {
        resource_spans: vec![ResourceSpans {
            scope_spans: vec![ScopeSpans {
                spans: vec![Span {
                    trace_id: vec![1; 16],
                    span_id: vec![2; 8],
                    name: "standard-otlp-span".into(),
                    start_time_unix_nano: 1_770_757_802_596_000_000,
                    ..Default::default()
                }],
                ..Default::default()
            }],
            ..Default::default()
        }],
    }
    .encode_to_vec();
    for (tag, content_type, body, has_spans) in [
        (
            "json",
            Some("application/json"),
            EXPORT.as_bytes().to_vec(),
            true,
        ),
        (
            "json-empty",
            Some("application/json"),
            b"{}".to_vec(),
            false,
        ),
        (
            "protobuf",
            Some("application/x-protobuf"),
            protobuf.clone(),
            true,
        ),
        (
            "protobuf-empty",
            Some("application/x-protobuf"),
            Vec::new(),
            false,
        ),
        (
            "protobuf-alias",
            Some("Application/Protobuf; charset=utf-8"),
            protobuf.clone(),
            true,
        ),
        ("protobuf-default", None, protobuf, true),
    ] {
        let dir = tempdir(tag);
        let mut req = Request::post("/v1/traces").header(header::AUTHORIZATION, BASIC);
        if let Some(content_type) = content_type {
            req = req.header(header::CONTENT_TYPE, content_type);
        }
        let res = app(&dir)
            .oneshot(req.body(Body::from(body)).unwrap())
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK, "{tag}");
        if has_spans {
            assert!(
                table_file(&dir, "traces").exists(),
                "{tag}: ack before durability"
            );
        }
        let is_json = content_type == Some("application/json");
        assert_eq!(
            res.headers()[header::CONTENT_TYPE],
            if is_json {
                "application/json"
            } else {
                "application/x-protobuf"
            },
            "{tag}"
        );
        let body = axum::body::to_bytes(res.into_body(), 1024).await.unwrap();
        if is_json {
            assert_eq!(
                serde_json::from_slice::<serde_json::Value>(&body).unwrap(),
                serde_json::json!({})
            );
        } else {
            let response = ExportTraceServiceResponse::decode(body).unwrap();
            assert!(response.partial_success.is_none(), "{tag}");
        }
    }
}

fn tempdir(tag: &str) -> PathBuf {
    let d = PathBuf::from(env!("CARGO_TARGET_TMPDIR"))
        .join(format!("endpoint-{tag}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&d);
    d
}

fn parquet_writer(dir: &std::path::Path, config: WorkerConfig) -> Workers {
    Workers::from_url(dir.to_str().unwrap(), None, config).unwrap()
}

fn app(dir: &std::path::Path) -> axum::Router {
    app_with_body_limit(dir, Some(1024 * 1024))
}

fn app_with_body_limit(dir: &std::path::Path, body_limit: Option<usize>) -> axum::Router {
    let writer = parquet_writer(
        dir,
        WorkerConfig {
            schema_version: spurdb::common::schema::SchemaVersion::V1,
            max_delay: Duration::from_millis(20),
            max_bytes: 5 * 1024 * 1024,
            max_buffered_bytes: None,

            threads: 1,
            ..WorkerConfig::default()
        },
    );
    router(AppState {
        writer,
        max_body_bytes: body_limit,

        metrics: None,
        rate_limiter: std::sync::Arc::new(spurdb::writer::rate_limiter::RateLimiter::new(
            spurdb::writer::rate_limiter::RateLimitConfig::default(),
        )),
        admission: None,
    })
}

fn post(auth: Option<&str>, content_type: &str, body: &'static str) -> Request<Body> {
    let mut req = Request::builder()
        .method("POST")
        .uri("/v1/traces")
        .header(header::CONTENT_TYPE, content_type)
        .header(header::USER_AGENT, "test-sdk-python/1.0");
    if let Some(a) = auth {
        req = req.header(header::AUTHORIZATION, a);
    }
    req.body(Body::from(body)).unwrap()
}

#[tokio::test]
async fn otlp_http_errors_use_standard_status_messages() {
    use prost::Message;
    #[derive(PartialEq, prost::Message)]
    struct Status {
        #[prost(int32, tag = "1")]
        code: i32,
        #[prost(string, tag = "2")]
        message: String,
    }
    for (tag, ct, auth, body, limit, status, code) in [
        (
            "bad-json",
            "application/json",
            Some(BASIC),
            "{",
            1024,
            StatusCode::BAD_REQUEST,
            3,
        ),
        (
            "bad-protobuf",
            "application/x-protobuf",
            Some(BASIC),
            "bad",
            1024,
            StatusCode::BAD_REQUEST,
            3,
        ),
        (
            "media",
            "text/plain",
            Some(BASIC),
            "",
            1024,
            StatusCode::UNSUPPORTED_MEDIA_TYPE,
            3,
        ),
        (
            "too-large",
            "application/json",
            Some(BASIC),
            EXPORT,
            16,
            StatusCode::PAYLOAD_TOO_LARGE,
            8,
        ),
    ] {
        let res = app_with_body_limit(&tempdir(tag), Some(limit))
            .oneshot(post(auth, ct, body))
            .await
            .unwrap();
        assert_eq!(res.status(), status, "{tag}");
        let json = ct == "application/json";
        assert_eq!(
            res.headers()[header::CONTENT_TYPE],
            if json {
                "application/json"
            } else {
                "application/x-protobuf"
            }
        );
        let bytes = axum::body::to_bytes(res.into_body(), 4096).await.unwrap();
        let (actual_code, message) = if json {
            let value: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
            (
                value["code"].as_i64().unwrap() as i32,
                value["message"].as_str().unwrap().to_string(),
            )
        } else {
            let value = Status::decode(bytes).unwrap();
            (value.code, value.message)
        };
        assert_eq!(actual_code, code, "{tag}");
        assert!(!message.is_empty(), "{tag}");
    }
}

#[tokio::test]
async fn otlp_http_unsupported_signals_are_permanent_errors_without_reading_body() {
    for path in [
        "/v1/metrics",
        "/v1/logs",
        "/v1development/profiles",
        "/v1/profiles",
    ] {
        let res = app(&tempdir("unsupported-signals"))
            .oneshot(
                Request::post(path)
                    .header(header::AUTHORIZATION, BASIC)
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(body_then_error(Vec::new()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::NOT_IMPLEMENTED, "{path}");
        assert_eq!(res.headers()[header::CONTENT_TYPE], "application/json");
        let bytes = axum::body::to_bytes(res.into_body(), 4096).await.unwrap();
        let status: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(status["code"], 12);
        assert!(status["message"].as_str().unwrap().contains("traces"));
    }
}

#[tokio::test]
async fn otlp_http_framework_errors_are_structured() {
    for (method, path, compression, status, code) in [
        (
            "GET",
            "/v1/traces",
            None,
            StatusCode::METHOD_NOT_ALLOWED,
            12,
        ),
        (
            "POST",
            "/v1/traces",
            Some("br"),
            StatusCode::UNSUPPORTED_MEDIA_TYPE,
            3,
        ),
        (
            "POST",
            "/v1/traces",
            Some("gzip"),
            StatusCode::BAD_REQUEST,
            3,
        ),
        ("POST", "/v1/unknown", None, StatusCode::NOT_FOUND, 5),
    ] {
        let mut request = Request::builder()
            .method(method)
            .uri(path)
            .header(header::AUTHORIZATION, BASIC)
            .header(header::CONTENT_TYPE, "application/json");
        if let Some(compression) = compression {
            request = request.header(header::CONTENT_ENCODING, compression);
        }
        let response = app(&tempdir("framework-errors"))
            .oneshot(request.body(Body::from("invalid")).unwrap())
            .await
            .unwrap();
        assert_eq!(response.status(), status, "{method} {path} {compression:?}");
        assert_eq!(response.headers()[header::CONTENT_TYPE], "application/json");
        let bytes = axum::body::to_bytes(response.into_body(), 4096)
            .await
            .unwrap();
        let body: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(body["code"], code);
        assert!(!body["message"].as_str().unwrap().is_empty());
    }
}

#[tokio::test]
async fn otlp_http_bytes_have_identical_durable_rows_for_both_encodings() {
    use opentelemetry_proto::tonic::collector::trace::v1::ExportTraceServiceRequest;
    use opentelemetry_proto::tonic::common::v1::{any_value, AnyValue, KeyValue};
    use opentelemetry_proto::tonic::trace::v1::{ResourceSpans, ScopeSpans, Span};
    use prost::Message;
    let dir = tempdir("bytes-equivalence");
    let app = app(&dir);
    let request = ExportTraceServiceRequest {
        resource_spans: vec![ResourceSpans {
            scope_spans: vec![ScopeSpans {
                spans: vec![Span {
                    trace_id: vec![1; 16],
                    span_id: vec![2; 8],
                    name: "bytes".into(),
                    start_time_unix_nano: 1_770_757_802_596_000_000,
                    attributes: vec![KeyValue {
                        key: "trace.observation.input".into(),
                        value: Some(AnyValue {
                            value: Some(any_value::Value::BytesValue(b"hello".to_vec())),
                        }),
                        ..Default::default()
                    }],
                    ..Default::default()
                }],
                ..Default::default()
            }],
            ..Default::default()
        }],
    };
    let response = app
        .clone()
        .oneshot(
            Request::post("/v1/traces")
                .header(header::AUTHORIZATION, BASIC)
                .header(header::CONTENT_TYPE, "application/x-protobuf")
                .body(Body::from(request.encode_to_vec()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let mut json: serde_json::Value = serde_json::from_str(EXPORT).unwrap();
    json["resourceSpans"][0]["scopeSpans"][0]["spans"][0]["attributes"] = serde_json::json!([
        {"key":"trace.observation.input","value":{"bytesValue":"aGVsbG8="}}
    ]);
    let response = app
        .oneshot(
            Request::post("/v1/traces")
                .header(header::AUTHORIZATION, BASIC)
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(json.to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let inputs: Vec<_> = all_files(&dir)
        .iter()
        .flat_map(|path| read_col(path, "input"))
        .collect();
    assert_eq!(inputs, vec!["68656c6c6f", "68656c6c6f"]);
}

#[tokio::test]
async fn otlp_http_invalid_batches_are_rejected_before_any_span_is_written() {
    for (tag, bad_span) in [
        ("bad-id", serde_json::json!({"traceId":"bad", "spanId":"x"})),
        (
            "bad-shape",
            serde_json::json!({"traceId":"00000000000000000000000000000001", "spanId":"0000000000000001", "attributes":true}),
        ),
    ] {
        let dir = tempdir(tag);
        let mut request: serde_json::Value = serde_json::from_str(EXPORT).unwrap();
        request["resourceSpans"][0]["scopeSpans"][0]["spans"]
            .as_array_mut()
            .unwrap()
            .push(bad_span);
        let response = app(&dir)
            .oneshot(
                Request::post("/v1/traces")
                    .header(header::AUTHORIZATION, BASIC)
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(request.to_string()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        assert!(
            !dir.exists(),
            "valid spans from an invalid batch must not be submitted"
        );
    }
}

fn read_col(path: &std::path::Path, name: &str) -> Vec<String> {
    let file = std::fs::File::open(path).unwrap_or_else(|e| panic!("open {path:?}: {e}"));
    let mut r = ParquetRecordBatchReaderBuilder::try_new(file)
        .unwrap()
        .build()
        .unwrap();
    let b = r.next().expect("a batch").unwrap();
    let c = b
        .column_by_name(name)
        .unwrap_or_else(|| panic!("no column {name}"))
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    (0..c.len()).map(|i| c.value(i).to_string()).collect()
}

#[tokio::test]
async fn accepts_a_valid_export_and_writes_parquet() {
    let dir = tempdir("happy");
    let res = app(&dir)
        .oneshot(post(Some(BASIC), "application/json", EXPORT))
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::OK);

    let narrow = table_file(&dir, "traces");
    assert!(narrow.exists(), "ack returned before the file existed");
    assert_eq!(read_col(&narrow, "span_id"), vec!["b7ad6b7169203331"]);
    assert_eq!(read_col(&narrow, "type"), vec!["GENERATION"]);

    assert_eq!(
        read_col(&table_file(&dir, "traces"), "input"),
        vec!["hello"]
    );
}

#[tokio::test]
async fn any_or_no_authorization_header_is_accepted() {
    for (label, auth) in [
        ("absent", None),
        ("basic", Some("Basic cGstdGVzdC0xOndyb25n")),
        ("bearer", Some("Bearer sk-test-1")),
        ("garbage", Some("Basic !!!")),
    ] {
        let dir = tempdir(&format!("auth-{}", label));
        let res = app(&dir)
            .oneshot(post(auth, "application/json", EXPORT))
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK, "case: {label}");
        assert_eq!(
            read_col(&table_file(&dir, "traces"), "span_id"),
            vec!["b7ad6b7169203331"],
            "{label}"
        );
    }
}

#[tokio::test]
async fn rejects_unsupported_content_type() {
    let dir = tempdir("ct");
    let res = app(&dir)
        .oneshot(post(Some(BASIC), "text/plain", EXPORT))
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::UNSUPPORTED_MEDIA_TYPE);
}

#[tokio::test]
async fn rejects_malformed_body_with_sdk_attribution() {
    let dir = tempdir("malformed");
    let res = app(&dir)
        .oneshot(post(Some(BASIC), "application/json", "not json at all"))
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::BAD_REQUEST);

    let body = axum::body::to_bytes(res.into_body(), 64 * 1024)
        .await
        .unwrap();
    let text = String::from_utf8_lossy(&body);
    assert!(
        text.contains("test-sdk-python/1.0"),
        "rejection should name the SDK, got: {text}"
    );
}

/// Partial acceptance would ack data we did not store.
#[tokio::test]
async fn rejects_a_span_without_identity() {
    let dir = tempdir("noidentity");
    let res = app(&dir)
        .oneshot(post(
            Some(BASIC),
            "application/json",
            r#"{"resourceSpans":[{"scopeSpans":[{"spans":[{"name":"orphan"}]}]}]}"#,
        ))
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::BAD_REQUEST);
    assert!(!dir.exists(), "nothing written for a rejected batch");
}

#[tokio::test]
async fn empty_export_is_accepted_and_writes_nothing() {
    let dir = tempdir("empty");
    let res = app(&dir)
        .oneshot(post(
            Some(BASIC),
            "application/json",
            r#"{"resourceSpans":[]}"#,
        ))
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::OK);
    assert!(!dir.exists(), "no file for an empty export");
}

fn limited_app(dir: &std::path::Path, max_body_bytes: usize) -> axum::Router {
    router(AppState {
        writer: parquet_writer(dir, WorkerConfig::default()),
        max_body_bytes: Some(max_body_bytes),

        metrics: None,
        rate_limiter: std::sync::Arc::new(spurdb::writer::rate_limiter::RateLimiter::new(
            spurdb::writer::rate_limiter::RateLimitConfig::default(),
        )),
        admission: None,
    })
}

/// A body that yields `head`, then fails if read any further.
fn body_then_error(head: Vec<u8>) -> Body {
    Body::from_stream(futures::stream::iter([
        Ok(bytes::Bytes::from(head)),
        Err(std::io::Error::other(
            "read past the point the server should stop",
        )),
    ]))
}

#[tokio::test]
async fn a_gzip_bomb_is_cut_off_at_the_inflated_limit() {
    use std::io::Write;
    let dir = tempdir("gzip-bomb");
    // 8 MiB of zeros compresses to ~8 KiB; the cap is on inflated bytes.
    let mut gz = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::best());
    gz.write_all(&vec![0u8; 8 * 1024 * 1024]).unwrap();
    let req = Request::builder()
        .method("POST")
        .uri("/v1/traces")
        .header(header::CONTENT_TYPE, "application/json")
        .header(header::CONTENT_ENCODING, "gzip")
        .header(header::AUTHORIZATION, BASIC)
        .body(body_then_error(gz.finish().unwrap()))
        .unwrap();
    let res = limited_app(&dir, 1024 * 1024).oneshot(req).await.unwrap();
    assert_eq!(res.status(), StatusCode::PAYLOAD_TOO_LARGE);
}

#[tokio::test]
async fn an_oversized_body_is_cut_off_while_reading() {
    let dir = tempdir("toolarge");
    // 503 if the read went on past the cap.
    let body = body_then_error(EXPORT.as_bytes().to_vec());
    let req = raw_post(Some(BASIC), "application/json", false, body);
    let res = limited_app(&dir, 16).oneshot(req).await.unwrap();
    assert_eq!(res.status(), StatusCode::PAYLOAD_TOO_LARGE);
}

#[tokio::test]
async fn a_declared_oversized_body_is_refused_unread() {
    let dir = tempdir("declared-toolarge");
    let mut req = raw_post(
        Some(BASIC),
        "application/json",
        false,
        body_then_error(Vec::new()),
    );
    req.headers_mut()
        .insert(header::CONTENT_LENGTH, "17".parse().unwrap());
    let res = limited_app(&dir, 16).oneshot(req).await.unwrap();
    assert_eq!(res.status(), StatusCode::PAYLOAD_TOO_LARGE);
}

#[tokio::test]
async fn a_gzip_body_over_the_limit_only_compressed_is_accepted() {
    use std::io::Write;
    let dir = tempdir("gzip-declared");
    let mut gz = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::none());
    gz.write_all(EXPORT.as_bytes()).unwrap();
    let packed = gz.finish().unwrap();
    assert!(packed.len() > EXPORT.len());
    let mut req = raw_post(
        Some(BASIC),
        "application/json",
        true,
        Body::from(packed.clone()),
    );
    req.headers_mut()
        .insert(header::CONTENT_LENGTH, packed.len().into());
    let res = limited_app(&dir, EXPORT.len()).oneshot(req).await.unwrap();
    assert_eq!(res.status(), StatusCode::OK);
}

fn raw_post(auth: Option<&str>, content_type: &str, gzip: bool, body: Body) -> Request<Body> {
    let mut req = Request::builder()
        .method("POST")
        .uri("/v1/traces")
        .header(header::CONTENT_TYPE, content_type);
    if let Some(a) = auth {
        req = req.header(header::AUTHORIZATION, a);
    }
    if gzip {
        req = req.header(header::CONTENT_ENCODING, "gzip");
    }
    req.body(body).unwrap()
}

fn gzip(data: &[u8]) -> Vec<u8> {
    use std::io::Write;
    let mut gz = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
    gz.write_all(data).unwrap();
    gz.finish().unwrap()
}

#[tokio::test]
async fn a_body_of_exactly_the_limit_is_accepted() {
    for (cap, want) in [
        (EXPORT.len(), StatusCode::OK),
        (EXPORT.len() - 1, StatusCode::PAYLOAD_TOO_LARGE),
    ] {
        let dir = tempdir(&format!("exact-{cap}"));
        let res = limited_app(&dir, cap)
            .oneshot(post(Some(BASIC), "application/json", EXPORT))
            .await
            .unwrap();
        assert_eq!(res.status(), want, "cap {cap}");
    }
}

#[tokio::test]
async fn a_large_gzip_under_the_inflated_limit_is_accepted() {
    let dir = tempdir("gzip-under");
    // Trailing JSON whitespace: 2 MiB inflated, a few KiB on the wire.
    let body = format!("{EXPORT}{}", " ".repeat(2 * 1024 * 1024));
    let req = raw_post(
        Some(BASIC),
        "application/json",
        true,
        Body::from(gzip(body.as_bytes())),
    );
    let res = limited_app(&dir, 4 * 1024 * 1024)
        .oneshot(req)
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::OK);
}

#[tokio::test]
async fn corrupt_gzip_is_malformed() {
    let dir = tempdir("bad-gzip");
    let mut bad = gzip(EXPORT.as_bytes());
    let n = bad.len();
    bad[12..n - 8].fill(0xff);
    let req = raw_post(Some(BASIC), "application/json", true, Body::from(bad));
    let res = limited_app(&dir, 1024 * 1024).oneshot(req).await.unwrap();
    assert_eq!(res.status(), StatusCode::BAD_REQUEST);
}

/// Serves one hyper connection that the client drops after `sent`; returns the app's status.
async fn status_after_hangup(app: axum::Router, gzip: bool, full: Vec<u8>) -> StatusCode {
    use tokio::io::AsyncWriteExt;
    let (mut client, server) = tokio::io::duplex(1 << 16);
    let (tx, rx) = tokio::sync::oneshot::channel();
    let tx = std::sync::Mutex::new(Some(tx));
    let svc = hyper::service::service_fn(move |req: Request<hyper::body::Incoming>| {
        let (app, tx) = (app.clone(), tx.lock().unwrap().take());
        async move {
            let res = app.oneshot(req.map(Body::new)).await.unwrap();
            if let Some(tx) = tx {
                let _ = tx.send(res.status());
            }
            Ok::<_, std::convert::Infallible>(res)
        }
    });
    tokio::spawn(
        hyper::server::conn::http1::Builder::new()
            .serve_connection(hyper_util::rt::TokioIo::new(server), svc),
    );
    let enc = if gzip {
        "content-encoding: gzip\r\n"
    } else {
        ""
    };
    let head = format!(
        "POST /v1/traces HTTP/1.1\r\nhost: x\r\ncontent-type: application/json\r\n\
         authorization: {BASIC}\r\n{enc}content-length: {}\r\n\r\n",
        full.len()
    );
    client.write_all(head.as_bytes()).await.unwrap();
    client.write_all(&full[..full.len() / 2]).await.unwrap();
    drop(client);
    rx.await.unwrap()
}

#[tokio::test]
async fn a_client_hanging_up_mid_body_is_retryable_not_malformed() {
    for gzip_it in [false, true] {
        let dir = tempdir("hangup");
        let full = if gzip_it {
            gzip(EXPORT.as_bytes())
        } else {
            EXPORT.as_bytes().to_vec()
        };
        let status = status_after_hangup(limited_app(&dir, 1024 * 1024), gzip_it, full).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "gzip={gzip_it}");
    }
}

#[tokio::test]
async fn a_body_stream_failure_is_retryable_not_malformed() {
    let dir = tempdir("reset");
    let req = raw_post(
        Some(BASIC),
        "application/json",
        false,
        body_then_error(b"{".to_vec()),
    );
    let res = limited_app(&dir, 1024 * 1024).oneshot(req).await.unwrap();
    assert_eq!(res.status(), StatusCode::SERVICE_UNAVAILABLE);
}

#[tokio::test]
async fn an_unsupported_content_type_is_rejected_before_the_body_is_read() {
    let dir = tempdir("ct-unread");
    // A read would fail the stream and give 503, not 415.
    let req = raw_post(
        Some(BASIC),
        "text/plain",
        false,
        body_then_error(Vec::new()),
    );
    let res = limited_app(&dir, 1024 * 1024).oneshot(req).await.unwrap();
    assert_eq!(res.status(), StatusCode::UNSUPPORTED_MEDIA_TYPE);
}

#[tokio::test]
async fn health_needs_no_credentials() {
    let dir = tempdir("health");
    let res = app(&dir)
        .oneshot(
            Request::builder()
                .uri("/health")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::OK);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_exports_all_land() {
    let dir = tempdir("concurrent");
    let app = app(&dir);

    let mut handles = Vec::new();
    for i in 0..8 {
        let app = app.clone();
        let body: &'static str = Box::leak(
            EXPORT
                .replace("b7ad6b7169203331", &format!("b7ad6b71692033{i:02}"))
                .into_boxed_str(),
        );
        handles.push(tokio::spawn(async move {
            app.oneshot(post(Some(BASIC), "application/json", body))
                .await
                .unwrap()
                .status()
        }));
    }
    for h in handles {
        assert_eq!(h.await.unwrap(), StatusCode::OK);
    }

    let total: usize = all_files(&dir)
        .iter()
        .filter(|p| {
            p.file_name()
                .unwrap()
                .to_string_lossy()
                .starts_with("traces-")
        })
        .map(|p| read_col(p, "span_id").len())
        .sum();
    assert_eq!(total, 8, "all 8 exports should be durable");
}

/// Only the HTTP layer knows the body size, so a convert-only test would miss it.
#[tokio::test]
async fn event_bytes_is_populated_from_the_request_body() {
    use arrow::array::Int64Array;

    let dir = tempdir("eventbytes");
    let res = app(&dir)
        .oneshot(post(Some(BASIC), "application/json", EXPORT))
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::OK);

    let file = std::fs::File::open(table_file(&dir, "traces")).unwrap();
    let batch = ParquetRecordBatchReaderBuilder::try_new(file)
        .unwrap()
        .build()
        .unwrap()
        .next()
        .unwrap()
        .unwrap();
    let bytes = batch
        .column_by_name("event_bytes")
        .expect("event_bytes column")
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    assert_eq!(bytes.value(0), EXPORT.len() as i64);
}

use spurdb::writer::rate_limiter::{RateLimitConfig, RateLimiter};

fn all_files(dir: &std::path::Path) -> Vec<std::path::PathBuf> {
    let mut out = Vec::new();
    let mut stack = vec![dir.to_path_buf()];
    while let Some(d) = stack.pop() {
        for e in std::fs::read_dir(&d).into_iter().flatten().flatten() {
            let p = e.path();
            if p.is_dir() {
                stack.push(p)
            } else {
                out.push(p)
            }
        }
    }
    out.sort();
    out
}

fn table_file(dir: &std::path::Path, stem: &str) -> std::path::PathBuf {
    assert!(dir.exists(), "output dir exists");
    let mut found: Vec<_> = all_files(dir)
        .into_iter()
        .filter(|p| {
            p.file_name()
                .and_then(|f| f.to_str())
                .is_some_and(|f| f.starts_with(&format!("{stem}-")) && f.ends_with(".parquet"))
        })
        .collect();
    found.sort();
    assert_eq!(
        found.len(),
        1,
        "expected one {stem} file in {dir:?}, got {found:?}"
    );
    found.pop().unwrap()
}

fn app_with_limit(dir: &std::path::Path, per_second: f64, burst: f64) -> axum::Router {
    let writer = parquet_writer(
        dir,
        WorkerConfig {
            schema_version: spurdb::common::schema::SchemaVersion::V1,
            max_delay: Duration::from_millis(20),
            max_bytes: 5 * 1024 * 1024,
            max_buffered_bytes: None,

            threads: 1,
            ..WorkerConfig::default()
        },
    );
    router(AppState {
        writer,
        max_body_bytes: Some(1024 * 1024),

        metrics: None,
        rate_limiter: Arc::new(RateLimiter::new(RateLimitConfig { per_second, burst })),
        admission: None,
    })
}

#[tokio::test]
async fn over_limit_requests_get_429_with_retry_after() {
    let dir = tempdir("ratelimit");
    let app = app_with_limit(&dir, 1.0, 2.0);

    for i in 0..2 {
        let res = app
            .clone()
            .oneshot(post(Some(BASIC), "application/json", EXPORT))
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK, "request {i}");
    }

    let res = app
        .clone()
        .oneshot(post(Some(BASIC), "application/json", EXPORT))
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::TOO_MANY_REQUESTS);

    let h = res.headers();
    assert!(h.contains_key("retry-after"), "Retry-After is required");
    assert!(h.contains_key("x-ratelimit-limit"));
    assert!(h.contains_key("x-ratelimit-remaining"));
    assert_eq!(h["x-ratelimit-remaining"], "0");
    let retry: u64 = h["retry-after"].to_str().unwrap().parse().unwrap();
    assert!(
        retry >= 1,
        "Retry-After must be a positive number of seconds"
    );
    assert_eq!(h[header::CONTENT_TYPE], "application/json");
    let bytes = axum::body::to_bytes(res.into_body(), 4096).await.unwrap();
    let body: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(body["code"], 8);
}

#[tokio::test]
async fn rate_limited_requests_write_nothing() {
    let dir = tempdir("ratelimit-nowrite");
    let app = app_with_limit(&dir, 1.0, 1.0);

    app.clone()
        .oneshot(post(Some(BASIC), "application/json", EXPORT))
        .await
        .unwrap();
    let files_after_one = all_files(&dir).len();

    for _ in 0..5 {
        let res = app
            .clone()
            .oneshot(post(Some(BASIC), "application/json", EXPORT))
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::TOO_MANY_REQUESTS);
    }

    assert_eq!(
        all_files(&dir).len(),
        files_after_one,
        "denied requests must not write"
    );
}

#[tokio::test]
async fn requests_below_default_rate_limits_are_accepted() {
    let dir = tempdir("nolimiter");
    let app = app(&dir);
    for i in 0..20 {
        let res = app
            .clone()
            .oneshot(post(Some(BASIC), "application/json", EXPORT))
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK, "request {i}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_duplicate_exports_collapse() {
    let dir = tempdir("dedup-http");
    let app = app(&dir);

    let mut handles = Vec::new();
    for _ in 0..8 {
        let app = app.clone();
        handles.push(tokio::spawn(async move {
            app.oneshot(post(Some(BASIC), "application/json", EXPORT))
                .await
                .unwrap()
                .status()
        }));
    }
    for h in handles {
        assert_eq!(
            h.await.unwrap(),
            StatusCode::OK,
            "every copy is acked"
        );
    }

    // Cross-batch collapse is the storage layer's job, so this is <= 8, not 1.
    let total: usize = all_files(&dir)
        .iter()
        .filter(|p| {
            p.file_name()
                .unwrap()
                .to_string_lossy()
                .starts_with("traces-")
        })
        .map(|p| read_col(p, "span_id").len())
        .sum();
    assert!(
        total < 8,
        "duplicates should collapse within a flush, got {total} rows"
    );
    assert!(total >= 1, "at least one copy must be stored");
}

fn post_to(path: &'static str, auth: Option<&str>, body: &'static str) -> Request<Body> {
    let mut r = Request::builder()
        .method("POST")
        .uri(path)
        .header(header::CONTENT_TYPE, "application/json")
        .header(header::USER_AGENT, "test-sdk-python/1.0");
    if let Some(a) = auth {
        r = r.header(header::AUTHORIZATION, a);
    }
    r.body(Body::from(body)).unwrap()
}

#[tokio::test]
async fn the_otlp_standard_path_accepts_exports() {
    let dir = tempdir("otlp-path");
    let res = app(&dir)
        .oneshot(post_to("/v1/traces", Some(BASIC), EXPORT))
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::OK);

    assert_eq!(
        read_col(&table_file(&dir, "traces"), "span_id"),
        vec!["b7ad6b7169203331"]
    );
}

#[tokio::test]
async fn other_otlp_signals_are_not_served() {
    let dir = tempdir("otlp-signals");
    let app = app(&dir);
    for path in ["/api/public/otel/v1/traces"] {
        let res = app
            .clone()
            .oneshot(post_to(path, Some(BASIC), EXPORT))
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::NOT_FOUND, "path {path}");
    }
}

#[tokio::test(start_paused = true)]
async fn a_stalled_body_is_dropped() {
    let dir = tempdir("stalled-body");
    let req = Request::builder()
        .method("POST")
        .uri("/v1/traces")
        .header(header::CONTENT_TYPE, "application/json")
        .header(header::AUTHORIZATION, BASIC)
        .body(Body::from_stream(futures::stream::pending::<
            Result<bytes::Bytes, std::io::Error>,
        >()))
        .unwrap();
    let res = tokio::time::timeout(Duration::from_secs(120), app(&dir).oneshot(req))
        .await
        .expect("a body that never arrives must not hold the request open")
        .unwrap();
    // 503, not 400: an exporter retries it.
    assert_eq!(res.status(), StatusCode::SERVICE_UNAVAILABLE);
}

#[tokio::test(start_paused = true)]
async fn a_slow_body_that_keeps_sending_is_accepted() {
    let dir = tempdir("slow-body");
    // 4 frames 20s apart: 60s in total, never 30s idle.
    let chunks: Vec<bytes::Bytes> = EXPORT
        .as_bytes()
        .chunks(EXPORT.len().div_ceil(4))
        .map(bytes::Bytes::copy_from_slice)
        .collect();
    let stream = futures::StreamExt::then(futures::stream::iter(chunks), |c| async move {
        tokio::time::sleep(Duration::from_secs(20)).await;
        Ok::<_, std::io::Error>(c)
    });
    let req = raw_post(
        Some(BASIC),
        "application/json",
        false,
        Body::from_stream(stream),
    );
    let res = app(&dir).oneshot(req).await.unwrap();
    assert_eq!(res.status(), StatusCode::OK);
}

#[tokio::test]
async fn large_explicit_and_sdk_payloads_remain_inline() {
    for (name, input, output) in [
        (
            "explicit",
            "trace.observation.input",
            "trace.observation.output",
        ),
        ("sdk", "gen_ai.input.messages", "gen_ai.output.messages"),
    ] {
        let dir = tempdir(&format!("large-inline-{name}"));
        let app = app_with_body_limit(&dir, Some(16 * 1024 * 1024));
        let large = "z".repeat(3 * 1024 * 1024);
        let body = serde_json::json!({"resourceSpans": [{"scopeSpans": [{"spans": [{
            "traceId": "00000000000000000000000000000001", "spanId": "0000000000000001", "name": "large", "startTimeUnixNano": "1770757802596000000",
            "attributes": [
                {"key": input, "value": {"stringValue": large}},
                {"key": output, "value": {"stringValue": large}},
                {"key": "trace.observation.metadata.large", "value": {"stringValue": large}}
            ]
        }]}]}]}).to_string();
        let request = Request::builder()
            .method("POST")
            .uri("/v1/traces")
            .header(header::CONTENT_TYPE, "application/json")
            .header(header::AUTHORIZATION, BASIC)
            .body(Body::from(body))
            .unwrap();
        assert_eq!(
            app.oneshot(request).await.unwrap().status(),
            StatusCode::OK,
            "{name}"
        );
        let path = table_file(&dir, "traces");
        for field in ["input", "output"] {
            assert_eq!(
                read_col(&path, field),
                vec![large.clone()],
                "{name}: {field}"
            );
        }
        let batch = ParquetRecordBatchReaderBuilder::try_new(std::fs::File::open(&path).unwrap())
            .unwrap()
            .build()
            .unwrap()
            .next()
            .unwrap()
            .unwrap();
        let map = batch
            .column_by_name("metadata")
            .unwrap()
            .as_any()
            .downcast_ref::<arrow::array::MapArray>()
            .unwrap()
            .value(0);
        assert_eq!(
            map.column(1)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap()
                .value(0),
            large
        );
    }
}

const LINEAGE_COMPLETE: &str =
    include_str!("../fixtures/openlineage/spark_iceberg_append_complete.json");

fn post_lineage(body: String) -> Request<Body> {
    Request::builder()
        .method("POST")
        .uri("/api/v1/lineage")
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(body))
        .unwrap()
}

#[tokio::test]
async fn an_agent_started_openlineage_event_is_stored_as_a_span_in_the_agent_trace() {
    let dir = tempdir("lineage");
    let res = app(&dir)
        .oneshot(post_lineage(LINEAGE_COMPLETE.into()))
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::OK);
    let file = table_file(&dir, "traces");
    assert_eq!(read_col(&file, "trace_id"), vec!["0807b9ea03f0e4d8c54908749c9350b8"]);
    assert_eq!(read_col(&file, "parent_span_id"), vec!["1d3bb9877134f5cc"]);
    assert_eq!(read_col(&file, "type"), vec!["EVENT"]);
    assert!(read_col(&file, "output")[0].contains(r#""datasetVersion":"3003766085535232901""#));
}

#[tokio::test]
async fn an_openlineage_event_no_agent_started_is_acknowledged_and_not_stored() {
    let dir = tempdir("lineage-other");
    let event = LINEAGE_COMPLETE.replace(r#""namespace": "spurdb""#, r#""namespace": "airflow""#);
    assert_ne!(event, LINEAGE_COMPLETE);
    let res = app(&dir).oneshot(post_lineage(event)).await.unwrap();
    assert_eq!(res.status(), StatusCode::OK);
    assert!(!dir.exists(), "nothing written for an event no agent started");
}

#[tokio::test]
async fn a_malformed_openlineage_event_is_refused() {
    let dir = tempdir("lineage-bad");
    for body in ["not json", r#"{"eventType":"COMPLETE"}"#] {
        let res = app(&dir).oneshot(post_lineage(body.into())).await.unwrap();
        assert_eq!(res.status(), StatusCode::BAD_REQUEST, "{body}");
    }
    assert!(!dir.exists());
}
