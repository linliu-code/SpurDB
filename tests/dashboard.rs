// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

#![cfg(all(feature = "dashboard", feature = "duckdb-engine"))]

mod support;
use support::flush_and_publish;

use std::sync::Arc;
use std::time::Duration;

use iceberg::{Catalog, NamespaceIdent, TableIdent};
use spurdb::common::catalog::{ensure_namespace, memory_catalog};
use spurdb::dashboard::{self, AppState, Prices, ReadClient, UiError};
use spurdb::query_service::duckdb_engine::DuckDbEngine;
use spurdb::query_service::execution_limits::Limits;
use spurdb::query_service::flight_sql_service::ReadService;
use spurdb::query_service::sql_policy::Views;
use spurdb::writer::convert::convert;
use spurdb::writer::otlp::{AnyValue, Span};
use support::TestIcebergWriter;

const NS: &str = "spurdb";
const TABLE: &str = "traces";

fn tempdir(tag: &str) -> std::path::PathBuf {
    let d = std::path::PathBuf::from(env!("CARGO_TARGET_TMPDIR"))
        .join(format!("ui-{tag}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&d);
    std::fs::create_dir_all(&d).expect("create temp dir");
    d
}

const BASE_NS: u64 = 1_770_757_802_596_000_000;
const FROM: &str = "2026-02-10T00:00:00Z";
const TO: &str = "2026-02-11T00:00:00Z";

fn span(trace: &str, id: &str, parent: &str, start_s: u64, attrs: Vec<(&str, AnyValue)>) -> Span {
    let start = BASE_NS + start_s * 1_000_000_000;
    Span {
        trace_id: trace.into(),
        span_id: id.into(),
        parent_span_id: parent.into(),
        name: "llm-call".into(),
        start_time_unix_nano: start,
        end_time_unix_nano: start + 1_000_000_000,
        attributes: attrs.into_iter().map(|(k, v)| (k.to_string(), v)).collect(),
        resource_attributes: Arc::new(Default::default()),
        ..Default::default()
    }
}

fn s(v: &str) -> AnyValue {
    AnyValue::Str(v.into())
}

/// One flush per slice; the sink dedups only within a flush.
async fn table_of_flushes(tag: &str, flushes: &[&[Span]]) -> (TestIcebergWriter, Arc<dyn Catalog>) {
    let warehouse = format!("file://{}", tempdir(tag).display());
    let catalog = memory_catalog(&warehouse).await.expect("catalog");
    ensure_namespace(catalog.as_ref(), NS).await.expect("ns");
    let mut sink = TestIcebergWriter::new(
        Arc::clone(&catalog),
        NS,
        TABLE,
        spurdb::common::schema::SchemaVersion::V1,
        Duration::ZERO,
    )
    .await
    .expect("sink");
    let mut n = 0;
    for spans in flushes {
        let mut recs = Vec::new();
        for sp in spans.iter() {
            let c = convert(sp, 1_000 + n);
            n += 1;
            recs.push(c.record);
        }
        sink.append(&recs).expect("append");
        flush_and_publish(&mut sink).await.expect("flush");
    }
    (sink, catalog)
}

async fn serve_read_with(tag: &str, spans: &[Span]) -> String {
    serve_read_flushes(tag, &[spans]).await
}

async fn serve_read_flushes(tag: &str, flushes: &[&[Span]]) -> String {
    serve_read_priced(tag, flushes, Prices::default()).await
}

async fn serve_read_priced(tag: &str, flushes: &[&[Span]], prices: Prices) -> String {
    let (sink, catalog) = table_of_flushes(tag, flushes).await;
    std::mem::forget(sink);
    let engine = DuckDbEngine::iceberg(
        catalog,
        TableIdent::new(NamespaceIdent::new(NS.into()), TABLE.into()),
    )
    .await
    .expect("engine");
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(
                ReadService::new(Arc::new(engine), Limits::default())
                    .with_views(Views::new(&prices).expect("views"))
                    .into_server(),
            )
            .serve_with_incoming(tonic::transport::server::TcpIncoming::from(listener)),
    );
    format!("http://{addr}")
}

async fn serve_read(tag: &str) -> String {
    let spans: Vec<Span> = ["s1", "s2"]
        .into_iter()
        .map(|id| span("t1", id, "", 0, vec![]))
        .collect();
    serve_read_with(tag, &spans).await
}

fn explorer_spans() -> Vec<Span> {
    let mut out = Vec::new();
    for i in 0..60u64 {
        let trace = format!("p1trace{i:02}");
        // Groups of three share a start, so a page boundary falls inside a tie.
        let mut root = vec![];
        match i {
            0 => {
                root.push(("trace.name", s("50%_off 'x'")));
                root.push(("user.id", s("alice")));
                root.push(("session.id", s("sess-a")));
                root.push(("trace.tags", AnyValue::Array(vec![s("prod")])));
            }
            1 => root.push(("trace.name", s("50Xyoff 'x'"))),
            2 => {
                root.push(("user.id", s("bob")));
                root.push(("session.id", s("sess-a")));
            }
            _ => root.push(("trace.name", s("bulk"))),
        }
        out.push(span(&trace, "root", "", i / 3, root));
    }
    out.push(span(
        "p1trace00",
        "gen",
        "root",
        0,
        vec![
            ("trace.observation.type", s("GENERATION")),
            ("trace.observation.model.name", s("gpt-4o")),
            ("trace.observation.level", s("ERROR")),
            ("gen_ai.usage.input_tokens", AnyValue::Int(1000)),
            ("gen_ai.usage.output_tokens", AnyValue::Int(500)),
        ],
    ));
    out.push(span(
        "p1trace02",
        "costed",
        "root",
        0,
        vec![
            ("trace.observation.type", s("span")),
            ("trace.observation.model.name", s("mystery-model")),
            ("trace.observation.cost_details", s(r#"{"total":0.25}"#)),
        ],
    ));
    out.push(span("p1trace10", "extra", "root", 3, vec![]));
    for (id, start, name) in [("ra", 1, "dual-a"), ("rb", 2, "dual-b")] {
        let tags = AnyValue::Array(vec![s(&format!("from-{id}"))]);
        let attrs = vec![("trace.name", s(name)), ("trace.tags", tags)];
        out.push(span("p1dual", id, "", start, attrs));
    }
    out.push(span("p1dual", "c", "ra", 0, vec![]));
    let attrs = vec![("trace.name", s("orphan-trace"))];
    out.push(span("p1orphan", "lost", "never-written", 1, attrs));
    for (trace, root_attrs, kid_attrs) in [
        ("p1childuser", vec![], vec![("user.id", s("carol"))]),
        (
            "p1split",
            vec![("user.id", s("alice"))],
            vec![("user.id", s("bob"))],
        ),
        (
            "p1childname",
            vec![],
            vec![("trace.name", s("child-named"))],
        ),
    ] {
        out.push(span(trace, "root", "", 0, root_attrs));
        out.push(span(trace, "kid", "root", 0, kid_attrs));
    }
    out
}

async fn serve(app: axum::Router) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    format!("http://{addr}")
}

fn app_state(read: ReadClient) -> AppState {
    AppState::new(Arc::new(read), Arc::new(Prices::default()))
}

async fn stack_on(read_url: &str, tweak: impl FnOnce(&mut AppState)) -> (String, reqwest::Client) {
    let read = ReadClient::connect(read_url).await.expect("connect");
    let mut state = app_state(read);
    tweak(&mut state);
    let url = serve(dashboard::router(state)).await;
    (url, reqwest::Client::new())
}

async fn stack_with(tag: &str, tweak: impl FnOnce(&mut AppState)) -> (String, reqwest::Client) {
    stack_on(&serve_read(tag).await, tweak).await
}

async fn stack(tag: &str) -> (String, reqwest::Client) {
    stack_with(tag, |_| {}).await
}

async fn traces_resp(http: &reqwest::Client, url: &str, cookie: Option<&str>) -> reqwest::Response {
    let mut req = http.get(format!("{url}/api/traces"));
    if let Some(c) = cookie {
        req = req.header("cookie", c);
    }
    req.send().await.unwrap()
}

async fn traces(http: &reqwest::Client, url: &str, cookie: Option<&str>) -> u16 {
    traces_resp(http, url, cookie).await.status().as_u16()
}

#[tokio::test(flavor = "multi_thread")]
async fn the_api_needs_no_session() {
    let (url, http) = stack("no-cookie").await;
    assert_eq!(traces(&http, &url, None).await, 200);
    assert_eq!(traces(&http, &url, Some("spurdb_session=stale")).await, 200);
    let r = http
        .post(format!("{url}/api/session"))
        .json(&serde_json::json!({ "public_key": "pk1", "secret_key": "sk1" }))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 404, "sign-in is gone");
}

#[tokio::test(flavor = "multi_thread")]
async fn health_is_ok_on_the_metrics_router() {
    let handle = metrics_exporter_prometheus::PrometheusBuilder::new()
        .build_recorder()
        .handle();
    let url = serve(dashboard::metrics_router(handle)).await;
    let r = reqwest::get(format!("{url}/health")).await.unwrap();
    assert_eq!(r.status(), 200);
    assert_eq!(r.text().await.unwrap(), "ok");
}

fn count(b: &[arrow::record_batch::RecordBatch]) -> usize {
    b.iter().map(|b| b.num_rows()).sum()
}

#[tokio::test(flavor = "multi_thread")]
async fn the_read_client_queries_and_surfaces_a_rejected_statement() {
    let read = ReadClient::connect(&serve_read("client-scope").await)
        .await
        .unwrap();
    let sql = "SELECT span_id FROM traces";
    assert_eq!(count(&read.query(sql).await.unwrap()), 2);
    match read.query("DELETE FROM traces").await {
        Err(UiError::Invalid(msg)) => assert!(!msg.is_empty(), "spurdb-read's wording"),
        other => panic!("want Invalid, got {other:?}"),
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn an_unreachable_read_server_is_a_fixed_500() {
    let read = ReadClient::connect("http://127.0.0.1:1").await.unwrap();
    let url = serve(dashboard::router(app_state(read))).await;
    let r = traces_resp(&reqwest::Client::new(), &url, None).await;
    assert_eq!(r.status(), 500);
    assert_eq!(
        r.json::<serde_json::Value>().await.unwrap(),
        serde_json::json!({ "error": "query failed" })
    );
}

async fn explorer(tag: &str) -> (String, reqwest::Client) {
    let read = serve_read_with(tag, &explorer_spans()).await;
    let (url, http) = stack_on(&read, |_| {}).await;
    (url, http)
}

fn with_query(url: &str, path: &str, q: &[(&str, &str)]) -> url::Url {
    url::Url::parse_with_params(&format!("{url}{path}"), q).unwrap()
}

async fn list(
    http: &reqwest::Client,
    url: &str,
    path: &str,
    params: &[(&str, &str)],
) -> (u16, String) {
    let mut q = vec![("from", FROM), ("to", TO)];
    q.extend_from_slice(params);
    list_q(http, url, path, &q).await
}

async fn list_q(
    http: &reqwest::Client,
    url: &str,
    path: &str,
    q: &[(&str, &str)],
) -> (u16, String) {
    let r = http.get(with_query(url, path, q)).send().await.unwrap();
    (r.status().as_u16(), r.text().await.unwrap())
}

async fn list_ok(
    http: &reqwest::Client,
    url: &str,
    path: &str,
    params: &[(&str, &str)],
) -> serde_json::Value {
    let (status, body) = list(http, url, path, params).await;
    assert_eq!(status, 200, "{path} {params:?}: {body}");
    serde_json::from_str(&body).unwrap()
}

fn col<'a>(v: &'a serde_json::Value, name: &str) -> Vec<&'a serde_json::Value> {
    v["rows"]
        .as_array()
        .unwrap()
        .iter()
        .map(|r| &r[name])
        .collect()
}

fn strs(v: &serde_json::Value, name: &str) -> Vec<String> {
    col(v, name)
        .into_iter()
        .map(|x| x.as_str().unwrap().to_string())
        .collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn traces_page_without_gaps() {
    let (url, http) = explorer("traces-page").await;
    let first = list_ok(&http, &url, "/api/traces", &[]).await;
    assert_eq!(first["rows"].as_array().unwrap().len(), 50);
    let cursor = first["next_cursor"]
        .as_str()
        .expect("a second page")
        .to_string();
    let range = serde_json::json!({"from": "2026-02-10T00:00:00.000000Z", "to": "2026-02-11T00:00:00.000000Z"});
    assert_eq!(first["range"], range);
    let (status, body) = list_q(
        &http,
        &url,
        "/api/traces",
        &[("from", "2026-03-01T00:00:00Z"), ("cursor", &cursor)],
    )
    .await;
    assert_eq!(status, 200, "{body}");
    let second: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert_eq!(second["range"], range);
    assert_eq!(second["next_cursor"], serde_json::Value::Null);
    let mut ids = strs(&first, "trace_id");
    ids.extend(strs(&second, "trace_id"));
    assert_eq!(ids.len(), 65, "one row per trace, before any dedup");
    let mut want: Vec<String> = (0..60).map(|i| format!("p1trace{i:02}")).collect();
    want.extend(
        [
            "p1dual",
            "p1orphan",
            "p1childuser",
            "p1split",
            "p1childname",
        ]
        .map(String::from),
    );
    want.sort();
    let mut sorted = ids.clone();
    sorted.sort();
    assert_eq!(sorted, want, "65 traces, no duplicates, no gaps");
    let (last, next) = (&first["rows"][49], &second["rows"][0]);
    assert_eq!(
        (last["trace_id"].as_str(), next["trace_id"].as_str()),
        (Some("p1trace10"), Some("p1trace09"))
    );
    assert_eq!(last["start_time"], next["start_time"]);
    let row = |id: &str| {
        second["rows"]
            .as_array()
            .unwrap()
            .iter()
            .find(|r| r["trace_id"] == id)
            .unwrap()
            .clone()
    };
    let dual = row("p1dual");
    assert_eq!(
        (dual["name"].as_str(), dual["spans"].as_i64()),
        (Some("dual-b"), Some(3)),
        "the trace name is max over its spans, as Sessions and Users key traces"
    );
    assert_eq!(dual["start_time"], "2026-02-10T21:10:03.596000Z");
    assert_eq!(dual["tags"], serde_json::json!(["from-ra"]));
    let orphan = row("p1orphan");
    assert_eq!(
        (orphan["name"].as_str(), orphan["spans"].as_i64()),
        (Some("orphan-trace"), Some(1))
    );
    assert_eq!(
        &ids[..4],
        ["p1trace59", "p1trace58", "p1trace57", "p1trace56"]
    );

    let r = &first["rows"].as_array().unwrap();
    let t0 = second["rows"]
        .as_array()
        .unwrap()
        .iter()
        .find(|r| r["trace_id"] == "p1trace00")
        .unwrap();
    assert_eq!(t0["name"], "50%_off 'x'");
    assert_eq!(t0["user_id"], "alice");
    assert_eq!(t0["tags"], serde_json::json!(["prod"]));
    assert_eq!(t0["spans"], 2);
    assert_eq!(t0["level"], "ERROR");
    assert_eq!(t0["start_time"], "2026-02-10T21:10:02.596000Z");
    assert!(r.iter().all(|x| x["level"] == "DEFAULT"));
}

#[tokio::test(flavor = "multi_thread")]
async fn trace_filters_match_literally() {
    let (url, http) = explorer("traces-filter").await;
    let cases: [(&str, &str, &[&str]); 6] = [
        ("name", "50%_off 'x'", &["p1trace00"]),
        ("name", "50%_OFF", &["p1trace00"]),
        ("user_id", "bob", &["p1trace02", "p1split"]),
        ("session_id", "sess-a", &["p1trace02", "p1trace00"]),
        ("tag", "prod", &["p1trace00"]),
        ("has_error", "true", &["p1trace00"]),
    ];
    for (k, v, want) in cases {
        let body = list_ok(&http, &url, "/api/traces", &[(k, v)]).await;
        assert_eq!(strs(&body, "trace_id"), want, "{k}={v}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn trace_cost_is_estimated_or_provided() {
    let (url, http) = explorer("traces-cost").await;
    let v = list_ok(&http, &url, "/api/traces", &[("session_id", "sess-a")]).await;
    let rows = v["rows"].as_array().unwrap();
    let (t2, t0) = (&rows[0], &rows[1]);
    assert!(
        (t0["cost_total"].as_f64().unwrap() - 0.0075).abs() < 1e-12,
        "{t0}"
    );
    assert_eq!(t0["cost_estimated"], true);
    assert_eq!(t0["usage_total"], 1500.0);
    assert_eq!(t2["cost_total"], 0.25);
    assert_eq!(t2["cost_estimated"], false);
    let v = list_ok(&http, &url, "/api/traces", &[("user_id", "zed")]).await;
    assert_eq!(v["rows"], serde_json::json!([]));
}

#[tokio::test(flavor = "multi_thread")]
async fn observations_filter_by_type_level_and_model() {
    let (url, http) = explorer("observations").await;
    let v = list_ok(&http, &url, "/api/observations", &[("type", "GENERATION")]).await;
    assert_eq!(strs(&v, "span_id"), ["gen"]);
    let g = &v["rows"][0];
    assert_eq!(
        (g["trace_id"].as_str(), g["model"].as_str()),
        (Some("p1trace00"), Some("gpt-4o"))
    );
    assert_eq!(g["latency_ms"], 1000);
    assert_eq!(g["cost_estimated"], true);
    assert!((g["cost_total"].as_f64().unwrap() - 0.0075).abs() < 1e-12);
    let v = list_ok(&http, &url, "/api/observations", &[("level", "warning")]).await;
    assert_eq!(strs(&v, "span_id"), ["gen"]);
    let v = list_ok(
        &http,
        &url,
        "/api/observations",
        &[("model", "mystery-model")],
    )
    .await;
    assert_eq!(strs(&v, "span_id"), ["costed"]);
    assert_eq!(v["rows"][0]["cost_total"], 0.25);
    assert_eq!(v["rows"][0]["cost_estimated"], false);
    let first = list_ok(&http, &url, "/api/observations", &[]).await;
    let cursor = first["next_cursor"].as_str().unwrap().to_string();
    let second = list_ok(&http, &url, "/api/observations", &[("cursor", &cursor)]).await;
    let all: Vec<String> = col(&first, "trace_id")
        .into_iter()
        .zip(col(&first, "span_id"))
        .chain(
            col(&second, "trace_id")
                .into_iter()
                .zip(col(&second, "span_id")),
        )
        .map(|(t, s)| format!("{t}/{s}"))
        .collect();
    assert_eq!(all.len(), 73, "both pages, before any dedup");
    let unique: std::collections::HashSet<&String> = all.iter().collect();
    assert_eq!(unique.len(), 73, "no span listed twice");
    let (last, next) = (&first["rows"][49], &second["rows"][0]);
    assert_eq!(last["trace_id"], "p1trace10");
    assert_eq!(next["trace_id"], "p1trace10");
    assert_eq!(last["start_time"], next["start_time"]);
    assert_eq!(
        (last["span_id"].as_str(), next["span_id"].as_str()),
        (Some("root"), Some("extra"))
    );
    assert_eq!(
        list(&http, &url, "/api/observations", &[("type", "BOGUS")])
            .await
            .0,
        400
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn sessions_and_users_group() {
    let (url, http) = explorer("groups").await;
    let v = list_ok(&http, &url, "/api/sessions", &[]).await;
    assert_eq!(strs(&v, "session_id"), ["sess-a"]);
    let sa = &v["rows"][0];
    assert_eq!(sa["traces"], 2);
    assert_eq!(sa["usage_total"], 1500.0);
    assert!(
        (sa["cost_total"].as_f64().unwrap() - 0.2575).abs() < 1e-12,
        "{sa}"
    );
    assert_eq!(sa["cost_estimated"], true);
    let v = list_ok(&http, &url, "/api/sessions", &[("user_id", "bob")]).await;
    assert_eq!(strs(&v, "session_id"), ["sess-a"]);
    let v = list_ok(&http, &url, "/api/sessions", &[("user_id", "zed")]).await;
    assert_eq!(v["rows"], serde_json::json!([]));

    let v = list_ok(&http, &url, "/api/users", &[]).await;
    assert_eq!(strs(&v, "user_id"), ["carol", "bob", "alice"]);
    let alice = &v["rows"][2];
    assert_eq!(
        (alice["traces"].as_i64(), alice["sessions"].as_i64()),
        (Some(1), Some(1))
    );
    assert_eq!(alice["cost_estimated"], true);
    let v = list_ok(&http, &url, "/api/users", &[("q", "LIC")]).await;
    assert_eq!(strs(&v, "user_id"), ["alice"]);
}

fn in_service(mut sp: Span, svc: &str) -> Span {
    let mut r = spurdb::writer::otlp::Attrs::default();
    r.insert("service.name".into(), s(svc));
    sp.resource_attributes = Arc::new(r);
    sp
}

/// `mix` has a child from a second service, which a filter on the root's service must still find.
fn service_spans() -> Vec<Span> {
    let root = |t: &str, start: u64, user: &str, sess: &str| {
        span(
            t,
            "root",
            "",
            start,
            vec![("user.id", s(user)), ("session.id", s(sess))],
        )
    };
    vec![
        in_service(root("cc", 0, "u1", "sess-x"), "claude-code"),
        in_service(root("mix", 1, "u1", "sess-x"), "claude-code"),
        in_service(span("mix", "tool", "root", 1, vec![]), "tools-api"),
        in_service(root("web", 2, "u2", "sess-y"), "web-app"),
        root("bare", 3, "u3", "sess-z"),
    ]
}

fn sorted(mut v: Vec<String>) -> Vec<String> {
    v.sort();
    v
}

#[tokio::test(flavor = "multi_thread")]
async fn traces_sessions_and_users_filter_by_any_span_service() {
    let read = serve_read_with("service", &service_spans()).await;
    let (url, http) = stack_on(&read, |_| {}).await;

    let v = list_ok(&http, &url, "/api/traces", &[]).await;
    let by_id = |id: &str| {
        v["rows"]
            .as_array()
            .unwrap()
            .iter()
            .find(|r| r["trace_id"] == id)
            .unwrap()
            .clone()
    };
    assert_eq!(
        (
            by_id("cc")["service"].clone(),
            by_id("cc")["service_count"].clone()
        ),
        (serde_json::json!("claude-code"), serde_json::json!(1))
    );
    assert_eq!(by_id("mix")["service_count"], 2);
    assert_eq!(
        (
            by_id("bare")["service"].clone(),
            by_id("bare")["service_count"].clone()
        ),
        (serde_json::Value::Null, serde_json::json!(0))
    );

    for (svc, want) in [
        ("claude-code", vec!["cc", "mix"]),
        ("tools-api", vec!["mix"]),
        ("web-app", vec!["web"]),
        ("nope", vec![]),
    ] {
        let v = list_ok(&http, &url, "/api/traces", &[("service", svc)]).await;
        assert_eq!(sorted(strs(&v, "trace_id")), want, "traces service={svc}");
    }

    let v = list_ok(&http, &url, "/api/sessions", &[]).await;
    let x = v["rows"]
        .as_array()
        .unwrap()
        .iter()
        .find(|r| r["session_id"] == "sess-x")
        .unwrap();
    assert_eq!(x["service_count"], 2, "{x}");
    for (svc, want) in [
        ("claude-code", vec!["sess-x"]),
        ("tools-api", vec!["sess-x"]),
        ("web-app", vec!["sess-y"]),
        ("nope", vec![]),
    ] {
        let v = list_ok(&http, &url, "/api/sessions", &[("service", svc)]).await;
        assert_eq!(
            sorted(strs(&v, "session_id")),
            want,
            "sessions service={svc}"
        );
        if svc == "tools-api" {
            let r = &v["rows"][0];
            assert_eq!(
                (r["traces"].clone(), r["service_count"].clone()),
                (serde_json::json!(2), serde_json::json!(2)),
                "a filtered session keeps its other spans"
            );
        }
        let v = list_ok(&http, &url, "/api/users", &[("service", svc)]).await;
        let users = match svc {
            "web-app" => vec!["u2"],
            "nope" => vec![],
            _ => vec!["u1"],
        };
        assert_eq!(sorted(strs(&v, "user_id")), users, "users service={svc}");
    }
}

fn long_key_spans() -> Vec<Span> {
    (0..60u64)
        .map(|i| {
            let key = if i == 10 {
                format!("long-{}", "k".repeat(295))
            } else if i == 20 {
                "nul\0key".to_string()
            } else {
                format!("key{i:02}")
            };
            let attrs = vec![
                ("session.id", s(&key)),
                ("user.id", s(&key)),
                ("gen_ai.usage.input_tokens", AnyValue::Int(10)),
                ("trace.observation.model.name", s("gpt-4o")),
            ];
            span(&format!("lk{i:02}"), "root", "", i, attrs)
        })
        .collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_long_session_or_user_id_lists_and_pages() {
    let read = serve_read_with("long-keys", &long_key_spans()).await;
    let (url, http) = stack_on(&read, |_| {}).await;
    let long = format!("long-{}", "k".repeat(295));
    for (path, col) in [("/api/sessions", "session_id"), ("/api/users", "user_id")] {
        let first = list_ok(&http, &url, path, &[]).await;
        let keys = strs(&first, col);
        assert_eq!(keys.len(), 50, "{path}");
        assert_eq!(keys[49], long, "{path}: the long key closes page one");
        let last = &first["rows"][49];
        assert!(
            (last["cost_total"].as_f64().unwrap() - 2.5e-5).abs() < 1e-15,
            "{path}: {last}"
        );
        let nul = first["rows"]
            .as_array()
            .unwrap()
            .iter()
            .find(|r| r[col] == "nul\0key")
            .unwrap();
        assert_eq!(
            nul["cost_total"],
            serde_json::Value::Null,
            "{path}: a NUL key's cost is unknown"
        );
        assert_eq!(nul["cost_partial"], true, "{path}");
        let cursor = first["next_cursor"]
            .as_str()
            .expect("a second page")
            .to_string();
        let second = list_ok(&http, &url, path, &[("cursor", &cursor)]).await;
        let rest = strs(&second, col);
        assert_eq!(rest.len(), 10, "{path}");
        assert!(!rest.contains(&long), "{path}: paged past it");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_users_empty_session_is_not_a_session() {
    let spans = vec![
        span(
            "es1",
            "root",
            "",
            0,
            vec![("user.id", s("eve")), ("session.id", s(""))],
        ),
        span(
            "es2",
            "root",
            "",
            1,
            vec![("user.id", s("eve")), ("session.id", s("real"))],
        ),
    ];
    let read = serve_read_with("empty-session", &spans).await;
    let (url, http) = stack_on(&read, |_| {}).await;
    let v = list_ok(&http, &url, "/api/users", &[]).await;
    assert_eq!(
        (
            v["rows"][0]["traces"].as_i64(),
            v["rows"][0]["sessions"].as_i64()
        ),
        (Some(2), Some(1)),
        "{v}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_bad_range_or_cursor_is_a_400() {
    let (url, http) = explorer("bad-range").await;
    for path in [
        "/api/traces",
        "/api/observations",
        "/api/sessions",
        "/api/users",
    ] {
        for params in [
            vec![("from", TO), ("to", FROM)],
            vec![("from", "2026-01-01T00:00:00Z"), ("to", TO)],
            vec![("from", "yesterday")],
            vec![("cursor", "garbage")],
        ] {
            let mut q = params.clone();
            if !q.iter().any(|(k, _)| *k == "to") {
                q.push(("to", TO));
            }
            let r = http.get(with_query(&url, path, &q)).send().await.unwrap();
            assert_eq!(r.status(), 400, "{path} {q:?}");
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn users_and_traces_agree_on_a_traces_user() {
    let (url, http) = explorer("user-agree").await;
    assert_eq!(
        strs(&traces_of(&http, &url, "carol").await, "trace_id"),
        ["p1childuser"],
        "user only on a child"
    );
    assert_eq!(
        strs(&traces_of(&http, &url, "alice").await, "trace_id"),
        ["p1trace00"],
        "p1split is filed under bob"
    );
    let bob = traces_of(&http, &url, "bob").await;
    assert_eq!(strs(&bob, "trace_id"), ["p1trace02", "p1split"]);
    let split = bob["rows"]
        .as_array()
        .unwrap()
        .iter()
        .find(|r| r["trace_id"] == "p1split")
        .unwrap();
    assert_eq!(split["user_id"], "bob");
    let users = list_ok(&http, &url, "/api/users", &[]).await;
    assert_eq!(strs(&users, "user_id"), ["carol", "bob", "alice"]);
    for row in users["rows"].as_array().unwrap() {
        let u = row["user_id"].as_str().unwrap();
        assert_eq!(
            row["traces"].as_u64().unwrap() as usize,
            traces_of(&http, &url, u).await["rows"]
                .as_array()
                .unwrap()
                .len(),
            "{u}: Users' count equals the Traces drill-down"
        );
    }
    let named = list_ok(&http, &url, "/api/traces", &[("name", "child-named")]).await;
    assert_eq!(
        strs(&named, "trace_id"),
        ["p1childname"],
        "trace_name set on a child"
    );
}

async fn traces_of(http: &reqwest::Client, url: &str, user: &str) -> serde_json::Value {
    list_ok(http, url, "/api/traces", &[("user_id", user)]).await
}

fn detail_spans() -> Vec<Span> {
    let meta = vec![
        ("trace.name", s("detail-trace")),
        ("user.id", s("dana")),
        ("session.id", s("sess-d")),
    ];
    let llm = vec![
        ("trace.observation.type", s("GENERATION")),
        ("trace.observation.model.name", s("gpt-4o")),
        ("trace.observation.input", s("hello in")),
        ("trace.observation.output", s("hello out")),
        ("trace.observation.metadata.zeta", s("last")),
        ("trace.observation.metadata.alpha", s("first")),
        ("gen_ai.usage.input_tokens", AnyValue::Int(1000)),
        ("gen_ai.usage.output_tokens", AnyValue::Int(500)),
    ];
    vec![
        span("d1", "root", "", 0, meta),
        span("d1", "llm", "root", 1, llm),
        span("d1", "lost", "never-written", 2, vec![]),
    ]
}

async fn detail(tag: &str) -> (String, reqwest::Client) {
    let read = serve_read_with(tag, &detail_spans()).await;
    let (url, http) = stack_on(&read, |_| {}).await;
    (url, http)
}

fn hinted(path: &str) -> String {
    format!("{path}?from={FROM}&to={TO}")
}

async fn get(http: &reqwest::Client, url: &str, path: &str) -> (u16, String) {
    let r = http.get(format!("{url}{path}")).send().await.unwrap();
    (r.status().as_u16(), r.text().await.unwrap())
}

async fn get_ok(http: &reqwest::Client, url: &str, path: &str) -> serde_json::Value {
    let (status, body) = get(http, url, path).await;
    assert_eq!(status, 200, "{path}: {body}");
    serde_json::from_str(&body).unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn trace_detail_returns_the_tree_and_a_header_that_agrees_with_the_lists() {
    let (url, http) = detail("detail").await;
    let v = get_ok(&http, &url, &hinted("/api/traces/d1")).await;
    let t = &v["trace"];
    assert_eq!(t["trace_id"], "d1");
    assert_eq!(t["name"], "detail-trace");
    assert_eq!(t["user_id"], "dana");
    assert_eq!(t["session_id"], "sess-d");
    assert_eq!(
        t["spans"], 3,
        "the other project's span in d1 is not counted"
    );
    assert_eq!(t["usage_total"], 1500.0);
    assert!((t["cost"].as_f64().unwrap() - 0.0075).abs() < 1e-12, "{t}");
    assert_eq!(v["truncated"], false);
    let roots = v["spans"].as_array().unwrap();
    assert_eq!(roots.len(), 1, "{v}");
    assert_eq!(roots[0]["span_id"], "root");
    assert_eq!(roots[0]["parent_span_id"], serde_json::Value::Null);
    let kids = roots[0]["children"].as_array().unwrap();
    let ids: Vec<_> = kids
        .iter()
        .map(|k| k["span_id"].as_str().unwrap())
        .collect();
    assert_eq!(ids, ["llm", "lost"]);
    assert_eq!(kids[0]["orphan"], false);
    assert_eq!(kids[0]["cost_estimated"], true);
    assert_eq!(kids[1]["orphan"], true);
    for k in kids.iter().chain(roots) {
        assert!(k.get("input").is_none() && k.get("output").is_none(), "{k}");
    }
    let list = list_ok(&http, &url, "/api/traces", &[("user_id", "dana")]).await;
    let row = &list["rows"][0];
    assert_eq!(row["trace_id"], "d1");
    assert_eq!(row["name"], t["name"]);
    assert_eq!(row["session_id"], t["session_id"]);
    assert_eq!(row["start_time"], t["start"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn an_unknown_trace_or_span_is_a_404() {
    let (url, http) = detail("detail-tenancy").await;
    for path in [
        "/api/traces/nosuchtrace",
        "/api/spans/nosuchtrace/root",
        "/api/spans/d1/nosuchspan",
    ] {
        let (status, body) = get(&http, &url, &hinted(path)).await;
        assert_eq!(status, 404, "{path}: {body}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_span_payload_has_input_output_and_metadata() {
    let (url, http) = detail("detail-span").await;
    let v = get_ok(&http, &url, &hinted("/api/spans/d1/llm")).await;
    assert_eq!(v["input"], "hello in");
    assert_eq!(v["output"], "hello out");
    assert_eq!(
        v["metadata"],
        serde_json::json!({ "alpha": "first", "zeta": "last" })
    );
    assert!(v["attributes"].is_object(), "{v}");
    let (status, body) = get(&http, &url, &hinted("/api/spans/d1/nope")).await;
    assert_eq!(status, 404, "{body}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_bad_id_is_a_400_before_any_sql() {
    let (url, http) = detail("detail-bad-id").await;
    let long = "a".repeat(129);
    for path in [
        "/api/traces/a%27b".to_string(),
        "/api/traces/a%20b".to_string(),
        "/api/traces/a%2Fb".to_string(),
        "/api/traces/%E2%82%AC".to_string(),
        format!("/api/traces/{long}"),
        format!("/api/spans/d1/{long}"),
        "/api/spans/d1%27%20OR%201%3D1/llm".to_string(),
        "/api/spans/d1/a%3Bb".to_string(),
    ] {
        let (status, body) = get(&http, &url, &path).await;
        assert_eq!(status, 400, "{path}: {body}");
    }
    let ok = "a".repeat(128);
    assert_eq!(get(&http, &url, &format!("/api/traces/{ok}")).await.0, 404);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_trace_over_the_span_cap_is_truncated() {
    let spans: Vec<Span> = std::iter::once(span("big", "root", "", 0, vec![]))
        .chain((0..5001u64).map(|i| span("big", &format!("c{i:04}"), "root", 1, vec![])))
        .collect();
    let read = serve_read_with("detail-big", &spans).await;
    let (url, http) = stack_on(&read, |_| {}).await;
    let v = get_ok(&http, &url, &hinted("/api/traces/big")).await;
    assert_eq!(v["truncated"], true);
    assert_eq!(v["trace"]["spans"], 5002, "the header counts every span");
    let root = &v["spans"][0];
    assert_eq!(root["children"].as_array().unwrap().len(), 4999);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_deep_chain_is_served_without_recursing() {
    let parent = |i: u64| {
        if i == 0 {
            String::new()
        } else {
            format!("d{}", i - 1)
        }
    };
    let spans: Vec<Span> = (0..3000u64)
        .map(|i| span("deep", &format!("d{i}"), &parent(i), i, vec![]))
        .collect();
    let read = serve_read_with("detail-deep", &spans).await;
    let (url, http) = stack_on(&read, |_| {}).await;
    let (status, body) = get(&http, &url, &hinted("/api/traces/deep")).await;
    assert_eq!(status, 200);
    assert_eq!(body.matches("\"span_id\"").count(), 3000);
    assert!(body.contains("\"truncated\":false"));
}

async fn sized(tag: &str, trace: &str, size: u64) -> (String, reqwest::Client) {
    let spans: Vec<Span> = std::iter::once(span(trace, "root", "", 0, vec![]))
        .chain((1..size).map(|i| span(trace, &format!("c{i:04}"), "root", 1, vec![])))
        .collect();
    let read = serve_read_with(tag, &spans).await;
    let (url, http) = stack_on(&read, |_| {}).await;
    (url, http)
}

#[tokio::test(flavor = "multi_thread")]
async fn exactly_the_span_cap_is_not_truncated() {
    let (url, http) = sized("detail-cap", "cap", 5000).await;
    let v = get_ok(&http, &url, &hinted("/api/traces/cap")).await;
    assert_eq!(v["truncated"], false);
    assert_eq!(v["spans"][0]["children"].as_array().unwrap().len(), 4999);
}

fn retried_spans() -> Vec<Span> {
    let usage = |n| vec![("gen_ai.usage.input_tokens", AnyValue::Int(n))];
    let mut old = span("rt", "x", "root", 1, usage(1000));
    let mut new = span("rt", "x", "root", 1, usage(100));
    old.name = "old-name".into();
    new.name = "new-name".into();
    let with_io = |mut sp: Span, io: &str| {
        sp.attributes
            .insert("trace.observation.input".into(), s(io));
        sp.attributes
            .insert("trace.observation.model.name".into(), s("gpt-4o"));
        sp
    };
    vec![
        span("rt", "root", "", 0, vec![]),
        with_io(old, "old-in"),
        // Its own flush: the sink dedups within one.
        with_io(new, "new-in"),
    ]
}

#[tokio::test(flavor = "multi_thread")]
async fn the_newest_version_of_a_retried_span_wins_everywhere() {
    let spans = retried_spans();
    let (first, retry) = spans.split_at(2);
    let read = serve_read_flushes("detail-retry", &[first, retry]).await;
    let (url, http) = stack_on(&read, |_| {}).await;
    let v = get_ok(&http, &url, &hinted("/api/traces/rt")).await;
    assert_eq!(v["trace"]["spans"], 2, "the retry is not counted twice");
    let kids = v["spans"][0]["children"].as_array().unwrap();
    assert_eq!(kids.len(), 1, "{v}");
    assert_eq!(kids[0]["name"], "new-name");
    assert_eq!(v["trace"]["usage_total"], 100.0);
    assert!((v["trace"]["cost"].as_f64().unwrap() - 100.0 * 2.5e-6).abs() < 1e-12);
    let p = get_ok(&http, &url, &hinted("/api/spans/rt/x")).await;
    assert_eq!(p["input"], "new-in");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_range_hint_bounds_trace_detail() {
    let (url, http) = detail("detail-range").await;
    let (later_from, later_to) = ("2026-03-01T00:00:00Z", "2026-03-02T00:00:00Z");
    for path in ["/api/traces/d1", "/api/spans/d1/llm"] {
        let hit = format!("{path}?from={FROM}&to={TO}");
        assert_eq!(get(&http, &url, &hit).await.0, 200, "{hit}");
        let miss = format!("{path}?from={later_from}&to={later_to}");
        assert_eq!(get(&http, &url, &miss).await.0, 404, "{miss}");
        assert_eq!(get(&http, &url, path).await.0, 404, "{path}");
        for bad in [
            format!("from={TO}&to={FROM}"),
            "from=2026-01-01T00:00:00Z&to=2026-03-01T00:00:00Z".to_string(),
            "from=yesterday".to_string(),
            "to=1969-01-01T00:00:00Z".to_string(),
        ] {
            let (status, body) = get(&http, &url, &format!("{path}?{bad}")).await;
            assert_eq!(status, 400, "{path}?{bad}: {body}");
        }
    }
}

async fn dashboard(http: &reqwest::Client, url: &str) -> serde_json::Value {
    list_ok(http, url, "/api/dashboard", &[]).await
}

fn data<'a>(v: &'a serde_json::Value, group: &str, name: &str) -> &'a serde_json::Value {
    let it = &v[group][name];
    assert!(it.get("error").is_none(), "{group}.{name}: {v}");
    &it["data"]
}

#[tokio::test(flavor = "multi_thread")]
async fn the_dashboard_counts_traces_once() {
    let (url, http) = explorer("dash").await;
    let v = dashboard(&http, &url).await;
    assert_eq!(v["range"]["from"], "2026-02-10T00:00:00.000000Z");
    assert_eq!(v["range"]["to"], "2026-02-11T00:00:00.000000Z");
    assert_eq!(data(&v, "tiles", "traces"), 65);
    assert_eq!(data(&v, "tiles", "observations"), 73);
    assert_eq!(data(&v, "tiles", "p95_trace_duration_ms"), 1000.0);
    let pct = data(&v, "tiles", "trace_error_pct").as_f64().unwrap();
    assert!(
        (pct - 100.0 / 65.0).abs() < 1e-9,
        "one ERROR trace of 65: {pct}"
    );

    let per_hour = data(&v, "charts", "traces_per_hour").as_array().unwrap();
    let sum: i64 = per_hour.iter().map(|r| r["traces"].as_i64().unwrap()).sum();
    assert_eq!(sum, 65, "the chart agrees with the tile: {per_hour:?}");
    assert!(per_hour
        .iter()
        .all(|r| r["hour"].as_str().unwrap().ends_with(":00:00.000000Z")));

    let names = data(&v, "charts", "top_names").as_array().unwrap();
    assert_eq!(
        (names[0]["name"].as_str(), names[0]["n"].as_i64()),
        (Some("llm-call"), Some(73))
    );
    assert_eq!(names[0]["p50_ms"], 1000.0);

    let models = data(&v, "charts", "latency_by_model").as_array().unwrap();
    assert_eq!(models.len(), 1, "GENERATION only: {models:?}");
    assert_eq!(models[0]["model"], "gpt-4o");
    assert_eq!(models[0]["n"], 1);
    for p in ["p50_ms", "p95_ms", "p99_ms"] {
        assert_eq!(models[0][p], 1000.0, "{p}");
    }

    let errs = data(&v, "charts", "errors_per_hour").as_array().unwrap();
    assert_eq!(errs.len(), 1, "{errs:?}");
    assert_eq!(
        (&errs[0]["errors"], &errs[0]["warnings"]),
        (&1.into(), &0.into())
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn dashboard_cost_is_provided_plus_the_estimate() {
    let (url, http) = explorer("dash-cost").await;
    let v = dashboard(&http, &url).await;
    let (pi, po) = Prices::default().lookup("gpt-4o").unwrap();
    let want = 0.25 + 1000.0 * pi + 500.0 * po;
    let c = data(&v, "tiles", "cost");
    assert!(
        (c["cost_total"].as_f64().unwrap() - want).abs() < 1e-12,
        "{c}"
    );
    assert_eq!(
        (&c["cost_estimated"], &c["cost_partial"]),
        (&true.into(), &false.into())
    );
    let by = data(&v, "charts", "cost_by_model").as_array().unwrap();
    let get = |m: &str| {
        by.iter()
            .find(|r| r["model"] == m)
            .unwrap_or_else(|| panic!("{m}: {by:?}"))
    };
    assert!((get("gpt-4o")["cost_total"].as_f64().unwrap() - (want - 0.25)).abs() < 1e-12);
    assert_eq!(get("gpt-4o")["cost_estimated"], true);
    assert_eq!(get("mystery-model")["cost_total"], 0.25);
    assert_eq!(get("mystery-model")["cost_estimated"], false);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_range_bounds_the_dashboard() {
    let (url, http) = explorer("dash-tenancy").await;
    let later = "from=2026-03-01T00:00:00Z&to=2026-03-02T00:00:00Z";
    let (status, body) = get(&http, &url, &format!("/api/dashboard?{later}")).await;
    assert_eq!(status, 200, "{body}");
    let empty: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert_eq!(data(&empty, "tiles", "traces"), 0);
    assert_eq!(data(&empty, "tiles", "observations"), 0, "0, not null");
    assert_eq!(data(&empty, "tiles", "trace_error_pct"), 0.0, "0, not null");
    assert!(data(&empty, "charts", "top_names")
        .as_array()
        .unwrap()
        .is_empty());
    for bad in [format!("from={TO}&to={FROM}"), "from=yesterday".into()] {
        let (status, _) = get(&http, &url, &format!("/api/dashboard?{bad}")).await;
        assert_eq!(status, 400, "{bad}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn per_trace_means_one_row_per_trace_id_not_per_root() {
    let spans: Vec<Span> = vec![
        span("norm", "r", "", 0, vec![]),
        span("dual", "ra", "", 1, vec![]),
        span("dual", "rb", "t-dual", 2, vec![]),
        span("dual", "c", "ra", 0, vec![]),
        span("lost1", "x", "never-written", 1, vec![]),
        span("lost2", "y", "never-written", 1, vec![]),
    ];
    let read = serve_read_with("dash-shape", &spans).await;
    let (url, http) = stack_on(&read, |_| {}).await;
    let v = dashboard(&http, &url).await;
    assert_eq!(data(&v, "tiles", "traces"), 4);
    assert_eq!(data(&v, "tiles", "observations"), 6);
    let p95 = data(&v, "tiles", "p95_trace_duration_ms").as_f64().unwrap();
    assert!((p95 - 2700.0).abs() < 1e-6, "{p95}");
    let per_hour = data(&v, "charts", "traces_per_hour").as_array().unwrap();
    let sum: i64 = per_hour.iter().map(|r| r["traces"].as_i64().unwrap()).sum();
    assert_eq!(sum, 4, "{per_hour:?}");
    assert_eq!(data(&v, "tiles", "trace_error_pct"), 0.0);
}

#[tokio::test(flavor = "multi_thread")]
async fn unpriced_usage_makes_dashboard_cost_a_lower_bound_everywhere() {
    let cost = |c: &str| ("trace.observation.cost_details", s(c));
    let model = |m: &str| ("trace.observation.model.name", s(m));
    let tokens = || ("gen_ai.usage.input_tokens", AnyValue::Int(10));
    let spans: Vec<Span> = vec![
        span("t", "root", "", 0, vec![]),
        span("t", "a", "root", 0, vec![model("unpriced-only"), tokens()]),
        span(
            "t",
            "b",
            "root",
            0,
            vec![model("mixed"), cost(r#"{"total":0.3}"#)],
        ),
        span("t", "c", "root", 0, vec![model("mixed"), tokens()]),
    ];
    let read = serve_read_with("dash-lower-bound", &spans).await;
    let (url, http) = stack_on(&read, |_| {}).await;
    let v = dashboard(&http, &url).await;
    let t = data(&v, "tiles", "cost");
    assert_eq!(t["cost_total"], 0.3, "a value, not null: {t}");
    assert_eq!(t["cost_partial"], true);
    let by = data(&v, "charts", "cost_by_model").as_array().unwrap();
    let get = |m: &str| {
        by.iter()
            .find(|r| r["model"] == m)
            .unwrap_or_else(|| panic!("{m}: {by:?}"))
    };
    assert_eq!(
        (&get("mixed")["cost_total"], &get("mixed")["cost_partial"]),
        (&0.3.into(), &true.into())
    );
    let u = get("unpriced-only");
    assert_eq!(
        (&u["cost_total"], &u["cost_partial"]),
        (&serde_json::Value::Null, &true.into())
    );
}

/// The Playwright smoke's stack, on a fixed port, until killed.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "serves until killed; run by dashboard/e2e"]
async fn serve_for_e2e() {
    let addr = std::env::var("SPURDB_E2E_ADDR").unwrap_or_else(|_| "127.0.0.1:4173".into());
    let read = serve_read_with("e2e", &explorer_spans()).await;
    let state = app_state(ReadClient::connect(&read).await.expect("connect"));
    let listener = tokio::net::TcpListener::bind(&addr).await.expect("bind");
    // Playwright waits for this line.
    println!("spurdb-dashboard e2e: http://{addr} from={FROM} to={TO}");
    axum::serve(listener, dashboard::router(state))
        .await
        .unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_group_sums_trace_durations_and_bounds_a_partly_priced_cost() {
    let gen = |trace: &str, model: &str, start| {
        let attrs = vec![
            ("trace.observation.type", s("GENERATION")),
            ("trace.observation.model.name", s(model)),
            ("gen_ai.usage.input_tokens", AnyValue::Int(1000)),
        ];
        span(trace, "gen", "root", start, attrs)
    };
    let root = |trace: &str, start| {
        let attrs = vec![("user.id", s("dana")), ("session.id", s("sess-d"))];
        span(trace, "root", "", start, attrs)
    };
    let first = span("da", "a", "root", 0, vec![]);
    let spans = [
        root("da", 0),
        first.clone(),
        gen("da", "gpt-4o", 0),
        root("db", 100),
        gen("db", "mystery-model", 100),
    ];
    let retry = [first.clone()];
    let read = serve_read_flushes("group-bound", &[&spans, &retry]).await;
    let (url, http) = stack_on(&read, |_| {}).await;
    for (path, col) in [("/api/sessions", "session_id"), ("/api/users", "user_id")] {
        let v = list_ok(&http, &url, path, &[]).await;
        assert_eq!(v["rows"].as_array().unwrap().len(), 1, "{path}: {v}");
        let r = &v["rows"][0];
        assert!(r[col].is_string(), "{path}");
        assert_eq!(
            r["duration_ms"], 2000.0,
            "{path}: summed, not the 101 s range"
        );
        assert_eq!(r["cost_partial"], true, "{path}: {r}");
        assert_eq!(r["cost_estimated"], true, "{path}: {r}");
        assert!(
            (r["cost_total"].as_f64().unwrap() - 2.5e-3).abs() < 1e-12,
            "{path}: {r}"
        );
    }
}

fn dur_trace(trace: &str, user: &str, sess: &str, at: u64, model: &str) -> Vec<Span> {
    let gen = vec![
        ("trace.observation.type", s("GENERATION")),
        ("trace.observation.model.name", s(model)),
        ("gen_ai.usage.input_tokens", AnyValue::Int(1000)),
    ];
    let root = vec![("user.id", s(user)), ("session.id", s(sess))];
    vec![
        span(trace, "root", "", at, root),
        span(trace, "gen", "root", at + 2, gen),
    ]
}

#[tokio::test(flavor = "multi_thread")]
async fn group_duration_and_cost_survive_filters_and_paging() {
    let mut spans = Vec::new();
    spans.extend(dur_trace("ta1", "alice", "sess-a", 0, "gpt-4o"));
    spans.extend(dur_trace("ta2", "alice", "sess-a", 100, "mystery-model"));
    spans.extend(dur_trace("tb1", "bob", "sess-b", 200, "gpt-4o"));
    spans.extend(dur_trace("ta3", "bob", "sess-a", 50, "gpt-4o"));
    spans.extend(dur_trace("tc1", "alice", "sess-c", 300, "gpt-4o"));
    let read = serve_read_with("group-filters", &spans).await;
    let (url, http) = stack_on(&read, |_| {}).await;
    let priced = 2.5e-3;
    #[allow(clippy::type_complexity)]
    let cases: Vec<(&str, Vec<(&str, &str)>, &str, Vec<(&str, f64, f64, bool)>)> = vec![
        (
            "/api/sessions",
            vec![("q", "sess-a")],
            "session_id",
            vec![("sess-a", 9000.0, 2.0 * priced, true)],
        ),
        (
            "/api/users",
            vec![("q", "ali")],
            "user_id",
            vec![("alice", 9000.0, 2.0 * priced, true)],
        ),
        (
            "/api/users",
            vec![("user_id", "bob")],
            "user_id",
            vec![("bob", 6000.0, 2.0 * priced, false)],
        ),
        (
            "/api/sessions",
            vec![("user_id", "alice")],
            "session_id",
            vec![
                ("sess-c", 3000.0, priced, false),
                ("sess-a", 9000.0, 2.0 * priced, true),
            ],
        ),
    ];
    for (path, params, col, want) in cases {
        let v = list_ok(&http, &url, path, &params).await;
        let rows = v["rows"].as_array().unwrap();
        assert_eq!(rows.len(), want.len(), "{path} {params:?}: {v}");
        for (r, (key, dur, cost, partial)) in rows.iter().zip(want) {
            let ctx = format!("{path} {params:?}: {r}");
            assert_eq!(r[col], key, "{ctx}");
            assert_eq!(r["duration_ms"], dur, "{ctx}");
            assert!(
                (r["cost_total"].as_f64().unwrap() - cost).abs() < 1e-12,
                "{ctx}"
            );
            assert_eq!(r["cost_partial"], partial, "{ctx}");
        }
    }
    let v = list_ok(&http, &url, "/api/sessions", &[("user_id", "alice")]).await;
    let a = v["rows"]
        .as_array()
        .unwrap()
        .iter()
        .find(|r| r["session_id"] == "sess-a")
        .unwrap();
    assert_eq!(
        a["traces"], 3,
        "HAVING keeps bob's trace in alice's session: {a}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_second_page_keeps_its_summed_duration_and_cost() {
    let mut spans = Vec::new();
    spans.extend(dur_trace("old1", "u", "sc-old", 0, "gpt-4o"));
    spans.extend(dur_trace("old2", "u", "sc-old", 10, "gpt-4o"));
    for i in 0..50 {
        spans.extend(dur_trace(
            &format!("n{i}"),
            "u",
            &format!("sc{i:02}"),
            100 + 10 * i,
            "gpt-4o",
        ));
    }
    let read = serve_read_with("group-page2", &spans).await;
    let (url, http) = stack_on(&read, |_| {}).await;
    let first = list_ok(&http, &url, "/api/sessions", &[]).await;
    assert_eq!(first["rows"].as_array().unwrap().len(), 50);
    let cursor = first["next_cursor"]
        .as_str()
        .expect("a second page")
        .to_string();
    let second = list_ok(&http, &url, "/api/sessions", &[("cursor", &cursor)]).await;
    let rows = second["rows"].as_array().unwrap();
    assert_eq!(rows.len(), 1, "{second}");
    let r = &rows[0];
    assert_eq!(r["session_id"], "sc-old");
    assert_eq!(r["duration_ms"], 6000.0, "{r}");
    assert!(
        (r["cost_total"].as_f64().unwrap() - 5e-3).abs() < 1e-12,
        "{r}"
    );
    assert_eq!(r["cost_partial"], false);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_trace_list_row_with_unpriced_usage_is_a_lower_bound() {
    let mut spans = dur_trace("tm", "u", "s", 0, "gpt-4o");
    spans.push(span(
        "tm",
        "gen2",
        "root",
        1,
        vec![
            ("trace.observation.type", s("GENERATION")),
            ("trace.observation.model.name", s("mystery-model")),
            ("gen_ai.usage.input_tokens", AnyValue::Int(1000)),
        ],
    ));
    let read = serve_read_with("trace-bound", &spans).await;
    let (url, http) = stack_on(&read, |_| {}).await;
    let v = list_ok(&http, &url, "/api/traces", &[]).await;
    let r = &v["rows"][0];
    assert_eq!(r["cost_partial"], true, "{r}");
    assert_eq!(r["cost_estimated"], true, "{r}");
    assert!(
        (r["cost_total"].as_f64().unwrap() - 2.5e-3).abs() < 1e-12,
        "{r}"
    );
    let (from, to) = (
        v["range"]["from"].as_str().unwrap(),
        v["range"]["to"].as_str().unwrap(),
    );
    let d = get_ok(&http, &url, &format!("/api/traces/tm?from={from}&to={to}")).await;
    let t = &d["trace"];
    assert_eq!(t["cost_partial"], true, "{t}");
    assert_eq!(t["cost_estimated"], true, "{t}");
    assert!((t["cost"].as_f64().unwrap() - 2.5e-3).abs() < 1e-12, "{t}");
}

fn named(mut sp: Span, name: &str) -> Span {
    sp.name = name.into();
    sp
}

fn gen(trace: &str, id: &str, start_s: u64, model: &str, usage: &str) -> Span {
    let attrs = vec![
        ("trace.observation.type", s("GENERATION")),
        ("trace.observation.model.name", s(model)),
        ("trace.observation.usage_details", s(usage)),
    ];
    named(
        span(trace, id, "root", start_s, attrs),
        "claude_code.llm_request",
    )
}

fn who(user: &str, session: &str) -> Vec<(&'static str, AnyValue)> {
    vec![("user.id", s(user)), ("session.id", s(session))]
}

fn with(mut sp: Span, attrs: Vec<(&str, AnyValue)>) -> Span {
    for (k, v) in attrs {
        sp.attributes.insert(k.to_string(), v);
    }
    sp
}

/// Claude Code-shaped traces: `claude_code.interaction` roots, written parentless (so `t-<trace_id>`).
fn view_spans() -> Vec<Span> {
    let root = |t: &str, start: u64, attrs| {
        named(span(t, "root", "", start, attrs), "claude_code.interaction")
    };
    let tool = |t: &str, id: &str, tool: &str| {
        let attrs = vec![
            ("trace.observation.type", s("TOOL")),
            ("gen_ai.tool.name", s(tool)),
        ];
        named(span(t, id, "root", 3, attrs), "claude_code.tool")
    };
    let exec = |t: &str, id: &str, parent: &str, level: Option<&str>| {
        let mut attrs = vec![("trace.observation.type", s("TOOL"))];
        if let Some(l) = level {
            attrs.push(("trace.observation.level", s(l)));
        }
        named(span(t, id, parent, 4, attrs), "claude_code.tool.execution")
    };
    let u = |i: u64, o: u64| format!(r#"{{"input":{i},"output":{o}}}"#);
    vec![
        // The root has no user or session; a later child does, so every row inherits it.
        root("vt-main", 0, vec![]),
        with(
            gen(
                "vt-main",
                "g1",
                1,
                "gpt-4o-mini-2024-07-18",
                r#"{"input":1000,"output":200,"cache_read.input":50,"cache_write.input":7}"#,
            ),
            who("alice", "sess-1"),
        ),
        gen(
            "vt-main",
            "g2",
            2,
            "global.anthropic.claude-fable-5-2",
            &u(100, 10),
        ),
        gen("vt-main", "g3", 2, "claude-fable-5-2-20270101", &u(30, 3)),
        gen("vt-main", "g4", 2, "mystery-1", &u(5, 5)),
        with(
            gen("vt-main", "g5", 2, "gpt-4o", &u(9, 9)),
            vec![("trace.observation.cost_details", s(r#"{"total":0.25}"#))],
        ),
        tool("vt-main", "bash", "Bash"),
        exec("vt-main", "bash-x", "bash", Some("ERROR")),
        // A child with no user or session inherits the root's.
        root("vt-noerr", 0, who("bob", "sess-2")),
        tool("vt-noerr", "read", "Read"),
        exec("vt-noerr", "read-x", "read", None),
        gen("vt-noerr", "g1", 1, "anthropic.claude-opus-5-5", &u(10, 1)),
        gen("vt-noerr", "g2", 1, "claude-fable-5-2", &u(20, 2)),
        // No root: the earliest span has no user or session.
        named(
            span("vt-noroot", "a", "never-written", 0, vec![]),
            "claude_code.llm_request",
        ),
        with(
            named(
                span("vt-noroot", "b", "never-written", 1, vec![]),
                "claude_code.tool",
            ),
            who("carol", "sess-3"),
        ),
        // Two roots: the earliest one keys the trace.
        root("vt-tworoots", 0, who("dave", "sess-4a")),
        named(
            span("vt-tworoots", "root2", "", 1, who("dave", "sess-4b")),
            "claude_code.interaction",
        ),
        // Usage that carries a provided cost is never priced, so the turn is not estimated.
        root("vt-provided", 0, who("fay", "sess-6")),
        with(
            gen("vt-provided", "paid", 1, "gpt-4o", &u(70, 7)),
            vec![("trace.observation.cost_details", s(r#"{"total":0.5}"#))],
        ),
        // A subagent's span carries its own session; the trace counts toward the root's.
        root("vt-twosess", 0, who("erin", "sess-5")),
        with(
            gen("vt-twosess", "sub", 1, "gpt-4o", &u(40, 4)),
            who("erin", "sess-5-sub"),
        ),
    ]
}

async fn sql_rows(read: &ReadClient, sql: &str) -> Vec<serde_json::Map<String, serde_json::Value>> {
    let batches = read
        .query(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e:?}"));
    dashboard::json::rows(&batches)
}

fn by<'a>(
    rows: &'a [serde_json::Map<String, serde_json::Value>],
    keys: &[&str],
) -> std::collections::BTreeMap<String, &'a serde_json::Map<String, serde_json::Value>> {
    rows.iter()
        .map(|r| {
            let k: Vec<&str> = keys
                .iter()
                .map(|c| r[*c].as_str().unwrap_or("<null>"))
                .collect();
            (k.join("/"), r)
        })
        .collect()
}

fn close(a: &serde_json::Value, b: &serde_json::Value) -> bool {
    match (a.as_f64(), b.as_f64()) {
        (Some(x), Some(y)) => (x - y).abs() <= 1e-12 * x.abs().max(y.abs()),
        _ => a == b,
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn sql_views_answer_cost_and_shape_questions_like_the_dashboard() {
    let read_url = serve_read_with("views", &view_spans()).await;
    let read = ReadClient::connect(&read_url).await.unwrap();
    let (url, http) = stack_on(&read_url, |_| {}).await;

    // HT-4 precondition: roots are stored with a minted parent, never NULL.
    let raw = sql_rows(
        &read,
        "SELECT parent_span_id FROM traces WHERE trace_id = 'vt-main' AND span_id = 'root'",
    )
    .await;
    assert_eq!(raw[0]["parent_span_id"], "t-vt-main");
    let nulls = sql_rows(
        &read,
        "SELECT count(*) AS n FROM traces WHERE parent_span_id IS NULL",
    )
    .await;
    assert_eq!(nulls[0]["n"], 0);

    // llm_calls: typed tokens, and cost equal per span to /api/observations.
    let calls = sql_rows(&read, "SELECT * FROM llm_calls").await;
    let calls = by(&calls, &["trace_id", "span_id"]);
    let g1 = calls["vt-main/g1"];
    for (c, want) in [
        ("model", serde_json::json!("gpt-4o-mini-2024-07-18")),
        ("input_tokens", 1000.0.into()),
        ("output_tokens", 200.0.into()),
        ("cache_read_tokens", 50.0.into()),
        ("cache_write_tokens", 7.0.into()),
        ("user_id", "alice".into()),
        ("session_id", "sess-1".into()),
    ] {
        assert_eq!(g1[c], want, "{c}: {g1:?}");
    }
    assert_eq!(
        calls["vt-main/g2"]["user_id"], "alice",
        "inherited from a later child"
    );
    assert_eq!(calls["vt-noerr/g1"]["user_id"], "bob");
    assert_eq!(calls["vt-noerr/g1"]["session_id"], "sess-2");
    assert_eq!(
        calls["vt-twosess/sub"]["session_id"], "sess-5-sub",
        "a row keeps its own session"
    );
    // serde_json's default parser can be 1 ulp off, so exactness is checked on the API's text.
    let (_, obs_text) = list(&http, &url, "/api/observations", &[("type", "GENERATION")]).await;
    let obs: serde_json::Value = serde_json::from_str(&obs_text).unwrap();
    let obs_rows: Vec<_> = obs["rows"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v.as_object().unwrap().clone())
        .collect();
    let obs = by(&obs_rows, &["trace_id", "span_id"]);
    assert_eq!(
        obs.keys().collect::<Vec<_>>(),
        calls.keys().collect::<Vec<_>>()
    );
    for (k, o) in &obs {
        assert!(close(&calls[k]["cost"], &o["cost_total"]), "{k}");
        let exact = format!("\"cost_total\":{}", calls[k]["cost"]);
        assert!(obs_text.contains(&exact), "{k}: {exact} not in {obs_text}");
        assert_eq!(calls[k]["cost_estimated"], o["cost_estimated"], "{k}");
    }
    assert_eq!(
        calls["vt-main/g4"]["cost"],
        serde_json::Value::Null,
        "unpriced"
    );
    assert_eq!(calls["vt-main/g5"]["cost"], 0.25);
    assert_eq!(calls["vt-main/g5"]["cost_estimated"], false);

    // turns: interaction-rooted traces only, cost equal per trace to /api/traces.
    let turns = sql_rows(&read, "SELECT * FROM turns").await;
    let turns = by(&turns, &["trace_id"]);
    assert_eq!(
        turns.keys().map(String::as_str).collect::<Vec<_>>(),
        [
            "vt-main",
            "vt-noerr",
            "vt-provided",
            "vt-tworoots",
            "vt-twosess"
        ]
    );
    assert_eq!(turns["vt-main"]["user_id"], "alice");
    assert_eq!(turns["vt-tworoots"]["session_id"], "sess-4a");
    assert_eq!(turns["vt-twosess"]["session_id"], "sess-5");
    let api = list_ok(&http, &url, "/api/traces", &[]).await;
    let api_rows: Vec<_> = api["rows"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v.as_object().unwrap().clone())
        .collect();
    let api = by(&api_rows, &["trace_id"]);
    for (k, t) in &turns {
        let a = api[k];
        assert!(close(&t["cost"], &a["cost_total"]), "{k}: {t:?} vs {a:?}");
        assert_eq!(t["cost_estimated"], a["cost_estimated"], "{k}");
        assert_eq!(t["cost_partial"], a["cost_partial"], "{k}");
    }
    assert_eq!(
        turns["vt-main"]["cost_estimated"], true,
        "provided plus priced"
    );
    assert_eq!(turns["vt-main"]["cost_partial"], true, "mystery-1");
    assert_eq!(turns["vt-provided"]["cost"], 0.5);
    assert_eq!(turns["vt-provided"]["cost_estimated"], false);

    // tool_calls: an error on the execution child marks its tool failed; no error is false, not NULL.
    let tools = sql_rows(&read, "SELECT * FROM tool_calls").await;
    let tools = by(&tools, &["trace_id", "span_id"]);
    assert_eq!(
        tools.keys().map(String::as_str).collect::<Vec<_>>(),
        ["vt-main/bash", "vt-noerr/read"]
    );
    assert_eq!(tools["vt-main/bash"]["tool_name"], "Bash");
    assert_eq!(tools["vt-main/bash"]["failed"], true);
    assert_eq!(tools["vt-noerr/read"]["failed"], false);
    assert_eq!(
        tools["vt-noerr/read"]["user_id"], "bob",
        "inherited from the root"
    );
    assert_eq!(tools["vt-noerr/read"]["session_id"], "sess-2");

    // errors: every ERROR span, with inherited user.
    let errors = sql_rows(&read, "SELECT * FROM errors").await;
    let errors = by(&errors, &["trace_id", "span_id"]);
    assert_eq!(
        errors.keys().map(String::as_str).collect::<Vec<_>>(),
        ["vt-main/bash-x"]
    );
    assert_eq!(errors["vt-main/bash-x"]["user_id"], "alice");

    // sessions: keyed by the trace's session, over every trace, rooted or not.
    let sessions = sql_rows(&read, "SELECT * FROM sessions").await;
    let sessions = by(&sessions, &["session_id"]);
    assert_eq!(
        sessions.keys().map(String::as_str).collect::<Vec<_>>(),
        ["sess-1", "sess-2", "sess-3", "sess-4a", "sess-5", "sess-6"]
    );
    assert_eq!(
        sessions["sess-3"]["user_id"], "carol",
        "no-root trace, earliest span empty"
    );
    assert_eq!(sessions["sess-5"]["traces"], 1);
    assert!(close(
        &sessions["sess-1"]["cost"],
        &turns["vt-main"]["cost"]
    ));

    // Everything above runs over Iceberg, which a CTE in a view body would break; EXPLAIN too.
    for v in ["llm_calls", "tool_calls", "errors", "sessions", "turns"] {
        read.query(&format!("EXPLAIN SELECT * FROM {v}"))
            .await
            .unwrap_or_else(|e| panic!("{v}: {e:?}"));
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn views_use_the_loaded_price_list_and_explain_survives_a_slash_in_a_pattern() {
    let dir = tempdir("views-prices");
    let path = dir.join("prices.toml");
    std::fs::write(
        &path,
        "version = \"t\"\n[[model]]\nmatch = \"acme/model*\"\ninput_per_token = 2.0\noutput_per_token = 3.0\n",
    )
    .unwrap();
    let prices = Prices::load(Some(&path)).unwrap();
    let spans = [
        named(span("vp", "root", "", 0, vec![]), "claude_code.interaction"),
        gen("vp", "g", 1, "ACME/model-7", r#"{"input":10,"output":1}"#),
        gen("vp", "d", 1, "gpt-4o", r#"{"input":10,"output":1}"#),
    ];
    let read_url = serve_read_priced("views-prices", &[&spans], prices).await;
    let read = ReadClient::connect(&read_url).await.unwrap();
    let calls = sql_rows(
        &read,
        "SELECT span_id, cost FROM llm_calls ORDER BY span_id",
    )
    .await;
    assert_eq!(
        calls[0]["cost"],
        serde_json::Value::Null,
        "the embedded list is replaced"
    );
    assert_eq!(calls[1]["cost"], 23.0);
    for v in ["llm_calls", "turns", "sessions"] {
        // A plan need not print the price arms; redact's own test covers a slash in one.
        read.query(&format!("EXPLAIN SELECT * FROM {v}"))
            .await
            .unwrap_or_else(|e| panic!("{v}: {e:?}"));
    }
}

fn lineage_span(event: serde_json::Value) -> Span {
    spurdb::writer::lineage::to_span(&event)
        .unwrap()
        .expect("an agent's event")
}

fn lineage_events() -> Vec<Span> {
    let fixture = |name: &str| -> serde_json::Value {
        let text = std::fs::read_to_string(format!(
            "{}/tests/fixtures/openlineage/{name}.json",
            env!("CARGO_MANIFEST_DIR")
        ))
        .unwrap();
        serde_json::from_str(&text).unwrap()
    };
    let first = fixture("spark_iceberg_append_complete");
    let mut second = first.clone();
    second["run"]["runId"] = "01a29cf9-e000-7000-8000-000000000002".into();
    second["eventTime"] = "2026-12-22T08:59:12.000Z".into();
    second["outputs"][0]["facets"]["version"]["datasetVersion"] = "5214825384741882794".into();
    let mut running = first.clone();
    running["eventType"] = "RUNNING".into();
    running["outputs"][0]["facets"]
        .as_object_mut()
        .unwrap()
        .remove("version");
    // Not lineage JSON: must not break the views for every other row.
    let mut junk = Span {
        trace_id: "0807b9ea03f0e4d8c54908749c9350b8".into(),
        span_id: "eeeeeeeeeeeeeeee".into(),
        parent_span_id: "1d3bb9877134f5cc".into(),
        scope_name: Some("openlineage".into()),
        ..Span::default()
    };
    for (k, v) in [
        ("openlineage.event_type", "COMPLETE"),
        ("trace.observation.output", "{not json"),
    ] {
        junk.attributes.insert(k.into(), AnyValue::Str(v.into()));
    }
    let mut object = junk.clone();
    object.span_id = "ffffffffffffffff".into();
    object.attributes.insert(
        "trace.observation.output".into(),
        AnyValue::Str("{}".into()),
    );
    let mut other = first.clone();
    other["run"]["facets"]["parent"]["root"]["run"]["runId"] =
        "9f36cbb0-9e1e-0d3d-c63e-363a6c9a5f1e".into();
    other["run"]["runId"] = "01a29cf9-e000-7000-8000-000000000003".into();
    other["outputs"][0]["facets"]["symlinks"]["identifiers"][0]["name"] = "db.returns".into();
    other["outputs"][0]["facets"]["version"]["datasetVersion"] = "77".into();
    let mut spans: Vec<Span> = [fixture("spark_app_start"), first, second, running, other]
        .into_iter()
        .map(lineage_span)
        .collect();
    spans.extend([junk, object]);
    spans
}

#[tokio::test(flavor = "multi_thread")]
async fn agent_writes_name_each_commit_an_agent_made_and_how_to_revert_them() {
    const T: &str = "0807b9ea03f0e4d8c54908749c9350b8";
    const OTHER: &str = "9f36cbb09e1e0d3dc63e363a6c9a5f1e";
    let mut spans = vec![
        with(
            named(
                span(T, "aaaaaaaaaaaaaaaa", "", 0, vec![]),
                "claude_code.interaction",
            ),
            who("lin", "s-42"),
        ),
        span(T, "1d3bb9877134f5cc", "aaaaaaaaaaaaaaaa", 1, vec![]),
        with(
            named(
                span(OTHER, "bbbbbbbbbbbbbbbb", "", 0, vec![]),
                "claude_code.interaction",
            ),
            who("kim", "s-7"),
        ),
    ];
    spans.extend(lineage_events());
    let read = ReadClient::connect(&serve_read_with("agent-writes", &spans).await)
        .await
        .unwrap();

    let writes = sql_rows(
        &read,
        "SELECT * FROM agent_writes ORDER BY committed_at, trace_id",
    )
    .await;
    let got: Vec<_> = writes
        .iter()
        .map(|r| {
            (
                r["trace_id"].as_str().unwrap(),
                r["session_id"].as_str().unwrap(),
                r["table_name"].as_str().unwrap(),
                r["reported_snapshot_id"].as_str().unwrap(),
            )
        })
        .collect();
    // RUNNING and START carry no committed snapshot, so they are not writes.
    assert_eq!(
        got,
        vec![
            (T, "s-42", "db.orders", "3003766085535232901"),
            (OTHER, "s-7", "db.returns", "77"),
            (T, "s-42", "db.orders", "5214825384741882794"),
        ]
    );
    let w = &writes[0];
    assert_eq!(w["user_id"], "lin");
    assert_eq!(w["tool_span_id"], "1d3bb9877134f5cc");
    assert_eq!(w["catalog"], "lake");
    assert_eq!(w["rows"], 1);
    assert_eq!(w["job"], "v_spark_iceberg_py.append_data.lake_db_orders");

    let plan = sql_rows(
        &read,
        &format!("SELECT * FROM agent_write_reverts WHERE trace_id = '{T}'"),
    )
    .await;
    assert_eq!(plan.len(), 1);
    assert_eq!(plan[0]["catalog"], "lake");
    assert_eq!(plan[0]["table_name"], "db.orders");
    assert_eq!(
        plan[0]["reported_snapshot_ids"],
        serde_json::json!(["3003766085535232901", "5214825384741882794"])
    );
    assert_eq!(plan[0]["session_id"], "s-42");
    assert_eq!(
        plan[0]["spark_app_ids"],
        serde_json::json!(["local-1797929943902"])
    );
    assert!(plan[0]["agent_started_at"]
        .as_str()
        .unwrap()
        .starts_with("2026-12-22"));
}
