// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

//! `spurdb mcp` over stdio against a live query service with sample traces.

#![cfg(all(feature = "duckdb-engine", feature = "mcp", unix))]

use std::path::PathBuf;
use std::process::Stdio;
use std::time::{Duration, Instant};

use serde_json::{json, Value};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader, Lines};
use tokio::process::{Child, ChildStdin, ChildStdout, Command};

struct Dir(PathBuf);
impl Drop for Dir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn dir(name: &str) -> Dir {
    let d = std::env::temp_dir().join(format!("spurdb-mcp-it-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&d);
    std::fs::create_dir_all(&d).unwrap();
    Dir(d)
}

fn free() -> String {
    std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .to_string()
}

struct Server {
    _child: Child,
    writer: String,
    query: String,
    log: PathBuf,
}

async fn start(dir: &Dir) -> Server {
    let (writer, query, ops) = (free(), free(), [free(), free(), free(), free()]);
    let log = dir.0.join("server.log");
    let file = std::fs::File::create(&log).unwrap();
    let mut child = Command::new(env!("CARGO_BIN_EXE_spurdb"))
        .args(["start-server", "--storage-path"])
        .arg(dir.0.join("data"))
        .current_dir(&dir.0)
        .kill_on_drop(true)
        .env("SPURDB_WRITER_HOST", &writer)
        .env("SPURDB_QUERY_HOST", &query)
        .env("SPURDB_QUERY_METRICS_HOST", &ops[0])
        .env("SPURDB_DASHBOARD_HOST", &ops[1])
        .env("SPURDB_DASHBOARD_METRICS_ADDR", &ops[2])
        .env("SPURDB_GRPC_ADDR", &ops[3])
        .env("SPURDB_QUERY_CACHE_DIR", dir.0.join("cache"))
        .stdout(file.try_clone().unwrap())
        .stderr(file)
        .spawn()
        .unwrap();
    for _ in 0..300 {
        if let Some(status) = child.try_wait().unwrap() {
            panic!(
                "server exited {status}: {}",
                std::fs::read_to_string(&log).unwrap()
            );
        }
        if tokio::net::TcpStream::connect(&writer).await.is_ok()
            && tokio::net::TcpStream::connect(&query).await.is_ok()
        {
            return Server {
                _child: child,
                writer,
                query,
                log,
            };
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!(
        "server not ready: {}",
        std::fs::read_to_string(&log).unwrap()
    );
}

impl Server {
    /// The span count it reports, e.g. "wrote 100 traces (994 spans) to ...".
    async fn load_samples(&self) -> i64 {
        let out = Command::new(env!("CARGO_BIN_EXE_spurdb"))
            .args(["load-sample-traces", "--url"])
            .arg(format!("http://{}", self.writer))
            .output()
            .await
            .unwrap();
        let said = String::from_utf8_lossy(&out.stdout);
        assert!(out.status.success(), "{out:?}");
        said.split_once('(')
            .and_then(|(_, r)| r.split_once(" spans"))
            .and_then(|(n, _)| n.parse().ok())
            .unwrap_or_else(|| panic!("span count in {said}"))
    }

    fn log(&self) -> String {
        std::fs::read_to_string(&self.log).unwrap_or_default()
    }
}

struct Mcp {
    _child: Child,
    stdin: ChildStdin,
    stdout: Lines<BufReader<ChildStdout>>,
    next_id: u64,
}

impl Mcp {
    async fn spawn(args: &[&str]) -> Mcp {
        let mut child = Command::new(env!("CARGO_BIN_EXE_spurdb"))
            .arg("mcp")
            .args(args)
            .kill_on_drop(true)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .spawn()
            .unwrap();
        let stdin = child.stdin.take().unwrap();
        let stdout = BufReader::new(child.stdout.take().unwrap()).lines();
        let mut mcp = Mcp {
            _child: child,
            stdin,
            stdout,
            next_id: 0,
        };
        let init = mcp
            .request(
                "initialize",
                json!({
                    "protocolVersion": "2025-06-18",
                    "capabilities": {},
                    "clientInfo": {"name": "mcp-it", "version": "0"}
                }),
            )
            .await;
        assert_eq!(init["result"]["serverInfo"]["name"], "spurdb", "{init}");
        mcp.send(json!({"jsonrpc": "2.0", "method": "notifications/initialized"}))
            .await;
        mcp
    }

    async fn send(&mut self, msg: Value) {
        let mut line = msg.to_string();
        line.push('\n');
        self.stdin.write_all(line.as_bytes()).await.unwrap();
        self.stdin.flush().await.unwrap();
    }

    /// Every stdout line must be JSON-RPC; anything else corrupts the client's stream.
    async fn request(&mut self, method: &str, params: Value) -> Value {
        self.next_id += 1;
        let id = self.next_id;
        self.send(json!({"jsonrpc": "2.0", "id": id, "method": method, "params": params}))
            .await;
        let deadline = Duration::from_secs(60);
        loop {
            let line = tokio::time::timeout(deadline, self.stdout.next_line())
                .await
                .expect("mcp response in time")
                .unwrap()
                .expect("mcp stdout open");
            let msg: Value = serde_json::from_str(&line)
                .unwrap_or_else(|e| panic!("stdout line is not JSON ({e}): {line}"));
            assert_eq!(msg["jsonrpc"], "2.0", "{line}");
            if msg["id"] == id {
                return msg;
            }
        }
    }

    async fn call(&mut self, tool: &str, args: Value) -> (bool, String) {
        let r = self
            .request("tools/call", json!({"name": tool, "arguments": args}))
            .await;
        let result = &r["result"];
        assert!(result.is_object(), "a tool error is a result, not {r}");
        let text = result["content"][0]["text"]
            .as_str()
            .unwrap_or_else(|| panic!("text content: {r}"))
            .to_string();
        (result["isError"] == true, text)
    }

    async fn ok(&mut self, tool: &str, args: Value) -> Value {
        let (is_error, text) = self.call(tool, args).await;
        assert!(!is_error, "{tool}: {text}");
        serde_json::from_str(&text).unwrap_or_else(|e| panic!("{tool} JSON ({e}): {text}"))
    }

    async fn rows(&mut self, sql: &str, extra: Value) -> (Vec<Value>, bool) {
        let mut args = json!({"sql": sql});
        args.as_object_mut()
            .unwrap()
            .extend(extra.as_object().unwrap().clone());
        let r = self.ok("query", args).await;
        (
            r["rows"].as_array().expect("rows").clone(),
            r["truncated"].as_bool().expect("truncated flag"),
        )
    }
}

async fn mcp_for(server: &Server) -> Mcp {
    Mcp::spawn(&["--query", &format!("http://{}", server.query)]).await
}

/// The writer acks once durable; reads see each commit about a second later.
async fn wait_for_count(mcp: &mut Mcp, server: &Server, sql: &str, at_least: i64) {
    let started = Instant::now();
    while started.elapsed() < Duration::from_secs(60) {
        let (is_error, text) = mcp.call("query", json!({"sql": sql})).await;
        if !is_error {
            let r: Value = serde_json::from_str(&text).unwrap();
            if r["rows"][0]["n"].as_i64().unwrap_or(0) >= at_least {
                return;
            }
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    panic!("fewer than {at_least} rows for {sql}: {}", server.log());
}

#[tokio::test]
async fn the_four_tools_answer_from_live_traces() {
    let data = dir("tools");
    let server = start(&data).await;
    let spans = server.load_samples().await;
    let mut mcp = mcp_for(&server).await;
    wait_for_count(&mut mcp, &server, "SELECT count(*) AS n FROM traces", spans).await;

    let list = mcp.request("tools/list", json!({})).await;
    let mut names: Vec<&str> = list["result"]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .map(|t| t["name"].as_str().unwrap())
        .collect();
    names.sort();
    assert_eq!(
        names,
        [
            "describe_traces",
            "query",
            "recent_failed_sessions",
            "token_usage_by_model"
        ],
        "{list}"
    );
    for t in list["result"]["tools"].as_array().unwrap() {
        assert_eq!(t["annotations"]["readOnlyHint"], true, "{t}");
    }

    let schema = mcp.ok("describe_traces", json!({})).await;
    let cols: Vec<&str> = schema["columns"]
        .as_array()
        .unwrap()
        .iter()
        .map(|c| c["name"].as_str().unwrap())
        .collect();
    for want in ["trace_id", "usage_total", "session_id", "start_time"] {
        assert!(cols.contains(&want), "{want} missing from {schema}");
    }
    // The tool says traces and traces_latest share it.
    let (rows, _) = mcp
        .rows("SELECT * FROM traces_latest LIMIT 1", json!({}))
        .await;
    let latest: Vec<&str> = rows[0]
        .as_object()
        .unwrap()
        .keys()
        .map(|k| k.as_str())
        .filter(|k| !k.ends_with("_truncated"))
        .collect();
    assert_eq!(latest, cols);

    let failed = mcp.ok("recent_failed_sessions", json!({"hours": 48})).await;
    let failed = failed["rows"].as_array().unwrap();
    assert!(!failed.is_empty(), "sample traces carry ERROR sessions");
    for r in failed {
        assert!(r["errors"].as_i64().unwrap() >= 1, "{r}");
        assert!(r["session_id"].is_string(), "{r}");
    }

    let usage = mcp.ok("token_usage_by_model", json!({})).await;
    let usage = usage["rows"].as_array().unwrap();
    for r in usage {
        for k in ["model", "spans", "input", "output", "total", "cost"] {
            assert!(r.as_object().unwrap().contains_key(k), "{k} in {r}");
        }
    }
    assert!(
        usage
            .iter()
            .any(|r| r["total"].as_f64().unwrap_or(0.0) > 0.0),
        "{usage:?}"
    );
}

#[tokio::test]
async fn query_caps_rows_bytes_and_cells() {
    let data = dir("caps");
    let server = start(&data).await;
    let spans = server.load_samples().await;
    post_big_attribute_span(&server).await;
    let mut mcp = mcp_for(&server).await;
    wait_for_count(
        &mut mcp,
        &server,
        "SELECT count(*) AS n FROM traces",
        spans + 1,
    )
    .await;

    // About 50 bytes of JSON: only the row cap can stop this at 3.
    let (rows, truncated) = mcp
        .rows("SELECT trace_id FROM traces", json!({"max_rows": 3}))
        .await;
    assert_eq!((rows.len(), truncated), (3, true));

    // The agent's max_rows only narrows: --max-rows 2 wins over a request for 5.
    let query = format!("http://{}", server.query);
    let mut narrow = Mcp::spawn(&["--query", &query, "--max-rows", "2"]).await;
    let (rows, truncated) = narrow
        .rows("SELECT trace_id FROM traces", json!({"max_rows": 5}))
        .await;
    assert_eq!((rows.len(), truncated), (2, true));

    // About 200 KB for 100 rows (47 columns): the 32 KiB budget stops it first.
    let (rows, truncated) = mcp.rows("SELECT * FROM traces", json!({})).await;
    assert!(truncated);
    assert!(!rows.is_empty() && rows.len() < 50, "{} rows", rows.len());
    let bytes = serde_json::to_string(&rows).unwrap().len();
    assert!(rows.len() == 1 || bytes <= 32768, "{bytes} bytes");

    let big = format!("SELECT '{}' AS big", "x".repeat(5000));
    let (rows, _) = mcp.rows(&big, json!({})).await;
    assert_eq!(rows[0]["big_truncated"], true, "{}", rows[0]);
    assert!(rows[0]["big"].as_str().unwrap().len() <= 2048);

    let (rows, _) = mcp
        .rows(
            "SELECT attributes FROM traces WHERE name = 'mcp-big'",
            json!({}),
        )
        .await;
    assert_eq!(rows[0]["attributes_truncated"], true, "{}", rows[0]);
    let cell = rows[0]["attributes"].as_str().expect("capped map is text");
    assert!(cell.len() <= 2048, "{}", cell.len());
}

#[tokio::test]
async fn a_refused_statement_is_a_readable_tool_error() {
    let data = dir("refuse");
    let server = start(&data).await;
    let mut mcp = mcp_for(&server).await;
    let (is_error, text) = mcp.call("query", json!({"sql": "DROP TABLE traces"})).await;
    assert!(is_error, "{text}");
    assert!(text.contains("only SELECT"), "{text}");
}

#[tokio::test]
async fn a_hanging_query_service_times_out_as_a_tool_error() {
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", l.local_addr().unwrap());
    let _hold = tokio::spawn(async move {
        let mut held = Vec::new();
        while let Ok((s, _)) = l.accept().await {
            held.push(s);
        }
    });
    let mut mcp = Mcp::spawn(&["--timeout", "1", "--query", &url]).await;
    let started = Instant::now();
    let (is_error, text) = mcp.call("query", json!({"sql": "SELECT 1"})).await;
    assert!(started.elapsed() < Duration::from_secs(10));
    assert!(is_error, "{text}");
    assert!(text.contains("timed out"), "{text}");
}

#[tokio::test]
async fn a_retried_span_counts_once_in_the_canned_tools() {
    let data = dir("retry");
    let server = start(&data).await;
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos()
        .to_string();
    let span = json!({
        "traceId": "5b8efff798038103d269b633813fc60c",
        "startTimeUnixNano": now,
        "endTimeUnixNano": now,
        "spanId": "eee19b7ec3c1b174",
        "name": "mcp-retry",
        "kind": 1,
        "status": {"code": 2, "message": "boom"},
        "attributes": [
            {"key": "session.id", "value": {"stringValue": "mcp-retry-session"}},
            {"key": "gen_ai.request.model", "value": {"stringValue": "mcp-retry-model"}},
            {"key": "gen_ai.usage.input_tokens", "value": {"intValue": "10"}},
            {"key": "gen_ai.usage.output_tokens", "value": {"intValue": "5"}}
        ]
    });
    // Two requests, two flushes: `traces` keeps both rows, `traces_latest` one.
    post_span(&server, span.clone()).await;
    post_span(&server, span).await;
    let mut mcp = mcp_for(&server).await;
    wait_for_count(
        &mut mcp,
        &server,
        "SELECT count(*) AS n FROM traces WHERE name = 'mcp-retry'",
        2,
    )
    .await;

    let usage = mcp.ok("token_usage_by_model", json!({})).await;
    let row = usage["rows"]
        .as_array()
        .unwrap()
        .iter()
        .find(|r| r["model"] == "mcp-retry-model")
        .unwrap_or_else(|| panic!("{usage}"))
        .clone();
    assert_eq!(
        (&row["spans"], &row["input"]),
        (&json!(1), &json!(10.0)),
        "{row}"
    );

    let failed = mcp.ok("recent_failed_sessions", json!({"hours": 1})).await;
    let row = failed["rows"]
        .as_array()
        .unwrap()
        .iter()
        .find(|r| r["session_id"] == "mcp-retry-session")
        .unwrap_or_else(|| panic!("{failed}"))
        .clone();
    assert_eq!(row["errors"], 1, "{row}");
}

async fn post_span(server: &Server, span: Value) {
    let body = json!({"resourceSpans": [{
        "resource": {"attributes": [{"key": "service.name", "value": {"stringValue": "mcp-it"}}]},
        "scopeSpans": [{"scope": {"name": "mcp-it"}, "spans": [span]}]
    }]});
    let r = reqwest::Client::new()
        .post(format!("http://{}/v1/traces", server.writer))
        .header("content-type", "application/json")
        .body(body.to_string())
        .send()
        .await
        .unwrap();
    assert!(r.status().is_success(), "{:?}", r.text().await);
}

async fn post_big_attribute_span(server: &Server) {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos()
        .to_string();
    let span = json!({
        "traceId": "0af7651916cd43dd8448eb211c80319c",
        "spanId": "b7ad6b7169203331",
        "name": "mcp-big",
        "kind": 1,
        "startTimeUnixNano": now,
        "endTimeUnixNano": now,
        "attributes": [{"key": "big.attr", "value": {"stringValue": "y".repeat(5000)}}]
    });
    post_span(server, span).await;
}
