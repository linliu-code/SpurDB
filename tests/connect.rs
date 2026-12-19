// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

//! `spurdb connect` against a live server, with a temporary HOME.

#![cfg(all(feature = "duckdb-engine", feature = "dashboard", unix))]

use std::path::PathBuf;
use std::process::Output;
use std::time::{Duration, Instant};

use tokio::process::{Child, Command};

struct Dir(PathBuf);
impl Drop for Dir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn dir(name: &str) -> Dir {
    let d = std::env::temp_dir().join(format!("spurdb-connect-it-{name}-{}", std::process::id()));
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
    child: Child,
    writer: String,
    query: String,
    log: PathBuf,
}

async fn start(dir: &Dir) -> Server {
    let (writer, query, ops) = (free(), free(), [free(), free(), free(), free()]);
    let log = dir.0.join("server.log");
    let file = std::fs::File::create(&log).unwrap();
    let child = Command::new(env!("CARGO_BIN_EXE_spurdb"))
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
    let mut server = Server {
        child,
        writer,
        query,
        log,
    };
    for _ in 0..300 {
        if let Some(status) = server.child.try_wait().unwrap() {
            panic!(
                "server exited {status}: {}",
                std::fs::read_to_string(&server.log).unwrap()
            );
        }
        if tokio::net::TcpStream::connect(&server.writer).await.is_ok()
            && tokio::net::TcpStream::connect(&server.query).await.is_ok()
        {
            return server;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!(
        "server not ready: {}",
        std::fs::read_to_string(&server.log).unwrap()
    );
}

async fn connect(home: &Dir, args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_spurdb"))
        .arg("connect")
        .args(args)
        .env_clear()
        .env("HOME", &home.0)
        .stdin(std::process::Stdio::null())
        .output()
        .await
        .unwrap()
}

fn text(out: &Output) -> String {
    format!(
        "{}{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    )
}

#[tokio::test]
async fn connect_writes_the_config_and_reads_its_test_span_back() {
    let data = dir("data");
    let server = start(&data).await;
    let endpoint = format!("http://{}", server.writer);
    let query = format!("grpc://{}", server.query);
    for agent in ["claude-code", "codex"] {
        let home = dir(agent);
        let started = Instant::now();
        let out = connect(
            &home,
            &[
                agent,
                "--detail",
                "yes",
                "--endpoint",
                &endpoint,
                "--query",
                &query,
            ],
        )
        .await;
        let elapsed = started.elapsed();
        let said = text(&out);
        assert!(
            out.status.success(),
            "{agent}: {said}\n{}",
            std::fs::read_to_string(&server.log).unwrap()
        );
        assert!(said.contains("SpurDB is reachable and queryable"), "{said}");
        println!("{agent}: test span read back in {elapsed:?}");
        let file = match agent {
            "codex" => home.0.join(".codex/config.toml"),
            _ => home.0.join(".claude/settings.json"),
        };
        let written = std::fs::read_to_string(&file).unwrap();
        assert!(
            written.contains(&format!("{endpoint}/v1/traces")),
            "{written}"
        );
    }
}

#[tokio::test]
async fn connect_fails_loudly_when_spurdb_is_not_there() {
    let home = dir("down");
    let writer = free();
    let out = connect(
        &home,
        &[
            "claude-code",
            "--detail",
            "no",
            "--endpoint",
            &format!("http://{writer}"),
        ],
    )
    .await;
    let said = text(&out);
    assert_eq!(out.status.code(), Some(1), "{said}");
    assert!(
        said.contains(&format!(
            "could not reach a SpurDB writer at http://{writer}"
        )),
        "{said}"
    );

    let data = dir("noquery");
    let server = start(&data).await;
    let query = free();
    let out = connect(
        &home,
        &[
            "codex",
            "--detail",
            "no",
            "--endpoint",
            &format!("http://{}", server.writer),
            "--query",
            &format!("http://{query}"),
            "--wait",
            "2",
        ],
    )
    .await;
    let said = text(&out);
    assert_eq!(out.status.code(), Some(1), "{said}");
    assert!(
        said.contains(&format!("could not query SpurDB at http://{query}")),
        "{said}"
    );
}

#[tokio::test]
async fn a_conflict_without_a_terminal_exits_non_zero_and_writes_nothing() {
    let home = dir("conflict");
    let file = home.0.join(".claude/settings.json");
    std::fs::create_dir_all(file.parent().unwrap()).unwrap();
    let before =
        r#"{"env": {"OTEL_EXPORTER_OTLP_TRACES_ENDPOINT": "http://10.0.0.9:4318/v1/traces"}}"#;
    std::fs::write(&file, before).unwrap();
    let out = connect(&home, &["claude-code", "--detail", "no", "--no-check"]).await;
    let said = text(&out);
    assert_eq!(out.status.code(), Some(1), "{said}");
    assert!(
        said.contains("10.0.0.9") && said.contains("--force"),
        "{said}"
    );
    assert_eq!(std::fs::read_to_string(&file).unwrap(), before);
    assert_eq!(
        std::fs::read_dir(file.parent().unwrap()).unwrap().count(),
        1,
        "no backup, no temp file"
    );
}
