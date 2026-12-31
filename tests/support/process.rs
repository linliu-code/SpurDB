// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

//! One `spurdb start-server` process for an integration test, on free local ports.

#![allow(dead_code)]

use std::path::PathBuf;
use std::time::Duration;

use arrow::array::{Array, RecordBatch};
use serde_json::Value;
use spurdb::dashboard::ReadClient;
use tokio::process::{Child, Command};

pub struct Spurdb {
    pub child: Child,
    pub log: PathBuf,
    pub dir: PathBuf,
    pub writer: String,
    pub query_url: String,
    pub dashboard: String,
    pub read: ReadClient,
    pub http: reqwest::Client,
}

impl Drop for Spurdb {
    fn drop(&mut self) {
        let _ = self.child.start_kill();
        if !self.dir.as_os_str().is_empty() {
            let _ = std::fs::remove_dir_all(&self.dir);
        }
    }
}

impl Spurdb {
    pub async fn start(tag: &str) -> Self {
        let dir = std::env::temp_dir().join(format!("spurdb-{tag}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        Self::start_in(dir, "traces_table").await
    }

    /// Stops this process and starts another on the same storage, writing traces to `table`.
    pub async fn restart(mut self, table: &str) -> Self {
        self.child.kill().await.unwrap();
        let dir = std::mem::take(&mut self.dir);
        drop(self);
        Self::start_in(dir, table).await
    }

    async fn start_in(dir: PathBuf, table: &str) -> Self {
        // A free port is found by binding :0 and closing it before spurdb binds it, so a
        // concurrent test can take it in between; that start retries on new ports.
        for _ in 0..5 {
            let log = dir.join("spurdb.log");
            let before = std::fs::metadata(&log).map_or(0, |m| m.len() as usize);
            match Self::try_start(dir.clone(), table).await {
                Ok(db) => return db,
                Err(mut db) => {
                    let logs = db.logs();
                    if !logs
                        .get(before..)
                        .unwrap_or("")
                        .contains("Address already in use")
                    {
                        panic!("spurdb exited: {logs}");
                    }
                    db.dir = PathBuf::new();
                }
            }
        }
        panic!("spurdb found no free ports in 5 starts");
    }

    async fn try_start(dir: PathBuf, table: &str) -> Result<Self, Box<Self>> {
        let listeners: Vec<_> = (0..6)
            .map(|_| std::net::TcpListener::bind("127.0.0.1:0").unwrap())
            .collect();
        let addr: Vec<String> = listeners
            .iter()
            .map(|l| l.local_addr().unwrap().to_string())
            .collect();
        drop(listeners);
        let log = dir.join("spurdb.log");
        let file = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&log)
            .unwrap();
        let child = Command::new(env!("CARGO_BIN_EXE_spurdb"))
            .arg("start-server")
            .arg("--storage-path")
            .arg(dir.join("iceberg"))
            .current_dir(&dir)
            .kill_on_drop(true)
            .env("SPURDB_WRITER_HOST", &addr[0])
            .env("SPURDB_QUERY_HOST", &addr[1])
            .env("SPURDB_QUERY_METRICS_HOST", &addr[2])
            .env("SPURDB_DASHBOARD_HOST", &addr[3])
            .env("SPURDB_DASHBOARD_METRICS_ADDR", &addr[4])
            .env("SPURDB_GRPC_ADDR", &addr[5])
            .env("SPURDB_QUERY_CACHE_DIR", dir.join("cache"))
            .env("SPURDB_ICEBERG_COMMIT_INTERVAL_MS", "0")
            .env("SPURDB_QUERY_CATALOG_PRE_FETCH_MS", "0")
            .env("SPURDB_TRACE_TABLE_NAME", table)
            .env_remove("SPURDB_TABLE_FORMAT")
            .stdout(file.try_clone().unwrap())
            .stderr(file)
            .spawn()
            .unwrap();
        let mut db = Self {
            child,
            log,
            dir,
            writer: format!("http://{}", addr[0]),
            query_url: format!("http://{}", addr[1]),
            dashboard: format!("http://{}", addr[3]),
            read: ReadClient::connect(&format!("http://{}", addr[1]))
                .await
                .unwrap(),
            http: reqwest::Client::new(),
        };
        for health in [&addr[0], &addr[2], &addr[4]] {
            if !db.healthy(health).await {
                return Err(Box::new(db));
            }
        }
        Ok(db)
    }

    /// False when spurdb exited before `addr` answered.
    async fn healthy(&mut self, addr: &str) -> bool {
        for _ in 0..300 {
            if self.child.try_wait().unwrap().is_some() {
                return false;
            }
            if reqwest::get(format!("http://{addr}/health"))
                .await
                .is_ok_and(|r| r.status().is_success())
            {
                return true;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        panic!("spurdb not ready: {}", self.logs());
    }

    pub fn logs(&self) -> String {
        std::fs::read_to_string(&self.log).unwrap_or_default()
    }

    pub async fn call(&self, method: &str, path: &str, body: Option<Value>) -> (u16, Value) {
        let url = format!("{}{path}", self.writer);
        let req = match method {
            "POST" => self.http.post(url),
            "PATCH" => self.http.patch(url),
            "DELETE" => self.http.delete(url),
            other => unreachable!("{other}"),
        };
        let req = match body {
            Some(b) => req.json(&b),
            None => req,
        };
        let resp = req.send().await.unwrap();
        let status = resp.status().as_u16();
        (status, resp.json().await.unwrap_or(Value::Null))
    }

    /// A GET on the query service's HTTP API.
    pub async fn get(&self, path: &str) -> (u16, Value) {
        let resp = self
            .http
            .get(format!("{}{path}", self.dashboard))
            .send()
            .await
            .unwrap();
        let status = resp.status().as_u16();
        (status, resp.json().await.unwrap_or(Value::Null))
    }

    /// Each row's columns joined by `|`, as text, in result order.
    pub async fn rows(&self, sql: &str) -> Vec<String> {
        let batches = self
            .read
            .query(sql)
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
        text(&batches)
    }

    /// Writes are visible to reads after the next refresh; wait for this read to match.
    pub async fn eventually(&self, sql: &str, want: &[&str]) {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
        loop {
            let got = self.rows(sql).await;
            if got == want {
                return;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "{sql}: want {want:?}, last read {got:?}\n{}",
                self.logs()
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }
}

pub fn text(batches: &[RecordBatch]) -> Vec<String> {
    let mut out = Vec::new();
    for b in batches {
        let cols: Vec<_> = b
            .columns()
            .iter()
            .map(|c| arrow::compute::cast(c, &arrow::datatypes::DataType::Utf8).unwrap())
            .collect();
        for i in 0..b.num_rows() {
            let row: Vec<String> = cols
                .iter()
                .map(|c| {
                    let c = c
                        .as_any()
                        .downcast_ref::<arrow::array::StringArray>()
                        .unwrap();
                    if c.is_null(i) {
                        "NULL".into()
                    } else {
                        c.value(i).to_string()
                    }
                })
                .collect();
            out.push(row.join("|"));
        }
    }
    out
}
