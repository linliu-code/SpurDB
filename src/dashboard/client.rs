// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

//! Flight SQL client of the read service.

use std::time::Duration;

use arrow::record_batch::RecordBatch;
use arrow_flight::sql::client::FlightSqlServiceClient;
use arrow_flight::FlightInfo;
use futures::TryStreamExt;
use tonic::transport::{Channel, Endpoint};

use super::errors::{from_flight, UiError};

const BUSY_BACKOFF: Duration = Duration::from_millis(250);
const DEFAULT_TIMEOUT: Duration = Duration::from_secs(75);

pub struct ReadClient {
    channel: Channel,
    timeout: Duration,
}

impl ReadClient {
    /// Lazy: the UI starts while the read service is down.
    pub async fn connect(url: &str) -> Result<Self, UiError> {
        let channel = Endpoint::from_shared(url.to_string())
            .map_err(|e| UiError::Internal(format!("read endpoint {url:?}: {e}")))?
            .connect_timeout(Duration::from_secs(5))
            .connect_lazy();
        Ok(Self {
            channel,
            timeout: DEFAULT_TIMEOUT,
        })
    }

    /// Bounds the whole call, streaming included; a channel timeout stops at the headers.
    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }

    async fn bounded<T>(
        &self,
        f: impl std::future::Future<Output = Result<T, UiError>>,
    ) -> Result<T, UiError> {
        tokio::time::timeout(self.timeout, f)
            .await
            .unwrap_or(Err(UiError::TimedOut))
    }

    pub async fn query(&self, sql: &str) -> Result<Vec<RecordBatch>, UiError> {
        self.bounded(retry_busy(|| async {
            let mut c = FlightSqlServiceClient::new(self.channel.clone());
            let info = c
                .execute(sql.to_string(), None)
                .await
                .map_err(from_flight)?;
            fetch(&mut c, info, None).await
        }))
        .await
    }

    /// The planned schema: a `LIMIT 0` result streams no batch to carry it.
    #[cfg(feature = "mcp")]
    pub async fn schema(&self, sql: &str) -> Result<arrow::datatypes::SchemaRef, UiError> {
        self.bounded(retry_busy(|| async {
            let mut c = FlightSqlServiceClient::new(self.channel.clone());
            let info = c
                .execute(sql.to_string(), None)
                .await
                .map_err(from_flight)?;
            info.try_decode_schema()
                .map(std::sync::Arc::new)
                .map_err(|e| UiError::Internal(e.to_string()))
        }))
        .await
    }

    /// Stops reading once more than `max_rows` rows arrived, so a caller can tell it was cut.
    #[cfg(feature = "mcp")]
    pub async fn query_capped(
        &self,
        sql: &str,
        max_rows: usize,
    ) -> Result<Vec<RecordBatch>, UiError> {
        self.bounded(retry_busy(|| async {
            let mut c = FlightSqlServiceClient::new(self.channel.clone());
            let info = c
                .execute(sql.to_string(), None)
                .await
                .map_err(from_flight)?;
            fetch(&mut c, info, Some(max_rows.saturating_add(1))).await
        }))
        .await
    }
}

async fn fetch(
    c: &mut FlightSqlServiceClient<Channel>,
    info: FlightInfo,
    max_rows: Option<usize>,
) -> Result<Vec<RecordBatch>, UiError> {
    let mut out = Vec::new();
    let mut rows = 0;
    for ep in info.endpoint {
        let ticket = ep
            .ticket
            .ok_or_else(|| UiError::Internal("endpoint without a ticket".into()))?;
        let mut stream = c.do_get(ticket).await.map_err(from_flight)?;
        while let Some(batch) = stream.try_next().await.map_err(from_flight)? {
            rows += batch.num_rows();
            out.push(batch);
            if max_rows.is_some_and(|max| rows >= max) {
                return Ok(out);
            }
        }
    }
    Ok(out)
}

async fn retry_busy<T, F, Fut>(mut f: F) -> Result<T, UiError>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<T, UiError>>,
{
    match f().await {
        Err(UiError::Busy) => {
            tokio::time::sleep(BUSY_BACKOFF).await;
            f().await
        }
        r => r,
    }
}

#[async_trait::async_trait]
impl super::Reader for ReadClient {
    async fn query(&self, sql: &str) -> Result<Vec<RecordBatch>, UiError> {
        ReadClient::query(self, sql).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    async fn attempts(results: Vec<Result<u8, UiError>>) -> (Result<u8, UiError>, usize) {
        let n = AtomicUsize::new(0);
        let r = retry_busy(|| {
            let i = n.fetch_add(1, Ordering::SeqCst);
            let r = results[i].clone();
            async move { r }
        })
        .await;
        (r, n.load(Ordering::SeqCst))
    }

    #[tokio::test]
    async fn busy_is_retried_once_then_surfaced() {
        assert_eq!(attempts(vec![Err(UiError::Busy), Ok(1)]).await, (Ok(1), 2));
        assert_eq!(
            attempts(vec![Err(UiError::Busy), Err(UiError::Busy), Ok(1)]).await,
            (Err(UiError::Busy), 2)
        );
        assert_eq!(
            attempts(vec![Err(UiError::TimedOut), Ok(1)]).await,
            (Err(UiError::TimedOut), 1),
            "only busy is retried"
        );
    }

    #[tokio::test]
    async fn a_hanging_read_server_times_out() {
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", l.local_addr().unwrap());
        let _hold = tokio::spawn(async move {
            let mut held = Vec::new();
            while let Ok((s, _)) = l.accept().await {
                held.push(s);
            }
        });
        let c = ReadClient::connect(&url)
            .await
            .unwrap()
            .with_timeout(Duration::from_millis(200));
        let guard = Duration::from_secs(10);
        let q = tokio::time::timeout(guard, c.query("SELECT 1")).await;
        assert_eq!(q.expect("bounded"), Err(UiError::TimedOut));
    }
}
