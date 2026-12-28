// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

//! Query-engine interface and streamed result/error types.

use super::execution_limits;

use arrow::datatypes::SchemaRef;
use arrow::record_batch::RecordBatch;

pub type BatchStream = futures::stream::BoxStream<'static, Result<RecordBatch, ReadError>>;

/// The schema travels with the stream: a zero-batch result still has one.
pub struct QueryResult {
    pub schema: SchemaRef,
    pub batches: BatchStream,
}

#[derive(Debug, thiserror::Error)]
pub enum ReadError {
    #[error("rejected: {0}")]
    Rejected(String),
    #[error("invalid query: {0}")]
    InvalidQuery(String),
    /// Logged, never sent: engine internals stay internal.
    #[error("internal: {0}")]
    Internal(String),
    #[error(transparent)]
    Limit(#[from] execution_limits::LimitError),
}

#[async_trait::async_trait]
pub trait QueryEngine: Send + Sync {
    async fn schema(&self, sql: &str) -> Result<SchemaRef, ReadError>;
    async fn query(&self, sql: &str) -> Result<QueryResult, ReadError>;
    /// Client-visible: no engine name, no storage path.
    async fn explain(&self, sql: &str) -> Result<String, ReadError>;
    /// The relations a client can list; `traces_latest` is a view of `traces`, not listed.
    fn relations(&self) -> Vec<&'static str> {
        vec!["traces"]
    }
}
