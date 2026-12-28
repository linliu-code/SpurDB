// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

//! Flight SQL over [`QueryEngine`]: the only surface a read client sees.

use std::pin::Pin;
use std::sync::{Arc, LazyLock};
use std::time::Instant;

use arrow::array::{new_null_array, ArrayRef, StringArray};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use arrow::ipc::writer::IpcWriteOptions;
use arrow::record_batch::RecordBatch;
use arrow_flight::encode::FlightDataEncoderBuilder;
use arrow_flight::error::FlightError;
use arrow_flight::flight_service_server::{FlightService, FlightServiceServer};
use arrow_flight::sql::metadata::{SqlInfoData, SqlInfoDataBuilder};
use arrow_flight::sql::server::{FlightSqlService, PeekableFlightDataStream};
use arrow_flight::sql::{
    ActionClosePreparedStatementRequest, ActionCreatePreparedStatementRequest,
    ActionCreatePreparedStatementResult, CommandGetCatalogs, CommandGetDbSchemas,
    CommandGetSqlInfo, CommandGetTableTypes, CommandGetTables, CommandPreparedStatementQuery,
    CommandStatementQuery, DoPutPreparedStatementResult, ProstMessageExt, SqlInfo,
    SqlSupportedTransaction, TicketStatementQuery,
};
use arrow_flight::{
    Action, FlightDescriptor, FlightEndpoint, FlightInfo, HandshakeRequest, HandshakeResponse,
    IpcMessage, SchemaAsIpc, Ticket,
};
use futures::{Stream, StreamExt, TryStreamExt};
use prost::Message;
use tonic::{Request, Response, Status, Streaming};

use super::execution_limits::{run, Gate, LimitError, Limits};
use super::metrics::{record_query, record_rows};
use super::sql_policy::{looks_like_explain, validate, Checked};
use super::{BatchStream, QueryEngine, QueryResult, ReadError};

pub struct ReadService {
    engine: Arc<dyn QueryEngine>,
    gate: Arc<Gate>,
}

/// Dashboard clients match on this text to retry.
pub const BUSY_MESSAGE: &str = "too many concurrent queries, retry shortly";
pub const ROW_CAP_PREFIX: &str = "result exceeds";

/// `Internal` detail is logged, never sent.
pub(crate) fn to_status(e: ReadError) -> Status {
    match e {
        ReadError::Rejected(_) | ReadError::InvalidQuery(_) => {
            Status::invalid_argument(e.to_string())
        }
        ReadError::Internal(detail) => {
            tracing::error!(%detail, "read query failed");
            Status::internal("query failed")
        }
        ReadError::Limit(LimitError::Busy) => Status::resource_exhausted(BUSY_MESSAGE),
        ReadError::Limit(LimitError::TimedOut(d)) => {
            Status::deadline_exceeded(format!("query exceeded the {d:?} limit"))
        }
        ReadError::Limit(LimitError::TooManyRows(n)) => {
            Status::resource_exhausted(format!("{ROW_CAP_PREFIX} {n} rows; add a LIMIT"))
        }
    }
}

fn outcome(e: &ReadError) -> &'static str {
    match e {
        ReadError::Rejected(_) => "rejected",
        ReadError::InvalidQuery(_) => "invalid",
        ReadError::Internal(_) => "internal",
        ReadError::Limit(LimitError::Busy) => "busy",
        ReadError::Limit(LimitError::TimedOut(_)) => "timeout",
        ReadError::Limit(LimitError::TooManyRows(_)) => "row_cap",
    }
}

const QUERY: &str = "query";
const EXPLAIN: &str = "explain";
const METADATA: &str = "metadata";

fn kind_of(c: &Checked) -> &'static str {
    match c {
        Checked::Query(_) => QUERY,
        Checked::Explain(_) => EXPLAIN,
    }
}

fn kind_of_sql(sql: &str) -> &'static str {
    if looks_like_explain(sql) {
        EXPLAIN
    } else {
        QUERY
    }
}

fn fail(kind: &'static str, started: Instant, e: ReadError) -> Status {
    record_query(kind, outcome(&e), started.elapsed().as_secs_f64());
    to_status(e)
}

fn internal_at(kind: &'static str, started: Instant) -> impl Fn(&dyn std::fmt::Display) -> Status {
    move |e| fail(kind, started, ReadError::Internal(e.to_string()))
}

fn bad_request(kind: &'static str, started: Instant, msg: &'static str) -> Status {
    fail(kind, started, ReadError::InvalidQuery(msg.into()));
    Status::invalid_argument(msg)
}

/// Counts a DoGet once, on drop: `ok` only if the stream reached its end.
struct Call {
    kind: &'static str,
    started: Instant,
    rows: u64,
    outcome: Option<&'static str>,
    ended: bool,
}

impl Call {
    fn new(kind: &'static str, started: Instant) -> Self {
        Self {
            kind,
            started,
            rows: 0,
            outcome: None,
            ended: false,
        }
    }

    fn fail(&mut self, e: ReadError) -> Status {
        self.outcome.get_or_insert(outcome(&e));
        to_status(e)
    }

    fn end(&mut self) {
        self.ended = true;
    }

    fn observe(&mut self, item: &Result<RecordBatch, ReadError>) {
        match item {
            Ok(b) => self.rows += b.num_rows() as u64,
            Err(e) => {
                self.outcome.get_or_insert(outcome(e));
            }
        }
    }

    fn track(self, inner: BatchStream) -> BatchStream {
        futures::stream::unfold((inner, self), |(mut inner, mut call)| async move {
            match inner.next().await {
                Some(item) => {
                    call.observe(&item);
                    Some((item, (inner, call)))
                }
                None => {
                    call.end();
                    None
                }
            }
        })
        .boxed()
    }
}

impl Drop for Call {
    fn drop(&mut self) {
        let outcome = self
            .outcome
            .unwrap_or(if self.ended { "ok" } else { "cancelled" });
        record_rows(self.rows);
        record_query(self.kind, outcome, self.started.elapsed().as_secs_f64());
    }
}

fn meta<T>(started: Instant, r: Result<T, Status>) -> Result<T, Status> {
    let outcome = if r.is_ok() { "ok" } else { "internal" };
    record_query(METADATA, outcome, started.elapsed().as_secs_f64());
    r
}

fn internal(e: impl std::fmt::Display) -> Status {
    to_status(ReadError::Internal(e.to_string()))
}

static PLAN_SCHEMA: LazyLock<SchemaRef> =
    LazyLock::new(|| Arc::new(Schema::new(vec![Field::new("plan", DataType::Utf8, false)])));

fn plan_batch(plan: String) -> Result<RecordBatch, ReadError> {
    RecordBatch::try_new(
        Arc::clone(&PLAN_SCHEMA),
        vec![Arc::new(StringArray::from(vec![plan]))],
    )
    .map_err(|e| ReadError::Internal(e.to_string()))
}

const TABLE: &str = "traces";
const TABLE_TYPE: &str = "TABLE";

static SQL_INFO: LazyLock<SqlInfoData> = LazyLock::new(|| {
    let mut b = SqlInfoDataBuilder::new();
    b.append(SqlInfo::FlightSqlServerName, "spurdb");
    b.append(SqlInfo::FlightSqlServerVersion, env!("CARGO_PKG_VERSION"));
    b.append(SqlInfo::FlightSqlServerArrowVersion, arrow::ARROW_VERSION);
    b.append(SqlInfo::FlightSqlServerReadOnly, true);
    b.append(SqlInfo::FlightSqlServerSql, true);
    b.append(
        SqlInfo::FlightSqlServerTransaction,
        SqlSupportedTransaction::None as i32,
    );
    b.append(SqlInfo::SqlTransactionsSupported, false);
    b.append(SqlInfo::SqlIdentifierQuoteChar, "\"");
    b.build().expect("static SqlInfo")
});

type DoGetStream = <ReadService as FlightService>::DoGetStream;

fn one_batch(batch: RecordBatch) -> Response<DoGetStream> {
    let stream = FlightDataEncoderBuilder::new()
        .with_schema(batch.schema())
        .build(futures::stream::once(async move { Ok(batch) }))
        .map_err(Status::from);
    Response::new(stream.boxed())
}

/// The ticket is the command itself.
fn metadata_info(
    cmd: impl ProstMessageExt,
    schema: &Schema,
    descriptor: FlightDescriptor,
    started: Instant,
) -> Result<Response<FlightInfo>, Status> {
    let ticket = Ticket::new(cmd.as_any().encode_to_vec());
    let info = FlightInfo::new()
        .try_with_schema(schema)
        .map_err(|e| internal_at(METADATA, started)(&e))?
        .with_endpoint(FlightEndpoint::new().with_ticket(ticket))
        .with_descriptor(descriptor);
    Ok(Response::new(info))
}

fn null_catalog_and_schema(batch: RecordBatch) -> Result<RecordBatch, Status> {
    let n = batch.num_rows();
    let mut cols: Vec<ArrayRef> = batch.columns().to_vec();
    cols[0] = new_null_array(&DataType::Utf8, n);
    cols[1] = new_null_array(&DataType::Utf8, n);
    RecordBatch::try_new(batch.schema(), cols).map_err(internal)
}

impl ReadService {
    pub fn new(engine: Arc<dyn QueryEngine>, limits: Limits) -> Self {
        Self {
            engine,
            gate: Arc::new(Gate::new(limits)),
        }
    }

    /// Permits held, not DuckDB threads, which can outlive a timeout briefly.
    pub fn active_probe(&self) -> impl Fn() -> usize + Send + Sync + 'static {
        let gate = Arc::clone(&self.gate);
        move || gate.in_use()
    }

    pub fn into_server(self) -> FlightServiceServer<Self> {
        FlightServiceServer::new(self)
    }

    async fn planned_schema(&self, sql: &str) -> Result<SchemaRef, (&'static str, ReadError)> {
        let checked = validate(sql).map_err(|e| (kind_of_sql(sql), e))?;
        let kind = kind_of(&checked);
        let _permit = self.gate.admit().map_err(|e| (kind, e.into()))?;
        let timeout = self.gate.limits().timeout;
        let planned = async {
            match &checked {
                Checked::Query(scoped) => self.engine.schema(scoped).await,
                Checked::Explain(scoped) => self
                    .engine
                    .explain(scoped)
                    .await
                    .map(|_| Arc::clone(&PLAN_SCHEMA)),
            }
        };
        tokio::time::timeout(timeout, planned)
            .await
            .map_err(|_| (kind, LimitError::TimedOut(timeout).into()))?
            .map_err(|e| (kind, e))
    }

    async fn statement_info(
        &self,
        sql: String,
        descriptor: FlightDescriptor,
    ) -> Result<Response<FlightInfo>, Status> {
        let started = Instant::now();
        let kind = kind_of_sql(&sql);
        let schema = self
            .planned_schema(&sql)
            .await
            .map_err(|(kind, e)| fail(kind, started, e))?;
        // The raw query, never the rewritten SQL: DoGet validates it again.
        let handle = TicketStatementQuery {
            statement_handle: sql.into_bytes().into(),
        };
        let ticket = Ticket::new(handle.as_any().encode_to_vec());
        let info = FlightInfo::new()
            .try_with_schema(&schema)
            .map_err(|e| internal_at(kind, started)(&e))?
            .with_endpoint(FlightEndpoint::new().with_ticket(ticket))
            .with_descriptor(descriptor);
        Ok(Response::new(info))
    }
}

type HandshakeStream = Pin<Box<dyn Stream<Item = Result<HandshakeResponse, Status>> + Send>>;

#[tonic::async_trait]
impl FlightSqlService for ReadService {
    type FlightService = Self;

    async fn do_handshake(
        &self,
        _request: Request<Streaming<HandshakeRequest>>,
    ) -> Result<Response<HandshakeStream>, Status> {
        // No authentication: any credentials succeed, and clients that expect a token get one.
        let body = futures::stream::iter([Ok(HandshakeResponse::default())]);
        let mut resp = Response::new(body.boxed() as HandshakeStream);
        resp.metadata_mut().insert(
            "authorization",
            tonic::metadata::MetadataValue::from_static("Bearer spurdb"),
        );
        Ok(resp)
    }

    async fn get_flight_info_statement(
        &self,
        query: CommandStatementQuery,
        request: Request<FlightDescriptor>,
    ) -> Result<Response<FlightInfo>, Status> {
        self.statement_info(query.query, request.into_inner()).await
    }

    async fn get_flight_info_prepared_statement(
        &self,
        cmd: CommandPreparedStatementQuery,
        request: Request<FlightDescriptor>,
    ) -> Result<Response<FlightInfo>, Status> {
        // A handle is client bytes: validated like a fresh statement.
        let sql = String::from_utf8(cmd.prepared_statement_handle.to_vec()).map_err(|_| {
            bad_request(
                QUERY,
                Instant::now(),
                "prepared statement handle is not UTF-8",
            )
        })?;
        self.statement_info(sql, request.into_inner()).await
    }

    async fn do_action_create_prepared_statement(
        &self,
        query: ActionCreatePreparedStatementRequest,
        _request: Request<Action>,
    ) -> Result<ActionCreatePreparedStatementResult, Status> {
        let started = Instant::now();
        if query.transaction_id.is_some() {
            return Err(bad_request(
                kind_of_sql(&query.query),
                started,
                "transactions are not supported",
            ));
        }
        let schema = self
            .planned_schema(&query.query)
            .await
            .map_err(|(kind, e)| fail(kind, started, e))?;
        let IpcMessage(dataset_schema) = SchemaAsIpc::new(&schema, &IpcWriteOptions::default())
            .try_into()
            .map_err(|e: arrow::error::ArrowError| {
                internal_at(kind_of_sql(&query.query), started)(&e)
            })?;
        Ok(ActionCreatePreparedStatementResult {
            prepared_statement_handle: query.query.into_bytes().into(),
            dataset_schema,
            parameter_schema: Default::default(),
        })
    }

    async fn do_action_close_prepared_statement(
        &self,
        _query: ActionClosePreparedStatementRequest,
        _request: Request<Action>,
    ) -> Result<(), Status> {
        Ok(())
    }

    async fn do_put_prepared_statement_query(
        &self,
        _query: CommandPreparedStatementQuery,
        _request: Request<PeekableFlightDataStream>,
    ) -> Result<DoPutPreparedStatementResult, Status> {
        Err(bad_request(
            QUERY,
            Instant::now(),
            "query parameters are not supported",
        ))
    }

    async fn get_flight_info_sql_info(
        &self,
        query: CommandGetSqlInfo,
        request: Request<FlightDescriptor>,
    ) -> Result<Response<FlightInfo>, Status> {
        let started = Instant::now();
        let schema = query.clone().into_builder(&SQL_INFO).schema();
        metadata_info(query, &schema, request.into_inner(), started)
    }

    async fn do_get_sql_info(
        &self,
        query: CommandGetSqlInfo,
        _request: Request<Ticket>,
    ) -> Result<Response<DoGetStream>, Status> {
        let started = Instant::now();
        meta(
            started,
            query
                .into_builder(&SQL_INFO)
                .build()
                .map(one_batch)
                .map_err(internal),
        )
    }

    async fn get_flight_info_catalogs(
        &self,
        query: CommandGetCatalogs,
        request: Request<FlightDescriptor>,
    ) -> Result<Response<FlightInfo>, Status> {
        let started = Instant::now();
        let schema = query.into_builder().schema();
        metadata_info(query, &schema, request.into_inner(), started)
    }

    async fn do_get_catalogs(
        &self,
        query: CommandGetCatalogs,
        _request: Request<Ticket>,
    ) -> Result<Response<DoGetStream>, Status> {
        let started = Instant::now();
        meta(
            started,
            query
                .into_builder()
                .build()
                .map(one_batch)
                .map_err(internal),
        )
    }

    async fn get_flight_info_schemas(
        &self,
        query: CommandGetDbSchemas,
        request: Request<FlightDescriptor>,
    ) -> Result<Response<FlightInfo>, Status> {
        let started = Instant::now();
        let schema = query.clone().into_builder().schema();
        metadata_info(query, &schema, request.into_inner(), started)
    }

    async fn do_get_schemas(
        &self,
        query: CommandGetDbSchemas,
        _request: Request<Ticket>,
    ) -> Result<Response<DoGetStream>, Status> {
        let started = Instant::now();
        meta(
            started,
            query
                .into_builder()
                .build()
                .map(one_batch)
                .map_err(internal),
        )
    }

    async fn get_flight_info_table_types(
        &self,
        query: CommandGetTableTypes,
        request: Request<FlightDescriptor>,
    ) -> Result<Response<FlightInfo>, Status> {
        let started = Instant::now();
        let schema = query.into_builder().schema();
        metadata_info(query, &schema, request.into_inner(), started)
    }

    async fn do_get_table_types(
        &self,
        query: CommandGetTableTypes,
        _request: Request<Ticket>,
    ) -> Result<Response<DoGetStream>, Status> {
        let started = Instant::now();
        let mut b = query.into_builder();
        b.append(TABLE_TYPE);
        meta(started, b.build().map(one_batch).map_err(internal))
    }

    async fn get_flight_info_tables(
        &self,
        query: CommandGetTables,
        request: Request<FlightDescriptor>,
    ) -> Result<Response<FlightInfo>, Status> {
        let started = Instant::now();
        let schema = query.clone().into_builder().schema();
        metadata_info(query, &schema, request.into_inner(), started)
    }

    async fn do_get_tables(
        &self,
        query: CommandGetTables,
        _request: Request<Ticket>,
    ) -> Result<Response<DoGetStream>, Status> {
        let started = Instant::now();
        let mut b = query.into_builder();
        for name in self.engine.relations() {
            let table_schema = if !b.include_schema() {
                Arc::new(Schema::empty())
            } else {
                match self.planned_schema(&format!("SELECT * FROM {name}")).await {
                    Ok(schema) => schema,
                    Err((_, e)) if name == TABLE || matches!(e, ReadError::Limit(_)) => {
                        return Err(fail(METADATA, started, e))
                    }
                    // An eval table that cannot be read must not hide the traces listing.
                    Err((_, e)) => {
                        tracing::warn!(error = %e, "{name} left out of the table listing");
                        continue;
                    }
                }
            };
            b.append("", "", name, TABLE_TYPE, &table_schema)
                .map_err(internal)?;
        }
        let built = b
            .build()
            .map_err(internal)
            .and_then(null_catalog_and_schema);
        meta(started, built.map(one_batch))
    }

    async fn do_get_statement(
        &self,
        ticket: TicketStatementQuery,
        _request: Request<Ticket>,
    ) -> Result<Response<DoGetStream>, Status> {
        let started = Instant::now();
        let sql = std::str::from_utf8(&ticket.statement_handle)
            .map_err(|_| bad_request(QUERY, started, "statement handle is not UTF-8"))?;
        // A ticket is client bytes: validate again.
        let checked = validate(sql).map_err(|e| fail(kind_of_sql(sql), started, e))?;
        let mut call = Call::new(kind_of(&checked), started);
        let permit = self.gate.admit().map_err(|e| call.fail(e.into()))?;
        let engine = &self.engine;
        let query = async {
            match &checked {
                Checked::Query(scoped) => engine.query(scoped).await,
                Checked::Explain(scoped) => {
                    let batch = plan_batch(engine.explain(scoped).await?)?;
                    Ok(QueryResult {
                        schema: batch.schema(),
                        batches: futures::stream::once(async { Ok(batch) }).boxed(),
                    })
                }
            }
        };
        let result = run(query, permit, self.gate.limits())
            .await
            .map_err(|e| call.fail(e))?;
        let batches = call
            .track(result.batches)
            .map_err(|e| FlightError::Tonic(Box::new(to_status(e))));
        let stream = FlightDataEncoderBuilder::new()
            .with_schema(result.schema)
            .build(batches)
            .map_err(Status::from);
        Ok(Response::new(stream.boxed()))
    }

    async fn register_sql_info(&self, _id: i32, _result: &SqlInfo) {}
}

#[cfg(test)]
mod tests {
    use super::*;

    struct Broken;

    #[async_trait::async_trait]
    impl QueryEngine for Broken {
        async fn schema(&self, _: &str) -> Result<SchemaRef, ReadError> {
            Err(ReadError::Internal(
                "duckdb: s3 secret missing at /etc/secret".into(),
            ))
        }
        async fn query(&self, _: &str) -> Result<QueryResult, ReadError> {
            Err(ReadError::Internal(
                "duckdb: s3 secret missing at /etc/secret".into(),
            ))
        }
        async fn explain(&self, _: &str) -> Result<String, ReadError> {
            Err(ReadError::Internal(
                "duckdb: s3 secret missing at /etc/secret".into(),
            ))
        }
    }

    #[test]
    fn an_internal_error_reaches_the_client_as_query_failed() {
        let status = to_status(ReadError::Internal(
            "duckdb: s3 secret missing at /etc/secret".into(),
        ));
        assert_eq!(status.code(), tonic::Code::Internal);
        assert_eq!(status.message(), "query failed");
    }

    #[test]
    fn the_service_builds_over_any_engine() {
        let _ = ReadService::new(Arc::new(Broken), Limits::default()).into_server();
    }

    #[derive(Default)]
    struct Recording(std::sync::Mutex<Vec<String>>);

    impl Recording {
        fn seen(&self) -> Vec<String> {
            self.0.lock().unwrap().clone()
        }
    }

    fn planned() -> SchemaRef {
        Arc::new(Schema::new(vec![arrow::datatypes::Field::new(
            "span_id",
            DataType::Utf8,
            false,
        )]))
    }

    #[async_trait::async_trait]
    impl QueryEngine for Recording {
        async fn schema(&self, sql: &str) -> Result<SchemaRef, ReadError> {
            self.0.lock().unwrap().push(sql.to_string());
            Ok(planned())
        }
        async fn query(&self, _: &str) -> Result<QueryResult, ReadError> {
            unreachable!("unit tests never execute")
        }
        async fn explain(&self, sql: &str) -> Result<String, ReadError> {
            self.0.lock().unwrap().push(sql.to_string());
            Ok("PLAN".into())
        }
    }

    fn service() -> (ReadService, Arc<Recording>) {
        let engine = Arc::new(Recording::default());
        (ReadService::new(engine.clone(), Limits::default()), engine)
    }

    fn as_key<T>(msg: T, cred: Option<&str>) -> Request<T> {
        use base64::Engine;
        let mut req = Request::new(msg);
        if let Some(cred) = cred {
            let b64 = base64::engine::general_purpose::STANDARD.encode(cred);
            req.metadata_mut()
                .insert("authorization", format!("Basic {b64}").parse().unwrap());
        }
        req
    }

    const A: Option<&str> = Some("pka:ska");
    const B: Option<&str> = Some("pkb:skb");
    /// What the policy turns every `traces` reference into before the engine sees it.
    const WRAPPED: &str = "(SELECT * FROM traces)";

    fn prepare_req(sql: &str) -> ActionCreatePreparedStatementRequest {
        ActionCreatePreparedStatementRequest {
            query: sql.into(),
            transaction_id: None,
        }
    }

    async fn batches(resp: Response<DoGetStream>) -> Vec<RecordBatch> {
        arrow_flight::decode::FlightRecordBatchStream::new_from_flight_data(
            resp.into_inner().map_err(FlightError::from),
        )
        .try_collect()
        .await
        .expect("decode")
    }

    #[tokio::test]
    async fn prepare_hands_back_the_raw_query_and_its_scoped_schema() {
        let (svc, engine) = service();
        let sql = "SELECT span_id FROM traces";
        let res = svc
            .do_action_create_prepared_statement(prepare_req(sql), as_key(Action::default(), A))
            .await
            .expect("prepare");
        assert_eq!(&res.prepared_statement_handle[..], sql.as_bytes());
        assert_eq!(
            Schema::try_from(IpcMessage(res.dataset_schema)).unwrap(),
            *planned()
        );
        assert!(res.parameter_schema.is_empty());
        let seen = engine.seen();
        assert!(seen[0].contains(WRAPPED), "{seen:?}");
    }

    #[tokio::test]
    async fn prepare_refuses_a_transaction() {
        let (svc, engine) = service();
        let mut req = prepare_req("SELECT span_id FROM traces");
        req.transaction_id = Some(b"tx".to_vec().into());
        let err = svc
            .do_action_create_prepared_statement(req, as_key(Action::default(), A))
            .await
            .unwrap_err();
        assert_eq!(err.code(), tonic::Code::InvalidArgument);
        assert!(engine.seen().is_empty());
    }

    #[tokio::test]
    async fn prepare_refuses_a_non_select_before_the_engine_sees_it() {
        let (svc, engine) = service();
        for sql in [
            "COPY traces TO '/tmp/x.csv'",
            "SELECT * FROM read_csv('/etc/passwd')",
        ] {
            let err = svc
                .do_action_create_prepared_statement(prepare_req(sql), as_key(Action::default(), A))
                .await
                .unwrap_err();
            assert_eq!(err.code(), tonic::Code::InvalidArgument, "{sql}");
        }
        assert!(engine.seen().is_empty());
    }

    #[tokio::test]
    async fn a_prepare_failure_names_no_engine() {
        let svc = ReadService::new(Arc::new(Broken), Limits::default());
        let err = svc
            .do_action_create_prepared_statement(
                prepare_req("SELECT span_id FROM traces"),
                as_key(Action::default(), A),
            )
            .await
            .unwrap_err();
        assert_eq!(err.message(), "query failed");
    }

    fn prepared(sql: &str) -> CommandPreparedStatementQuery {
        CommandPreparedStatementQuery {
            prepared_statement_handle: sql.as_bytes().to_vec().into(),
        }
    }

    #[tokio::test]
    async fn a_prepared_handle_is_validated_again_and_do_get_gets_raw_sql() {
        let (svc, engine) = service();
        let sql = "SELECT span_id FROM traces";
        let info = svc
            .get_flight_info_prepared_statement(
                prepared(sql),
                as_key(FlightDescriptor::default(), B),
            )
            .await
            .expect("info")
            .into_inner();
        let seen = engine.seen();
        assert!(seen[0].contains(WRAPPED), "{seen:?}");
        let ticket = info.endpoint[0].ticket.clone().unwrap();
        let any = arrow_flight::sql::Any::decode(ticket.ticket).unwrap();
        let t: TicketStatementQuery = any.unpack().unwrap().expect("a statement ticket");
        assert_eq!(
            &t.statement_handle[..],
            sql.as_bytes(),
            "DoGet gets raw SQL"
        );
    }

    #[tokio::test]
    async fn a_forged_prepared_handle_is_validated() {
        let (svc, engine) = service();
        for sql in [
            "COPY traces TO '/tmp/x.csv'",
            "SELECT * FROM read_csv('/etc/passwd')",
        ] {
            let err = svc
                .get_flight_info_prepared_statement(
                    prepared(sql),
                    as_key(FlightDescriptor::default(), A),
                )
                .await
                .unwrap_err();
            assert_eq!(err.code(), tonic::Code::InvalidArgument, "{sql}");
        }
        assert!(engine.seen().is_empty());
    }

    #[tokio::test]
    async fn every_rpc_ignores_a_missing_or_wrong_credential() {
        let (svc, _) = service();
        for cred in [None, Some("pka:wrong")] {
            let ok = |r: Result<(), Status>| r.unwrap_or_else(|e| panic!("{cred:?}: {e}"));
            let d = || as_key(FlightDescriptor::default(), cred);
            let t = || as_key(Ticket::default(), cred);
            let a = || as_key(Action::default(), cred);
            let sel = "SELECT span_id FROM traces";
            ok(svc
                .do_action_create_prepared_statement(prepare_req(sel), a())
                .await
                .map(|_| ()));
            ok(svc
                .do_action_close_prepared_statement(Default::default(), a())
                .await);
            ok(svc
                .get_flight_info_prepared_statement(prepared(sel), d())
                .await
                .map(|_| ()));
            ok(svc
                .get_flight_info_sql_info(Default::default(), d())
                .await
                .map(|_| ()));
            ok(svc
                .do_get_sql_info(Default::default(), t())
                .await
                .map(|_| ()));
            ok(svc
                .get_flight_info_catalogs(Default::default(), d())
                .await
                .map(|_| ()));
            ok(svc
                .do_get_catalogs(Default::default(), t())
                .await
                .map(|_| ()));
            ok(svc
                .get_flight_info_schemas(Default::default(), d())
                .await
                .map(|_| ()));
            ok(svc
                .do_get_schemas(Default::default(), t())
                .await
                .map(|_| ()));
            ok(svc
                .get_flight_info_table_types(Default::default(), d())
                .await
                .map(|_| ()));
            ok(svc
                .do_get_table_types(Default::default(), t())
                .await
                .map(|_| ()));
            ok(svc
                .get_flight_info_tables(Default::default(), d())
                .await
                .map(|_| ()));
            ok(svc.do_get_tables(Default::default(), t()).await.map(|_| ()));
        }
    }

    fn sql_info_strings(b: &RecordBatch) -> std::collections::HashMap<u32, String> {
        use arrow::array::{AsArray, UnionArray};
        let names = b.column(0).as_primitive::<arrow::datatypes::UInt32Type>();
        let values = b.column(1).as_any().downcast_ref::<UnionArray>().unwrap();
        (0..b.num_rows())
            .filter(|&i| values.type_id(i) == 0)
            .map(|i| {
                let v = values.value(i);
                (names.value(i), v.as_string::<i32>().value(0).to_string())
            })
            .collect()
    }

    #[tokio::test]
    async fn sql_info_reports_spurdb() {
        let (svc, _) = service();
        let b = batches(
            svc.do_get_sql_info(Default::default(), as_key(Ticket::default(), A))
                .await
                .unwrap(),
        )
        .await;
        let info = sql_info_strings(&b[0]);
        assert_eq!(info[&(SqlInfo::FlightSqlServerName as u32)], "spurdb");
        assert_eq!(info[&(SqlInfo::SqlIdentifierQuoteChar as u32)], "\"");
        assert!(
            info.values().all(|v| !v.to_lowercase().contains("duckdb")),
            "{info:?}"
        );
    }

    fn tables(include_schema: bool) -> CommandGetTables {
        CommandGetTables {
            include_schema,
            ..Default::default()
        }
    }

    async fn get_tables(svc: &ReadService, cmd: CommandGetTables) -> Vec<RecordBatch> {
        batches(
            svc.do_get_tables(cmd, as_key(Ticket::default(), A))
                .await
                .unwrap(),
        )
        .await
    }

    #[tokio::test]
    async fn get_tables_lists_traces_unqualified_with_its_scoped_schema() {
        use arrow::array::{Array, AsArray};
        let (svc, engine) = service();
        let b = get_tables(&svc, tables(true)).await;
        let b = &b[0];
        assert_eq!(b.num_rows(), 1);
        assert!(
            b.column(0).is_null(0) && b.column(1).is_null(0),
            "catalog, schema"
        );
        assert_eq!(b.column(2).as_string::<i32>().value(0), "traces");
        assert_eq!(b.column(3).as_string::<i32>().value(0), "TABLE");
        let ipc = b.column(4).as_binary::<i32>().value(0).to_vec();
        assert_eq!(
            Schema::try_from(IpcMessage(ipc.into())).unwrap(),
            *planned()
        );
        let seen = engine.seen();
        assert!(seen[0].contains(WRAPPED), "{seen:?}");
    }

    /// Serves `scores` too; its schema fails to plan when the table cannot be read.
    struct WithScores {
        readable: bool,
        busy: bool,
    }

    #[async_trait::async_trait]
    impl QueryEngine for WithScores {
        async fn schema(&self, sql: &str) -> Result<SchemaRef, ReadError> {
            if sql.contains("scores_rows") && self.busy {
                return Err(LimitError::Busy.into());
            }
            if sql.contains("scores_rows") && !self.readable {
                return Err(ReadError::Internal("unavailable".into()));
            }
            Ok(planned())
        }
        async fn query(&self, _: &str) -> Result<QueryResult, ReadError> {
            unreachable!("unit tests never execute")
        }
        async fn explain(&self, _: &str) -> Result<String, ReadError> {
            unreachable!("unit tests never explain")
        }
        fn relations(&self) -> Vec<&'static str> {
            vec!["traces", "scores"]
        }
    }

    #[tokio::test]
    async fn get_tables_lists_scores_unless_it_cannot_be_read() {
        use arrow::array::AsArray;
        for (readable, want) in [(true, vec!["scores", "traces"]), (false, vec!["traces"])] {
            let engine = WithScores {
                readable,
                busy: false,
            };
            let svc = ReadService::new(Arc::new(engine), Limits::default());
            let names: Vec<String> = get_tables(&svc, tables(true))
                .await
                .iter()
                .flat_map(|b| {
                    let c = b.column(2).as_string::<i32>();
                    (0..b.num_rows())
                        .map(|i| c.value(i).to_string())
                        .collect::<Vec<_>>()
                })
                .collect();
            assert_eq!(names, want, "readable: {readable}");
        }
        let busy = WithScores {
            readable: true,
            busy: true,
        };
        let svc = ReadService::new(Arc::new(busy), Limits::default());
        let err = svc
            .do_get_tables(tables(true), as_key(Ticket::default(), A))
            .await
            .err()
            .expect("a busy server fails the listing rather than leaving scores out");
        assert_eq!(err.code(), tonic::Code::ResourceExhausted, "{err}");
    }

    #[tokio::test]
    async fn get_tables_honours_its_filters() {
        let (svc, engine) = service();
        let rows = |cmd| {
            let svc = &svc;
            async move {
                get_tables(svc, cmd)
                    .await
                    .iter()
                    .map(|b| b.num_rows())
                    .sum::<usize>()
            }
        };
        assert_eq!(rows(tables(false)).await, 1);
        assert!(engine.seen().is_empty(), "no schema asked, none planned");
        let mut c = tables(false);
        c.table_name_filter_pattern = Some("tr%".into());
        assert_eq!(rows(c.clone()).await, 1);
        c.table_name_filter_pattern = Some("sp%".into());
        assert_eq!(rows(c.clone()).await, 0);
        c.table_name_filter_pattern = Some("nope%".into());
        assert_eq!(rows(c).await, 0);
        let mut c = tables(false);
        c.table_types = vec!["VIEW".into()];
        assert_eq!(rows(c.clone()).await, 0);
        c.table_types.push("TABLE".into());
        assert_eq!(rows(c).await, 1);
        let mut c = tables(false);
        c.catalog = Some("main".into());
        assert_eq!(rows(c).await, 0, "no catalog to qualify with");
        let mut c = tables(false);
        c.db_schema_filter_pattern = Some("main".into());
        assert_eq!(rows(c).await, 0, "no schema to qualify with");
    }

    #[tokio::test]
    async fn catalogs_and_schemas_are_empty_and_the_one_type_is_table() {
        use arrow::array::AsArray;
        let (svc, _) = service();
        let rows = |b: Vec<RecordBatch>| b.iter().map(|b| b.num_rows()).sum::<usize>();
        let t = || as_key(Ticket::default(), A);
        assert_eq!(
            rows(batches(svc.do_get_catalogs(Default::default(), t()).await.unwrap()).await),
            0
        );
        assert_eq!(
            rows(batches(svc.do_get_schemas(Default::default(), t()).await.unwrap()).await),
            0
        );
        let types = batches(
            svc.do_get_table_types(Default::default(), t())
                .await
                .unwrap(),
        )
        .await;
        assert_eq!(rows(types.clone()), 1);
        assert_eq!(types[0].column(0).as_string::<i32>().value(0), "TABLE");
    }

    struct Hanging;

    #[async_trait::async_trait]
    impl QueryEngine for Hanging {
        async fn schema(&self, _: &str) -> Result<SchemaRef, ReadError> {
            std::future::pending().await
        }
        async fn query(&self, _: &str) -> Result<QueryResult, ReadError> {
            std::future::pending().await
        }
        async fn explain(&self, _: &str) -> Result<String, ReadError> {
            std::future::pending().await
        }
    }

    fn hanging(limits: Limits) -> Arc<ReadService> {
        Arc::new(ReadService::new(Arc::new(Hanging), limits))
    }

    async fn plan(svc: &ReadService) -> Status {
        let cmd = CommandStatementQuery {
            query: "SELECT span_id FROM traces".into(),
            transaction_id: None,
        };
        svc.get_flight_info_statement(cmd, as_key(FlightDescriptor::default(), A))
            .await
            .unwrap_err()
    }

    #[tokio::test]
    async fn planning_times_out_and_returns_its_permit() {
        let svc = hanging(Limits {
            timeout: std::time::Duration::from_millis(100),
            max_concurrent: 1,
            ..Limits::default()
        });
        for _ in 0..2 {
            let err = plan(&svc).await;
            assert_eq!(err.code(), tonic::Code::DeadlineExceeded, "{err}");
            assert_eq!(err.message(), "query exceeded the 100ms limit");
        }
        assert_eq!(svc.gate.in_use(), 0);
    }

    #[tokio::test]
    async fn a_full_gate_refuses_engine_calls_but_not_static_metadata() {
        let svc = hanging(Limits {
            max_concurrent: 1,
            ..Limits::default()
        });
        let holder = {
            let svc = Arc::clone(&svc);
            tokio::spawn(async move {
                svc.do_action_create_prepared_statement(
                    prepare_req("SELECT span_id FROM traces"),
                    as_key(Action::default(), A),
                )
                .await
                .map(drop)
            })
        };
        let admitted = async {
            while svc.gate.in_use() == 0 {
                tokio::task::yield_now().await;
            }
        };
        tokio::time::timeout(std::time::Duration::from_secs(5), admitted)
            .await
            .expect("a planning prepare holds a permit");
        let busy =
            |s: Status| s.code() == tonic::Code::ResourceExhausted && s.message() == BUSY_MESSAGE;
        assert!(busy(plan(&svc).await));
        let err = svc
            .do_get_tables(tables(true), as_key(Ticket::default(), A))
            .await
            .map(drop)
            .unwrap_err();
        assert!(
            busy(err),
            "GetTables with a schema plans, so it needs a permit"
        );
        get_tables(&svc, tables(false)).await;
        let t = || as_key(Ticket::default(), A);
        svc.do_get_catalogs(Default::default(), t())
            .await
            .expect("no engine");
        svc.do_get_sql_info(Default::default(), t())
            .await
            .expect("no engine");
        holder.abort();
        let _ = holder.await;
        assert_eq!(svc.gate.in_use(), 0, "an abandoned prepare kept its permit");
    }

    fn statement(sql: &str) -> CommandStatementQuery {
        CommandStatementQuery {
            query: sql.into(),
            transaction_id: None,
        }
    }

    fn ticket_of(info: &FlightInfo) -> TicketStatementQuery {
        let ticket = info.endpoint[0].ticket.clone().unwrap();
        let any = arrow_flight::sql::Any::decode(ticket.ticket).unwrap();
        any.unpack().unwrap().expect("a statement ticket")
    }

    #[tokio::test]
    async fn explain_plans_the_scoped_select_and_serves_one_plan_row() {
        use arrow::array::AsArray;
        let (svc, engine) = service();
        let sql = "EXPLAIN SELECT span_id FROM traces";
        let info = svc
            .get_flight_info_statement(statement(sql), as_key(FlightDescriptor::default(), A))
            .await
            .expect("info")
            .into_inner();
        assert_eq!(
            Schema::try_from(info.clone()).unwrap(),
            **PLAN_SCHEMA,
            "FlightInfo carries the plan schema"
        );
        let t = ticket_of(&info);
        assert_eq!(
            &t.statement_handle[..],
            sql.as_bytes(),
            "DoGet gets raw SQL"
        );
        let b = batches(
            svc.do_get_statement(t, as_key(Ticket::default(), B))
                .await
                .expect("do_get"),
        )
        .await;
        assert_eq!(b.len(), 1);
        assert_eq!(b[0].schema(), *PLAN_SCHEMA);
        assert_eq!(b[0].num_rows(), 1);
        assert_eq!(b[0].column(0).as_string::<i32>().value(0), "PLAN");
        let seen = engine.seen();
        assert_eq!(seen.len(), 2, "{seen:?}");
        assert!(seen.iter().all(|s| s.contains(WRAPPED)), "{seen:?}");
        assert!(
            seen.iter().all(|s| !s.to_uppercase().contains("EXPLAIN")),
            "the engine gets the inner SELECT: {seen:?}"
        );
    }

    #[tokio::test]
    async fn an_explain_that_is_not_plain_never_reaches_the_engine() {
        let (svc, engine) = service();
        for sql in [
            "EXPLAIN ANALYZE SELECT span_id FROM traces",
            "EXPLAIN SELECT * FROM read_csv('/etc/passwd')",
        ] {
            let err = svc
                .get_flight_info_statement(statement(sql), as_key(FlightDescriptor::default(), A))
                .await
                .unwrap_err();
            assert_eq!(err.code(), tonic::Code::InvalidArgument, "{sql}");
            let t = TicketStatementQuery {
                statement_handle: sql.as_bytes().to_vec().into(),
            };
            let err = svc
                .do_get_statement(t, as_key(Ticket::default(), A))
                .await
                .map(drop)
                .unwrap_err();
            assert_eq!(err.code(), tonic::Code::InvalidArgument, "{sql}");
        }
        assert!(engine.seen().is_empty());
    }

    #[tokio::test]
    async fn explain_times_out_and_returns_its_permit() {
        let svc = hanging(Limits {
            timeout: std::time::Duration::from_millis(100),
            max_concurrent: 1,
            ..Limits::default()
        });
        let sql = "EXPLAIN SELECT span_id FROM traces";
        async fn within<T>(f: impl std::future::Future<Output = T>) -> T {
            tokio::time::timeout(std::time::Duration::from_secs(5), f)
                .await
                .expect("the server's timeout must fire")
        }
        for _ in 0..2 {
            let err =
                within(svc.get_flight_info_statement(
                    statement(sql),
                    as_key(FlightDescriptor::default(), A),
                ))
                .await
                .unwrap_err();
            assert_eq!(err.code(), tonic::Code::DeadlineExceeded, "{err}");
            let t = TicketStatementQuery {
                statement_handle: sql.as_bytes().to_vec().into(),
            };
            let err = within(svc.do_get_statement(t, as_key(Ticket::default(), A)))
                .await
                .map(drop)
                .unwrap_err();
            assert_eq!(err.code(), tonic::Code::DeadlineExceeded, "{err}");
        }
        assert_eq!(svc.gate.in_use(), 0);
    }

    struct Rows {
        rows: usize,
        batches: usize,
    }

    #[async_trait::async_trait]
    impl QueryEngine for Rows {
        async fn schema(&self, _: &str) -> Result<SchemaRef, ReadError> {
            Ok(planned())
        }
        async fn query(&self, _: &str) -> Result<QueryResult, ReadError> {
            let batch = RecordBatch::try_new(
                planned(),
                vec![Arc::new(StringArray::from(vec!["s"; self.rows]))],
            )
            .unwrap();
            let items: Vec<_> = (0..self.batches).map(|_| Ok(batch.clone())).collect();
            Ok(QueryResult {
                schema: planned(),
                batches: futures::stream::iter(items).boxed(),
            })
        }
        async fn explain(&self, _: &str) -> Result<String, ReadError> {
            Ok("PLAN".into())
        }
    }

    fn rows_service(rows: usize, batches: usize, limits: Limits) -> ReadService {
        ReadService::new(Arc::new(Rows { rows, batches }), limits)
    }

    fn ticket_for(sql: &str) -> TicketStatementQuery {
        TicketStatementQuery {
            statement_handle: sql.as_bytes().to_vec().into(),
        }
    }

    use crate::query_service::metrics::testing::{run, Capture};

    const SEL: &str = "SELECT span_id FROM traces";

    fn q(kind: &str, outcome: &str) -> String {
        format!("spurdb_read_queries_total{{kind={kind},outcome={outcome}}}")
    }

    #[test]
    fn an_ok_query_and_a_rejected_one_count_under_their_own_outcome() {
        let cap = Capture::default();
        run(&cap, async {
            let svc = rows_service(3, 1, Limits::default());
            let b = batches(
                svc.do_get_statement(ticket_for(SEL), as_key(Ticket::default(), A))
                    .await
                    .expect("do_get"),
            )
            .await;
            assert_eq!(b[0].num_rows(), 3);
            let err = svc
                .do_get_statement(
                    ticket_for("COPY traces TO '/tmp/x.csv'"),
                    as_key(Ticket::default(), A),
                )
                .await
                .map(drop)
                .unwrap_err();
            assert_eq!(err.code(), tonic::Code::InvalidArgument);
        });
        assert_eq!(
            cap.counter(&q("query", "ok")),
            1,
            "{:?}",
            cap.counter_names()
        );
        assert_eq!(cap.counter(&q("query", "rejected")), 1);
        assert_eq!(cap.counter("spurdb_read_rows_total{}"), 3);
        assert_eq!(
            cap.observations("spurdb_read_query_seconds{kind=query,outcome=ok}"),
            1
        );
    }

    #[test]
    fn a_planning_failure_is_counted() {
        let cap = Capture::default();
        run(&cap, async {
            let (svc, _) = service();
            svc.get_flight_info_statement(
                statement("COPY traces TO '/tmp/x.csv'"),
                as_key(FlightDescriptor::default(), A),
            )
            .await
            .unwrap_err();
        });
        assert_eq!(cap.counter(&q("query", "rejected")), 1);
    }

    #[test]
    fn explain_and_metadata_calls_carry_their_own_kind() {
        let cap = Capture::default();
        run(&cap, async {
            let svc = rows_service(1, 1, Limits::default());
            batches(
                svc.do_get_statement(
                    ticket_for("EXPLAIN SELECT span_id FROM traces"),
                    as_key(Ticket::default(), A),
                )
                .await
                .expect("explain"),
            )
            .await;
            batches(
                svc.do_get_catalogs(Default::default(), as_key(Ticket::default(), A))
                    .await
                    .expect("catalogs"),
            )
            .await;
        });
        assert_eq!(cap.counter(&q("explain", "ok")), 1);
        assert_eq!(cap.counter(&q("metadata", "ok")), 1);
        assert_eq!(cap.counter(&q("query", "ok")), 0);
    }

    #[test]
    fn an_explain_that_fails_validation_counts_as_explain() {
        let cap = Capture::default();
        run(&cap, async {
            let svc = rows_service(1, 1, Limits::default());
            let bad = "/* c */ EXPLAIN COPY traces TO '/tmp/x.csv'";
            svc.do_get_statement(ticket_for(bad), as_key(Ticket::default(), A))
                .await
                .map(drop)
                .unwrap_err();
            svc.get_flight_info_statement(statement(bad), as_key(FlightDescriptor::default(), A))
                .await
                .unwrap_err();
            svc.get_flight_info_statement(
                statement("/* EXPLAIN */ COPY traces TO '/tmp/x.csv'"),
                as_key(FlightDescriptor::default(), A),
            )
            .await
            .unwrap_err();
        });
        assert_eq!(
            cap.counter(&q("explain", "rejected")),
            2,
            "{:?}",
            cap.counter_names()
        );
        assert_eq!(cap.counter(&q("query", "rejected")), 1);
    }

    #[test]
    fn a_row_cap_hit_mid_stream_counts_as_row_cap_not_ok() {
        let cap = Capture::default();
        run(&cap, async {
            let svc = rows_service(
                4,
                3,
                Limits {
                    max_rows: 5,
                    ..Limits::default()
                },
            );
            let resp = svc
                .do_get_statement(ticket_for(SEL), as_key(Ticket::default(), A))
                .await
                .expect("do_get");
            let res: Result<Vec<_>, _> = resp.into_inner().try_collect().await;
            assert!(res.is_err(), "the cap must end the stream in an error");
        });
        assert_eq!(cap.counter(&q("query", "row_cap")), 1);
        assert_eq!(cap.counter(&q("query", "ok")), 0);
        assert_eq!(cap.counter("spurdb_read_rows_total{}"), 4);
    }

    #[test]
    fn a_stream_dropped_before_its_end_is_cancelled_not_ok() {
        let cap = Capture::default();
        run(&cap, async {
            let svc = rows_service(1, 3, Limits::default());
            let mut resp = svc
                .do_get_statement(ticket_for(SEL), as_key(Ticket::default(), A))
                .await
                .expect("do_get")
                .into_inner();
            resp.next().await;
            drop(resp);
        });
        assert_eq!(cap.counter(&q("query", "cancelled")), 1);
        assert_eq!(cap.counter(&q("query", "ok")), 0);
    }

    #[test]
    fn outcome_agrees_with_the_status_mapping() {
        use crate::query_service::execution_limits::LimitError::*;
        let d = std::time::Duration::from_secs(1);
        for (e, outcome, code) in [
            (
                ReadError::Rejected("x".into()),
                "rejected",
                tonic::Code::InvalidArgument,
            ),
            (
                ReadError::InvalidQuery("x".into()),
                "invalid",
                tonic::Code::InvalidArgument,
            ),
            (
                ReadError::Internal("x".into()),
                "internal",
                tonic::Code::Internal,
            ),
            (Busy.into(), "busy", tonic::Code::ResourceExhausted),
            (TimedOut(d).into(), "timeout", tonic::Code::DeadlineExceeded),
            (
                TooManyRows(1).into(),
                "row_cap",
                tonic::Code::ResourceExhausted,
            ),
        ] {
            assert_eq!(super::outcome(&e), outcome);
            assert_eq!(to_status(e).code(), code, "{outcome}");
        }
    }

    #[test]
    fn a_post_plan_internal_exit_is_counted_and_stays_opaque() {
        let cap = Capture::default();
        let status = ::metrics::with_local_recorder(&cap, || {
            internal_at(QUERY, Instant::now())(&"ipc: boom at /etc/secret")
        });
        assert_eq!(status.message(), "query failed");
        assert_eq!(cap.counter(&q("query", "internal")), 1);
    }
}
