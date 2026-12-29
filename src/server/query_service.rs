// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::sync::Arc;

use crate::common::catalog::{catalog_from_config, check_table_location};
use crate::common::config::{read_config_from_env, ReadSource};
use crate::dashboard::config::ui_config_from_env;
use crate::dashboard::{AppState, Prices, ReadClient};
use crate::query_service::duckdb_engine::{DuckDbEngine, Source};
use crate::query_service::execution_limits::Limits;
use crate::query_service::flight_sql_service::ReadService;
use iceberg::{NamespaceIdent, TableIdent};
use tokio::net::TcpListener;
use tokio::sync::watch;
use tokio::task::JoinSet;

pub struct Reader {
    flight: tonic::transport::server::Router,
    flight_listener: TcpListener,
    http: Vec<(TcpListener, axum::Router)>,
}

pub async fn prepare(
    storage_path: &str,
    metrics: metrics_exporter_prometheus::PrometheusHandle,
) -> super::Result<Reader> {
    let cfg = read_config_from_env(storage_path)?;
    let ui = ui_config_from_env()?;
    let flight_listener = TcpListener::bind(&cfg.addr).await?;
    let read_metrics = TcpListener::bind(&cfg.metrics_addr).await?;
    let dashboard = TcpListener::bind(&ui.addr).await?;
    let dashboard_metrics = TcpListener::bind(&ui.metrics_addr).await?;
    let read_url = local_read_url(flight_listener.local_addr()?);
    let read = ReadClient::connect(&read_url)
        .await?
        .with_timeout(ui.read_timeout);
    let prices = Prices::load(ui.model_prices.as_deref())?;
    let mut state = AppState::new(Arc::new(read), Arc::new(prices));
    state.evals = matches!(cfg.source, ReadSource::Iceberg(_));
    let source = match cfg.source {
        ReadSource::Iceberg(ice) => {
            tracing::info!(iceberg = %ice.describe(), "iceberg source");
            let catalog = catalog_from_config(&ice).await?;
            let table = TableIdent::new(
                NamespaceIdent::new(ice.namespace.clone()),
                ice.table.clone(),
            );
            let loaded = catalog.load_table(&table).await?;
            check_table_location(&loaded, ice.table_location().as_deref())?;
            Source::Iceberg {
                catalog,
                table,
                eval_dir: ice.eval_dir(),
            }
        }
        ReadSource::Parquet { location } => Source::Parquet { location },
    };
    let engine = Arc::new(DuckDbEngine::new_with_schema(source, cfg.schema_version).await?);
    let limits = Limits {
        timeout: cfg.query_timeout,
        max_rows: cfg.max_rows,
        max_concurrent: cfg.max_concurrent,
    };
    let service = ReadService::new(engine, limits);
    let http = vec![
        (
            read_metrics,
            crate::query_service::metrics::router(metrics.clone(), service.active_probe()),
        ),
        (dashboard, crate::dashboard::router(state)),
        (dashboard_metrics, crate::dashboard::metrics_router(metrics)),
    ];
    let flight = tonic::transport::Server::builder().add_service(service.into_server());
    tracing::info!(read = %flight_listener.local_addr()?, ui = %ui.addr, "read and dashboard listening");
    Ok(Reader {
        flight,
        flight_listener,
        http,
    })
}

impl Reader {
    pub fn spawn(
        self,
        tasks: &mut JoinSet<super::Result<()>>,
        stop: &watch::Sender<bool>,
        stopped: &watch::Receiver<bool>,
    ) {
        let rx = stopped.clone();
        super::spawn_service(tasks, stop.clone(), async move {
            // Futures' unfold adapts the pre-bound listener without another dependency.
            let incoming = futures::stream::unfold(self.flight_listener, |listener| async {
                Some((listener.accept().await.map(|(socket, _)| socket), listener))
            });
            self.flight
                .serve_with_incoming_shutdown(incoming, super::wait_for_shutdown(rx))
                .await?;
            Ok(())
        });
        for (listener, app) in self.http {
            let rx = stopped.clone();
            super::spawn_service(tasks, stop.clone(), async move {
                axum::serve(listener, app)
                    .with_graceful_shutdown(super::wait_for_shutdown(rx))
                    .await?;
                Ok(())
            });
        }
    }
}

fn local_read_url(mut addr: SocketAddr) -> String {
    if addr.ip().is_unspecified() {
        addr.set_ip(match addr.ip() {
            IpAddr::V4(_) => IpAddr::V4(Ipv4Addr::LOCALHOST),
            IpAddr::V6(_) => IpAddr::V6(Ipv6Addr::LOCALHOST),
        });
    }
    format!("http://{addr}")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn dashboard_connects_to_the_bound_read_listener() {
        for (addr, url) in [
            ("0.0.0.0:8815", "http://127.0.0.1:8815"),
            ("[::]:8815", "http://[::1]:8815"),
            ("127.0.0.2:12345", "http://127.0.0.2:12345"),
        ] {
            assert_eq!(local_read_url(addr.parse().unwrap()), url);
        }
    }
}
