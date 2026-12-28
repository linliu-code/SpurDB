// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

use std::sync::{Arc, Mutex};
use std::time::Duration;

use iceberg::{Catalog, TableIdent};

use super::{engine_err, quote, with_derived};
use crate::query_service::ReadError;

pub(crate) struct Published {
    pub metadata: String,
    pub body: String,
    pub shape: String,
}

pub(crate) struct Snapshots {
    catalog: Arc<dyn Catalog>,
    table: TableIdent,
    db: Arc<Mutex<duckdb::Connection>>,
    current: Mutex<Option<Arc<Published>>>,
    reload_lock: tokio::sync::Mutex<()>,
}

pub(crate) struct Refresher(tokio::task::JoinHandle<()>);

impl Refresher {
    pub fn spawn(task: impl std::future::Future<Output = ()> + Send + 'static) -> Self {
        Self(tokio::spawn(task))
    }
}

impl Drop for Refresher {
    fn drop(&mut self) {
        self.0.abort();
    }
}

impl Snapshots {
    pub fn new(
        catalog: Arc<dyn Catalog>,
        table: TableIdent,
        db: Arc<Mutex<duckdb::Connection>>,
    ) -> Self {
        Self {
            catalog,
            table,
            db,
            current: Mutex::default(),
            reload_lock: tokio::sync::Mutex::default(),
        }
    }

    pub fn current(&self) -> Result<Arc<Published>, ReadError> {
        self.current
            .lock()
            .unwrap()
            .clone()
            .ok_or_else(|| ReadError::Internal("no reader snapshot published".into()))
    }

    pub fn refresh(self: &Arc<Self>, period: Duration) -> Refresher {
        let snapshots = Arc::downgrade(self);
        Refresher(tokio::spawn(async move {
            let mut tick = tokio::time::interval(period);
            tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            tick.tick().await;
            loop {
                tick.tick().await;
                let Some(s) = snapshots.upgrade() else {
                    return;
                };
                if let Err(error) = s.reload().await {
                    tracing::warn!(%error, "reader snapshot refresh failed; keeping last published snapshot");
                }
            }
        }))
    }

    pub async fn reload(&self) -> Result<Arc<Published>, ReadError> {
        let _guard = self.reload_lock.lock().await;
        let table = self
            .catalog
            .load_table(&self.table)
            .await
            .map_err(engine_err)?;
        crate::common::schema::check_schema_version(
            &table,
            crate::common::schema::SchemaVersion::V1,
        )
        .map_err(engine_err)?;
        let metadata = table
            .metadata_location()
            .ok_or_else(|| ReadError::Internal("table has no metadata location".into()))?
            .to_string();
        if let Some(published) = self
            .current
            .lock()
            .unwrap()
            .as_ref()
            .filter(|p| p.metadata == metadata)
            .cloned()
        {
            return Ok(published);
        }
        let body = with_derived(&format!(
            "SELECT * FROM iceberg_scan('{}')",
            quote(&metadata)
        ));
        let conn = self.db.lock().unwrap().try_clone().map_err(engine_err)?;
        let describe = body.clone();
        let shape = tokio::task::spawn_blocking(move || -> Result<String, ReadError> {
            let mut stmt = conn
                .prepare(&format!("DESCRIBE {describe}"))
                .map_err(engine_err)?;
            let columns = stmt
                .query_map([], |row| {
                    Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
                })
                .map_err(engine_err)?
                .collect::<Result<Vec<_>, _>>()
                .map_err(engine_err)?;
            let columns: Vec<_> = columns
                .into_iter()
                .map(|(name, ty)| {
                    format!("CAST(NULL AS {ty}) AS \"{}\"", name.replace('"', "\"\""))
                })
                .collect();
            Ok(format!("SELECT {} WHERE false", columns.join(", ")))
        })
        .await
        .map_err(engine_err)??;
        let published = Arc::new(Published {
            metadata,
            body,
            shape,
        });
        *self.current.lock().unwrap() = Some(Arc::clone(&published));
        Ok(published)
    }
}
