//! Run synchronous DuckDB operations on Tokio blocking workers.

use std::sync::Arc;

use duckdb_session_wrapper::{
    ConnectionOptions, ConnectionPool, DatabaseTarget, ManagedConnection, duckdb::Connection,
};
use tokio::task::spawn_blocking;

use crate::Result;

/// Share one index across importers, metadata queries and readers.
/// Cloning this handle does not open a connection.
#[derive(Clone)]
pub struct Database(Option<Arc<ConnectionPool>>);

impl Database {
    /// Open the database and apply the supplied DuckDB session options off the runtime workers.
    pub async fn open(target: DatabaseTarget, options: ConnectionOptions) -> Result<Self> {
        spawn_blocking(move || Ok(ManagedConnection::open(&target, &options)?.into())).await?
    }

    pub(crate) async fn run<T: Send + 'static>(
        &self,
        operation: impl FnOnce(&mut Connection) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        let pool = self.0.as_ref().expect("open database").clone();
        spawn_blocking(move || {
            let mut conn = pool.get()?;
            operation(&mut conn)
        })
        .await?
    }

    /// Release this handle on a blocking worker. Other clones remain valid.
    pub async fn close(mut self) -> Result<()> {
        let pool = self.0.take();
        spawn_blocking(move || drop(pool)).await?;
        Ok(())
    }
}

impl From<ManagedConnection> for Database {
    fn from(conn: ManagedConnection) -> Self {
        Arc::new(ConnectionPool::new(conn)).into()
    }
}

impl From<Arc<ConnectionPool>> for Database {
    fn from(pool: Arc<ConnectionPool>) -> Self {
        Self(Some(pool))
    }
}

// Closing the last DuckDB connection may checkpoint a file. Keep automatic
// cleanup off Tokio workers too, including when an async operation fails.
impl Drop for Database {
    fn drop(&mut self) {
        if let Some(pool) = self.0.take().and_then(Arc::into_inner)
            && let Ok(runtime) = tokio::runtime::Handle::try_current()
        {
            runtime.spawn_blocking(move || drop(pool));
        }
    }
}
