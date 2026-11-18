//! PostgreSQL client for the optional local control plane.
use crate::ControlError;
use std::{future::Future, io, sync::Arc, time::Duration};
use tokio::sync::{Mutex, Semaphore};
use tokio_postgres::{Client, Config, NoTls, config::Host};

pub(crate) struct LocalPostgres {
    pub(crate) client: Arc<Mutex<Client>>,
    in_flight: Arc<Semaphore>,
}

impl LocalPostgres {
    pub(crate) async fn connect(dsn: &str) -> io::Result<Self> {
        let mut config: Config = dsn.parse().map_err(io::Error::other)?;
        let loopback = |address: std::net::IpAddr| address.is_loopback();
        let local = config.get_hosts().iter().all(|host| match host {
            Host::Unix(_) => true,
            Host::Tcp(address) => address.parse().is_ok_and(loopback),
        }) && config.get_hostaddrs().iter().copied().all(loopback);
        let endpoints = config.get_hosts().len().max(config.get_hostaddrs().len());
        if !local || endpoints != 1 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "local PostgreSQL requires a Unix socket or a loopback IP address",
            ));
        }
        config.connect_timeout(Duration::from_secs(5));
        let (client, connection) = config.connect(NoTls).await.map_err(io::Error::other)?;
        tokio::spawn(async move {
            if let Err(error) = connection.await {
                tracing::warn!(%error, "local PostgreSQL connection closed");
            }
        });
        client
            .batch_execute("SET statement_timeout = '10s'")
            .await
            .map_err(io::Error::other)?;
        Ok(Self {
            client: Arc::new(Mutex::new(client)),
            in_flight: Arc::new(Semaphore::new(64)),
        })
    }

    pub(crate) async fn run<T, Work, ResultFuture>(&self, work: Work) -> Result<T, ControlError>
    where
        T: Send + 'static,
        Work: FnOnce(Arc<Mutex<Client>>) -> ResultFuture + Send + 'static,
        ResultFuture: Future<Output = Result<T, tokio_postgres::Error>> + Send,
    {
        let permit = Arc::clone(&self.in_flight)
            .try_acquire_owned()
            .map_err(|_| ControlError::msg("local PostgreSQL requests at capacity"))?;
        let client = Arc::clone(&self.client);
        // Keep the slot until PostgreSQL replies, even if the caller is cancelled.
        let task = tokio::spawn(async move {
            let _permit = permit;
            work(client).await
        });
        let result = task.await.map_err(io::Error::other)?;
        Ok(result.map_err(io::Error::other)?)
    }
}
