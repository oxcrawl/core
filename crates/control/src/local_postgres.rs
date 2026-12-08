//! PostgreSQL client for the optional local control plane.
use crate::ControlError;
use crawl4rs_async::sync::{Mutex, Semaphore, oneshot};
use std::{future::Future, io, sync::Arc, time::Duration};
use tokio_postgres::{Client, Config, NoTls, config::Host};

pub(crate) struct LocalPostgres {
    pub(crate) client: Arc<Mutex<Client>>,
    in_flight: Arc<Semaphore>,
}

impl LocalPostgres {
    pub(crate) async fn connect(dsn: &str) -> io::Result<Self> {
        Self::connect_with_policy(dsn, false).await
    }

    #[cfg(any(test, feature = "postgres-test-fixtures"))]
    pub(crate) async fn test_fixture() -> (Self, String) {
        let schema = format!("fixture_{}", uuid::Uuid::new_v4().simple());
        let db = Self::test_connection(&schema).await;
        db.client
            .lock()
            .await
            .batch_execute(&format!("CREATE SCHEMA {schema}"))
            .await
            .expect("isolated fixture schema");
        (db, schema)
    }

    #[cfg(any(test, feature = "postgres-test-fixtures"))]
    pub(crate) async fn test_connection(schema: &str) -> Self {
        let dsn = std::env::var("OXCRAWL_TEST_POSTGRES")
            .expect("run tests with scripts/test-local-postgres.sh");
        let db = Self::connect_with_policy(&dsn, true)
            .await
            .expect("fixture database");
        db.client
            .lock()
            .await
            .query_one("SELECT set_config('search_path', $1, false)", &[&schema])
            .await
            .expect("fixture search path");
        db
    }

    async fn connect_with_policy(dsn: &str, allow_private_fixture: bool) -> io::Result<Self> {
        let mut config: Config = dsn.parse().map_err(io::Error::other)?;
        validate_endpoint(&config, allow_private_fixture)?;
        config.connect_timeout(Duration::from_secs(5));
        let (client, connection) = config.connect(NoTls).await.map_err(io::Error::other)?;
        crawl4rs_async::spawn_detached(async move {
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
        // Detach so a cancelled await cannot abort the in-flight query (compio
        // JoinHandles cancel on drop; Tokio ones detach).
        let (tx, rx) = oneshot::channel();
        crawl4rs_async::spawn_detached(async move {
            let _permit = permit;
            let _ = tx.send(work(client).await);
        });
        let result = rx
            .await
            .map_err(|_| io::Error::other("local PostgreSQL worker ended without a reply"))?;
        Ok(result.map_err(io::Error::other)?)
    }
}

fn validate_endpoint(config: &Config, allow_private_fixture: bool) -> io::Result<()> {
    let allowed = |address: std::net::IpAddr| {
        address.is_loopback()
            || (allow_private_fixture
                && matches!(address, std::net::IpAddr::V4(ip) if ip.is_private()))
    };
    let valid = config.get_hosts().iter().all(|host| match host {
        Host::Unix(_) => true,
        Host::Tcp(address) => address.parse().is_ok_and(allowed),
    }) && config.get_hostaddrs().iter().copied().all(allowed);
    let endpoints = config.get_hosts().len().max(config.get_hostaddrs().len());
    if valid && endpoints == 1 {
        return Ok(());
    }
    let message = if allow_private_fixture {
        "PostgreSQL fixture requires one Unix socket, loopback IP, or private IPv4 address"
    } else {
        "local PostgreSQL requires a Unix socket or a loopback IP address"
    };
    Err(io::Error::new(io::ErrorKind::InvalidInput, message))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn private_ipv4_is_allowed_only_for_test_fixtures() {
        for dsn in ["host=192.168.0.42", "hostaddr=192.168.0.42"] {
            let config = dsn.parse().unwrap();
            assert!(validate_endpoint(&config, true).is_ok());
            assert!(validate_endpoint(&config, false).is_err());
        }
        for dsn in [
            "host=example.test",
            "host=203.0.113.10",
            "host=127.0.0.1,192.168.0.42",
            "host=127.0.0.1 hostaddr=203.0.113.10",
        ] {
            assert!(
                validate_endpoint(&dsn.parse().unwrap(), true).is_err(),
                "{dsn}"
            );
        }
    }
}
