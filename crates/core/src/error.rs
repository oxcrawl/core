use std::io;

/// Recoverable failure inside a fetch or a processing step.
/// The pipeline turns these into a `CrawlResult` with `success = false`.
#[derive(Debug, thiserror::Error)]
pub enum CrawlError {
    #[error("policy denied: {0}")]
    PolicyDenied(String),
    #[error("invalid url: {0}")]
    InvalidUrl(String),
    #[error("fetch: {0}")]
    Fetch(String),
    #[error("tls: {0}")]
    Tls(String),
    #[error("http: {0}")]
    Http(String),
    #[error("robots.txt denied {0}")]
    RobotsDenied(String),
    #[error("robots.txt unavailable {0}")]
    RobotsUnavailable(String),
    #[error("io: {0}")]
    Io(#[from] io::Error),
    #[error("{0}")]
    Other(String),
}

impl CrawlError {
    pub fn fetch(msg: impl Into<String>) -> Self {
        Self::Fetch(msg.into())
    }
}
