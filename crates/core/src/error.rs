use std::io;

/// Retry decisions are based on error types, never on diagnostic text.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RetryClass {
    Transient,
    Terminal,
}

/// Recoverable failure inside a fetch or a processing step.
/// The pipeline turns these into a `CrawlResult` with `success = false`.
#[derive(Debug, thiserror::Error)]
pub enum CrawlError {
    #[error("policy denied: {0}")]
    PolicyDenied(String),
    #[error("access restricted: {0}")]
    AccessRestricted(String),
    #[error("invalid url: {0}")]
    InvalidUrl(String),
    #[error("fetch: {0}")]
    Fetch(String),
    #[error("fetch: {0}")]
    Transient(String),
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

    pub fn retry_class(&self) -> RetryClass {
        match self {
            Self::Transient(_) => RetryClass::Transient,
            Self::Io(err)
                if matches!(
                    err.kind(),
                    io::ErrorKind::ConnectionReset
                        | io::ErrorKind::ConnectionAborted
                        | io::ErrorKind::ConnectionRefused
                        | io::ErrorKind::BrokenPipe
                        | io::ErrorKind::NotConnected
                        | io::ErrorKind::TimedOut
                        | io::ErrorKind::Interrupted
                        | io::ErrorKind::WouldBlock
                        | io::ErrorKind::UnexpectedEof
                ) =>
            {
                RetryClass::Transient
            }
            _ => RetryClass::Terminal,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn retry_class_uses_types_not_words() {
        for err in [
            CrawlError::InvalidUrl("connection reset".into()),
            CrawlError::Tls("timed out".into()),
            CrawlError::fetch("unsupported protocol"),
            CrawlError::Io(io::Error::new(io::ErrorKind::InvalidData, "certificate")),
            CrawlError::RobotsUnavailable("timeout".into()),
            CrawlError::PolicyDenied("retry later".into()),
        ] {
            assert_eq!(err.retry_class(), RetryClass::Terminal);
        }
        for kind in [
            io::ErrorKind::ConnectionReset,
            io::ErrorKind::TimedOut,
            io::ErrorKind::UnexpectedEof,
            io::ErrorKind::ConnectionRefused,
        ] {
            assert_eq!(
                CrawlError::Io(io::Error::from(kind)).retry_class(),
                RetryClass::Transient
            );
        }
    }
}
