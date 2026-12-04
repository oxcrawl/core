use std::io;

/// Retry decisions are based on error types, never on diagnostic text.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RetryClass {
    Transient,
    Terminal,
}

/// Diagnostic codes describe the failed operation independently of retry policy.
macro_rules! failure_codes {
    ($($name:ident => ($code:literal, $stage:literal)),+ $(,)?) => {
        #[derive(Debug, Clone, Copy, PartialEq, Eq)]
        pub enum FailureCode { $($name),+ }

        impl FailureCode {
            pub fn as_str(self) -> &'static str {
                match self { $(Self::$name => $code),+ }
            }

            pub fn stage(self) -> &'static str {
                match self { $(Self::$name => $stage),+ }
            }

            pub fn from_code(code: &str) -> Option<Self> {
                match code { $($code => Some(Self::$name),)+ _ => None }
            }
        }
    }
}

failure_codes! {
    InvalidUrl => ("invalid_url", "validation"),
    InvalidOptions => ("invalid_options", "validation"),
    PolicyDenied => ("policy_denied", "policy"),
    AccessRestricted => ("access_restricted", "policy"),
    RobotsDenied => ("robots_denied", "robots"),
    RobotsUnavailable => ("robots_unavailable", "robots"),
    Dns => ("dns_failure", "dns"),
    DnsNoPublicAddress => ("dns_no_public_address", "dns"),
    Connect => ("connection_failure", "connection"),
    Tls => ("tls_failure", "tls"),
    SignerUnavailable => ("signer_unavailable", "signing"),
    HttpProtocol => ("http_protocol_failure", "http"),
    IncompleteBody => ("incomplete_body", "http"),
    HttpStatus => ("http_status", "http"),
    Redirect => ("redirect_failure", "http"),
    Browser => ("browser_render_failed", "browser"),
    ContentRejected => ("content_rejected", "parsing"),
    Parsing => ("parsing_failed", "parsing"),
    Extraction => ("extraction_failed", "extraction"),
    TransientFetch => ("transient_fetch", "acquisition"),
    Fetch => ("fetch_failed", "acquisition"),
    Deadline => ("deadline", "acquisition"),
    OriginBudgetUnavailable => ("origin_budget_unavailable", "policy"),
    OriginWaitDeadline => ("origin_wait_deadline", "policy"),
    ValidationDeadline => ("validation_deadline", "validation"),
    BrowserDeadline => ("browser_deadline", "browser"),
    ParsingDeadline => ("parsing_deadline", "parsing"),
    ExtractionDeadline => ("extraction_deadline", "extraction"),
    RedeliveryExhausted => ("redelivery_exhausted", "queue"),
    InvalidSpec => ("invalid_crawl_spec", "execution"),
    WorkerRole => ("worker_role_mismatch", "execution"),
    NoPage => ("no_page", "execution"),
    ArtifactWrite => ("artifact_write_failed", "persistence"),
    Publication => ("publication_failed", "persistence"),
    ResultTimeout => ("result_timeout", "result_read"),
    ResultRead => ("result_read_failed", "result_read"),
    ResultMissing => ("result_missing", "result_read"),
    Admission => ("admission_failed", "admission"),
    AdmissionCapacity => ("admission_capacity", "admission"),
}

/// Recoverable failure inside a fetch or a processing step.
/// The pipeline turns these into a `CrawlResult` with `success = false`.
#[derive(Debug, thiserror::Error)]
pub enum CrawlError {
    #[error("{source}")]
    Diagnosed {
        code: FailureCode,
        #[source]
        source: Box<CrawlError>,
    },
    #[error("policy denied: {0}")]
    PolicyDenied(String),
    #[error("access restricted: {0}")]
    AccessRestricted(String),
    #[error("invalid url: {0}")]
    InvalidUrl(String),
    #[error("DNS returned no address records")]
    DnsNoRecords,
    #[error("fetch: {0}")]
    Fetch(String),
    #[error("fetch: {0}")]
    Transient(String),
    #[error("signing: {0}")]
    Signing(String),
    #[error("regional signer returned HTTP 503")]
    SignerUnavailable,
    #[error("origin budget temporarily unavailable")]
    OriginBudgetUnavailable,
    #[error("{0}")]
    OriginWaitDeadline(&'static str),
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

    pub fn diagnosed(self, code: FailureCode) -> Self {
        Self::Diagnosed {
            code,
            source: Box::new(self),
        }
    }

    pub fn failure_code(&self) -> FailureCode {
        match self {
            Self::Diagnosed { code, .. } => *code,
            Self::PolicyDenied(_) => FailureCode::PolicyDenied,
            Self::OriginBudgetUnavailable => FailureCode::OriginBudgetUnavailable,
            Self::OriginWaitDeadline(_) => FailureCode::OriginWaitDeadline,
            Self::SignerUnavailable => FailureCode::SignerUnavailable,
            Self::AccessRestricted(_) => FailureCode::AccessRestricted,
            Self::InvalidUrl(_) => FailureCode::InvalidUrl,
            Self::DnsNoRecords => FailureCode::DnsNoPublicAddress,
            Self::Tls(_) => FailureCode::Tls,
            Self::Http(_) => FailureCode::HttpProtocol,
            Self::RobotsDenied(_) => FailureCode::RobotsDenied,
            Self::RobotsUnavailable(_) => FailureCode::RobotsUnavailable,
            Self::Io(error)
                if matches!(
                    error.kind(),
                    io::ErrorKind::ConnectionRefused
                        | io::ErrorKind::ConnectionReset
                        | io::ErrorKind::ConnectionAborted
                        | io::ErrorKind::NotConnected
                ) =>
            {
                FailureCode::Connect
            }
            _ if self.retry_class() == RetryClass::Transient => FailureCode::TransientFetch,
            _ => FailureCode::Fetch,
        }
    }

    pub fn retry_class(&self) -> RetryClass {
        match self {
            Self::Diagnosed { source, .. } => source.retry_class(),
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
