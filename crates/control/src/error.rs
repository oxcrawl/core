use thiserror::Error;

#[derive(Debug, Error)]
pub enum ControlError {
    #[error("execution lease missing")]
    LeaseMissing,
    #[error("execution lease expired or superseded")]
    LeaseSuperseded,
    #[cfg(feature = "tikv")]
    #[error("retryable TiKV transaction conflict")]
    TiKvRetryableConflict,
    #[cfg(feature = "tikv")]
    #[error("TiKV transaction commit outcome is unknown")]
    TiKvCommitUnknown,
    #[cfg(feature = "tikv")]
    #[error("TiKV operation failed ({0})")]
    TiKvFailure(&'static str),
    #[error("{0}")]
    Message(String),
    #[error("io: {0}")]
    Io(#[from] std::io::Error),
}

impl ControlError {
    pub fn diagnostic_code(&self) -> &'static str {
        match self {
            Self::LeaseMissing => "lease_missing",
            Self::LeaseSuperseded => "lease_superseded",
            #[cfg(feature = "tikv")]
            Self::TiKvRetryableConflict => "tikv_conflict",
            #[cfg(feature = "tikv")]
            Self::TiKvCommitUnknown => "tikv_commit_unknown",
            #[cfg(feature = "tikv")]
            Self::TiKvFailure(category) => category,
            Self::Message(_) => "store_error",
            Self::Io(_) => "io_error",
        }
    }

    pub fn msg(text: impl Into<String>) -> Self {
        Self::Message(text.into())
    }
}
