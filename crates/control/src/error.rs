use thiserror::Error;

#[derive(Debug, Error)]
pub enum ControlError {
    #[error("execution lease missing")]
    LeaseMissing,
    #[error("execution lease expired or superseded")]
    LeaseSuperseded,
    #[error("signing billing authorization rejected")]
    SigningBillingRejected,
    #[cfg(feature = "tikv")]
    #[error("retryable TiKV transaction conflict")]
    TiKvRetryableConflict,
    #[error("{0}")]
    Message(String),
    #[error("io: {0}")]
    Io(#[from] std::io::Error),
}

impl ControlError {
    pub fn msg(text: impl Into<String>) -> Self {
        Self::Message(text.into())
    }
}
