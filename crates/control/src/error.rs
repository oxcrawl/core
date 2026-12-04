use thiserror::Error;

#[derive(Debug, Error)]
pub enum ControlError {
    #[error("execution lease missing")]
    LeaseMissing,
    #[error("execution lease expired or superseded")]
    LeaseSuperseded,
    #[error("signing billing authorization rejected")]
    SigningBillingRejected,
    #[error("crawl is terminal")]
    CrawlTerminal,
    #[cfg(feature = "tikv")]
    #[error("partition claim expired or superseded")]
    PartitionClaimLost,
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
    /// Whether a write with a durable deduplication key can be attempted again.
    ///
    /// The retry must check the delivery lease again. An unknown commit may
    /// already have written the result.
    pub fn is_fenced_write_retryable(&self) -> bool {
        match self {
            #[cfg(feature = "tikv")]
            Self::TiKvRetryableConflict
            | Self::TiKvCommitUnknown
            | Self::TiKvFailure(
                "tikv_region_error" | "tikv_transport_error" | "tikv_txn_not_found",
            ) => true,
            _ => false,
        }
    }

    pub fn diagnostic_code(&self) -> &'static str {
        match self {
            Self::LeaseMissing => "lease_missing",
            Self::LeaseSuperseded => "lease_superseded",
            Self::SigningBillingRejected => "signing_billing_rejected",
            Self::CrawlTerminal => "crawl_terminal",
            #[cfg(feature = "tikv")]
            Self::PartitionClaimLost => "partition_claim_lost",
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
