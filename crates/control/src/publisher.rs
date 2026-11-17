//! Authenticated operator commands. All financial truth is regional TiKV state.
use serde::{Deserialize, Serialize};
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "action", rename_all = "snake_case", deny_unknown_fields)]
pub enum PublisherCommand {
    Batch {
        id: String,
    },
    List {
        origin: String,
        #[serde(default)]
        after: String,
        limit: u32,
    },
    Claim {
        origin: String,
        owner: String,
    },
    Prepare {
        origin: String,
        owner: String,
        id: String,
        asset: String,
        entries: Vec<String>,
    },
    Confirm {
        id: String,
        transaction: String,
        actor: String,
    },
}
impl PublisherCommand {
    pub fn validate(&self) -> Result<(), crate::ControlError> {
        let id = |s: &str| crawl4rs_core::credit_billing::valid_id(s);
        let origin = |s: &str| crawl4rs_core::publisher_billing::origin(s).is_ok_and(|v| v == s);
        let cursor = |s: &str| {
            s.len() <= 300
                && !s.contains("..")
                && s.bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"-_.:~/".contains(&b))
        };
        let valid = match self {
            Self::Batch { id: i } => id(i),
            Self::List {
                origin: o,
                after,
                limit,
            } => origin(o) && cursor(after) && (1..=100).contains(limit),
            Self::Claim { origin: o, owner } => origin(o) && id(owner),
            Self::Prepare {
                origin: o,
                owner,
                id: i,
                asset,
                entries,
            } => {
                origin(o)
                    && id(owner)
                    && id(i)
                    && matches!(asset.as_str(), "USDC" | "USDT")
                    && !entries.is_empty()
                    && entries.len() <= 100
                    && entries.iter().all(|s| !s.is_empty() && cursor(s))
            }
            Self::Confirm {
                id: i,
                transaction,
                actor,
            } => {
                id(i)
                    && id(actor)
                    && !transaction.is_empty()
                    && transaction.len() <= 128
                    && transaction.bytes().all(|b| b.is_ascii_alphanumeric())
            }
        };
        if valid {
            Ok(())
        } else {
            Err(crate::ControlError::msg("invalid publisher command"))
        }
    }
}
