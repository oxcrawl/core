//! Immutable regional configuration; changing partitions requires a drained migration.
use crate::ControlError;
use serde::{Deserialize, Serialize};

pub const CLUSTER_PROTOCOL: u32 = 2;
#[cfg(feature = "tikv")]
pub(crate) const CLUSTER_KEY: &str = "c4/config/cluster";

/// The region, partition count, and protocol version stored in a regional cluster.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClusterContract {
    pub region: String,
    pub partitions: u32,
    pub protocol: u32,
}

impl ClusterContract {
    /// Creates the contract for a supported region and the current protocol.
    ///
    /// # Errors
    ///
    /// Returns an error if the region is unsupported or the count differs from 256.
    ///
    /// ```
    /// # fn main() -> Result<(), crawl4rs_control::ControlError> {
    /// use crawl4rs_control::{CLUSTER_PROTOCOL, ClusterContract};
    ///
    /// let contract = ClusterContract::new("ap-northeast-1".into(), 256)?;
    /// assert_eq!(contract.protocol, CLUSTER_PROTOCOL);
    /// # Ok(())
    /// # }
    /// ```
    pub fn new(region: String, partitions: u32) -> Result<Self, ControlError> {
        if !matches!(region.as_str(), "ap-northeast-1" | "ap-southeast-1") {
            return Err(ControlError::msg(
                "cluster region must be ap-northeast-1 or ap-southeast-1",
            ));
        }
        if partitions != 256 {
            return Err(ControlError::msg(
                "regional deployment requires exactly 256 partitions",
            ));
        }
        Ok(Self {
            region,
            partitions,
            protocol: CLUSTER_PROTOCOL,
        })
    }

    /// Reads the required regional worker contract from the process environment.
    ///
    /// # Errors
    ///
    /// Returns an error if the region is absent or any configured field is invalid.
    pub fn required_from_env() -> Result<Self, ControlError> {
        Self::from_env()?
            .ok_or_else(|| ControlError::msg("regional worker requires OXCRAWL_CLUSTER_REGION"))
    }

    /// Reads the regional contract when `OXCRAWL_CLUSTER_REGION` is present.
    ///
    /// `OXCRAWL_PARTITIONS` defaults to 256. The legacy `CRAWL4RS_PARTITIONS`
    /// variable is consulted when the canonical variable is absent.
    ///
    /// # Errors
    ///
    /// Returns an error for an unsupported region, an invalid partition count,
    /// or a non-Unicode environment value.
    pub fn from_env() -> Result<Option<Self>, ControlError> {
        match std::env::var("OXCRAWL_CLUSTER_REGION") {
            Ok(region) => {
                use std::env::VarError;

                let configured = match std::env::var("OXCRAWL_PARTITIONS") {
                    Err(VarError::NotPresent) => std::env::var("CRAWL4RS_PARTITIONS"),
                    value => value,
                };
                let count = match configured {
                    Ok(value) => value
                        .parse()
                        .map_err(|_| ControlError::msg("invalid cluster partition count"))?,
                    Err(VarError::NotPresent) => 256,
                    Err(VarError::NotUnicode(_)) => {
                        return Err(ControlError::msg("invalid cluster partition count"));
                    }
                };
                Self::new(region, count).map(Some)
            }
            Err(std::env::VarError::NotPresent) => Ok(None),
            Err(error) => Err(ControlError::msg(error.to_string())),
        }
    }
}

/// Region is embedded in the identifier; ingress must route existing work to it.
pub fn regional_crawl_id() -> String {
    let uuid = uuid::Uuid::new_v4();
    match configured_region() {
        Some(region) => format!("{region}~{uuid}"),
        None => uuid.to_string(),
    }
}

/// Shared by identifier creation and ingress routing; does not register a cluster contract.
pub fn configured_region() -> Option<String> {
    select_region(
        std::env::var("OXCRAWL_CLUSTER_REGION").ok(),
        std::env::var("AWS_REGION").ok(),
    )
}
fn select_region(explicit: Option<String>, aws: Option<String>) -> Option<String> {
    explicit.or_else(|| aws.filter(|r| matches!(r.as_str(), "ap-northeast-1" | "ap-southeast-1")))
}

pub fn crawl_owner(id: &str) -> Option<&str> {
    let (region, suffix) = id.split_once('~')?;
    if matches!(region, "ap-northeast-1" | "ap-southeast-1")
        && uuid::Uuid::parse_str(suffix).is_ok()
    {
        Some(region)
    } else {
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn regional_identifiers_preserve_ownership() {
        let id = format!("ap-southeast-1~{}", uuid::Uuid::new_v4());
        assert_eq!(crawl_owner(&id), Some("ap-southeast-1"));
        assert_eq!(crawl_owner("ap-southeast-1~invalid"), None);
        assert_eq!(crawl_owner(&uuid::Uuid::new_v4().to_string()), None);
    }

    #[test]
    fn identifier_and_router_region_selection_preserves_explicit_contract() {
        assert_eq!(
            select_region(None, Some("ap-northeast-1".into())).as_deref(),
            Some("ap-northeast-1")
        );
        assert_eq!(
            select_region(Some("ap-southeast-1".into()), Some("ap-northeast-1".into())).as_deref(),
            Some("ap-southeast-1")
        );
        assert_eq!(select_region(None, Some("us-east-1".into())), None);
        assert_eq!(select_region(None, None), None);
    }
    #[test]
    fn reject_mismatched_regional_layouts() {
        assert!(ClusterContract::new("ap-northeast-1".into(), 256).is_ok());
        assert!(ClusterContract::new("ap-southeast-1".into(), 256).is_ok());
        assert!(ClusterContract::new("ap-southeast-1".into(), 128).is_err());
        assert!(ClusterContract::new("".into(), 256).is_err());
    }
}
