//! Immutable regional configuration; changing partitions requires a drained migration.
use crate::ControlError;
use serde::{Deserialize, Serialize};

pub const CLUSTER_PROTOCOL: u32 = 2;
pub const CLUSTER_KEY: &str = "c4/config/cluster";

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClusterContract {
    pub region: String,
    pub partitions: u32,
    pub protocol: u32,
}

impl ClusterContract {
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

    pub fn from_env() -> Result<Option<Self>, ControlError> {
        match std::env::var("OXCRAWL_CLUSTER_REGION") {
            Ok(region) => {
                let count = std::env::var("OXCRAWL_PARTITIONS")
                    .or_else(|_| std::env::var("CRAWL4RS_PARTITIONS"))
                    .unwrap_or_else(|_| "256".into())
                    .parse::<u32>()
                    .map_err(|_| ControlError::msg("invalid cluster partition count"))?;
                Self::new(region, count).map(Some)
            }
            Err(std::env::VarError::NotPresent) => Ok(None),
            Err(error) => Err(ControlError::msg(error.to_string())),
        }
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
    fn reject_mismatched_regional_layouts() {
        assert!(ClusterContract::new("ap-northeast-1".into(), 256).is_ok());
        assert!(ClusterContract::new("ap-southeast-1".into(), 256).is_ok());
        assert!(ClusterContract::new("ap-southeast-1".into(), 128).is_err());
        assert!(ClusterContract::new("".into(), 256).is_err());
    }
}

/// Region is embedded in the identifier; ingress must route existing work to it.
pub fn regional_crawl_id() -> String {
    let uuid = uuid::Uuid::new_v4();
    // ECS provides AWS_REGION even on explicitly retained migration-mode clusters.
    // Preserve ownership for new work without rewriting the existing cluster contract.
    let region = std::env::var("OXCRAWL_CLUSTER_REGION").or_else(|_| {
        std::env::var("AWS_REGION").and_then(|region| {
            if matches!(region.as_str(), "ap-northeast-1" | "ap-southeast-1") {
                Ok(region)
            } else {
                Err(std::env::VarError::NotPresent)
            }
        })
    });
    match region {
        Ok(region) => format!("{region}~{uuid}"),
        Err(_) => uuid.to_string(), // Explicit local fixtures retain legacy IDs.
    }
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
