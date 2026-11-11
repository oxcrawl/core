//! Fail closed instead of confusing an io_uring fetcher with an audited process.
use std::io;

pub fn validate_io_policy(policy: &str) -> io::Result<()> {
    match policy {
        "migration" => Ok(()),
        "strict" => {
            let contract: serde_json::Value =
                serde_json::from_str(include_str!("../../../scripts/io-contract.json"))
                    .map_err(io::Error::other)?;
            let gaps = contract["unmigrated_transports"]
                .as_array()
                .ok_or_else(|| io::Error::other("missing transport audit"))?;
            if !gaps.is_empty() {
                return Err(io::Error::new(
                    io::ErrorKind::Unsupported,
                    format!(
                        "strict all-I/O io_uring contract is not satisfied: {}",
                        gaps.iter()
                            .filter_map(|gap| gap.as_str())
                            .collect::<Vec<_>>()
                            .join("; ")
                    ),
                ));
            }
            Ok(())
        }
        _ => Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "OXCRAWL_IO_POLICY must be strict or migration",
        )),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn incomplete_transport_migration_fails_closed() {
        assert!(validate_io_policy("strict").is_err());
        assert!(validate_io_policy("migration").is_ok());
        assert!(validate_io_policy("auto").is_err());
    }
}
