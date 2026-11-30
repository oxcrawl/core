//! Enforce core-owned I/O scope without claiming to audit dependency internals.
use std::collections::{BTreeMap, BTreeSet};
use std::io;

use serde::Deserialize;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct IoContract {
    schema: u32,
    required_backend: String,
    scope: String,
    external_services: Vec<String>,
    unmigrated_transports: Vec<String>,
    external_dependencies: Vec<ExternalDependency>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ExternalDependency {
    id: String,
    library: String,
    reason: String,
    source_findings: BTreeMap<String, u64>,
}

fn invalid(message: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message.into())
}

fn validate_strings(values: &[String]) -> io::Result<()> {
    let mut seen = BTreeSet::new();
    for value in values {
        if value.trim().is_empty() || !seen.insert(value) {
            return Err(invalid(
                "I/O contract lists require unique nonempty strings",
            ));
        }
    }
    Ok(())
}

fn validate_contract(raw: &str) -> io::Result<()> {
    let contract: IoContract = serde_json::from_str(raw).map_err(|err| invalid(err.to_string()))?;
    if contract.schema != 2
        || contract.required_backend != "io_uring"
        || contract.scope != "core_owned_io"
    {
        return Err(invalid("unsupported I/O contract schema, backend or scope"));
    }
    validate_strings(&contract.external_services)?;
    validate_strings(&contract.unmigrated_transports)?;
    let mut ids = BTreeSet::new();
    let mut findings = BTreeSet::new();
    for dependency in &contract.external_dependencies {
        if dependency.id.trim().is_empty()
            || dependency.library.trim().is_empty()
            || dependency.reason.trim().is_empty()
            || !ids.insert(&dependency.id)
        {
            return Err(invalid(
                "external dependencies require unique ids, libraries and reasons",
            ));
        }
        for (key, count) in &dependency.source_findings {
            let mut parts = key.splitn(3, '|');
            let path = parts.next().unwrap_or_default();
            let rule = parts.next().unwrap_or_default();
            let line = parts.next().unwrap_or_default();
            let library_call = rule == "default-http"
                || (rule == "tokio-net"
                    && line.contains("connect_async")
                    && !line.contains("tokio::"));
            if !path.starts_with("crates/")
                || !path.ends_with(".rs")
                || path.contains('*')
                || path.contains("..")
                || !library_call
                || line.trim().is_empty()
                || line.contains(['\n', '\r'])
                || *count == 0
                || !findings.insert(key)
            {
                return Err(invalid(
                    "external exclusions must name exact library-managed transport call sites; direct I/O stays in scope",
                ));
            }
        }
    }
    if !contract.unmigrated_transports.is_empty() {
        return Err(io::Error::new(
            io::ErrorKind::Unsupported,
            format!(
                "strict core-owned I/O io_uring contract is not satisfied: {}. Third-party library internals are excluded, not certified",
                contract.unmigrated_transports.join("; ")
            ),
        ));
    }
    Ok(())
}

/// Validates the startup policy against the I/O contract built into this binary.
///
/// This checks configuration. Probe the running worker separately to verify kernel capabilities.
///
/// # Errors
///
/// Returns `InvalidInput` for an unknown policy and `Unsupported` if strict
/// mode encounters owned transport gaps. A malformed embedded contract also
/// fails validation in strict mode.
///
/// ```
/// # fn main() -> std::io::Result<()> {
/// crawl4rs_core::validate_io_policy("strict")?;
/// # Ok(())
/// # }
/// ```
pub fn validate_io_policy(policy: &str) -> io::Result<()> {
    match policy {
        "migration" => Ok(()),
        "strict" => validate_contract(include_str!("../../../scripts/io-contract.json")),
        _ => Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "OXCRAWL_IO_POLICY must be strict or migration",
        )),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn contract_without_owned_gaps() -> serde_json::Value {
        let mut contract: serde_json::Value =
            serde_json::from_str(include_str!("../../../scripts/io-contract.json")).unwrap();
        contract["unmigrated_transports"] = serde_json::json!([]);
        contract
    }

    #[test]
    fn configured_policy_requires_a_known_mode() {
        assert!(validate_io_policy("strict").is_ok());
        assert!(validate_io_policy("migration").is_ok());
        assert!(validate_io_policy("auto").is_err());
    }

    #[test]
    fn external_dependencies_alone_do_not_block_owned_io_policy() {
        let contract = contract_without_owned_gaps();
        assert!(
            !contract["external_dependencies"]
                .as_array()
                .unwrap()
                .is_empty()
        );
        assert!(validate_contract(&contract.to_string()).is_ok());
    }

    #[test]
    fn owned_gaps_remain_blockers_with_external_dependencies() {
        let mut contract = contract_without_owned_gaps();
        contract["unmigrated_transports"] = serde_json::json!(["owned listener"]);
        let error = validate_contract(&contract.to_string()).unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::Unsupported);
        assert!(error.to_string().contains("owned listener"));
    }

    #[test]
    fn malformed_scope_and_external_exclusions_fail_closed() {
        let mut cases = Vec::new();
        let mut contract = contract_without_owned_gaps();
        contract["schema"] = serde_json::json!(1);
        cases.push(contract);
        let mut contract = contract_without_owned_gaps();
        contract
            .as_object_mut()
            .unwrap()
            .remove("external_dependencies");
        cases.push(contract);
        let mut contract = contract_without_owned_gaps();
        contract["external_dependencies"][0]["source_findings"] = serde_json::json!({
            "crates/owned.rs|tokio-net|tokio::net::TcpListener::bind(addr)": 1
        });
        cases.push(contract);
        let mut contract = contract_without_owned_gaps();
        contract["external_dependencies"][0]["reason"] = serde_json::json!("");
        cases.push(contract);
        let mut contract = contract_without_owned_gaps();
        contract["external_dependencies"][0]["source_findings"] = serde_json::json!({
            "crates/owned.rs|default-http|Client::new()": 0
        });
        cases.push(contract);
        for contract in cases {
            assert_eq!(
                validate_contract(&contract.to_string()).unwrap_err().kind(),
                io::ErrorKind::InvalidData
            );
        }
    }
}
