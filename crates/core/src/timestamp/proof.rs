use super::{TimestampEvidence, verify_imprint, verify_response};
use crate::CrawlError;
use aws_lc_rs::digest;
use base64::{Engine, engine::general_purpose::STANDARD};
use serde::{Deserialize, Serialize};
fn error() -> CrawlError {
    CrawlError::fetch("invalid audit inclusion evidence")
}
fn hash(bytes: &[u8]) -> [u8; 32] {
    digest::digest(&digest::SHA256, bytes)
        .as_ref()
        .try_into()
        .expect("SHA-256 digest is 32 bytes")
}
fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}
#[derive(Clone, Serialize, Deserialize)]
pub struct ProofLink {
    pub profile: String,
    pub request_id: String,
    pub record_sha256: String,
    pub leaf_index: usize,
    pub leaf_count: usize,
    pub siblings: Vec<String>,
    pub root: String,
    pub proof_key: String,
}
#[derive(Clone, Serialize, Deserialize)]
pub struct BatchProof {
    pub profile: String,
    pub root: String,
    pub request_der: String,
    pub response_der: String,
    pub evidence: TimestampEvidence,
}
fn leaf(id: &str, digest: &[u8; 32]) -> [u8; 32] {
    let mut input = vec![0];
    input.extend_from_slice(id.as_bytes());
    input.extend_from_slice(digest);
    hash(&input)
}
fn count_commit(root: &[u8; 32], count: usize) -> [u8; 32] {
    let mut input = vec![2];
    input.extend_from_slice(&(count as u64).to_be_bytes());
    input.extend_from_slice(root);
    hash(&input)
}
fn parent(left: &[u8; 32], right: &[u8; 32]) -> [u8; 32] {
    let mut input = vec![1];
    input.extend_from_slice(left);
    input.extend_from_slice(right);
    hash(&input)
}
fn decode_hash(value: &str) -> Result<[u8; 32], CrawlError> {
    if value.len() != 64 || !value.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(error());
    }
    let mut out = [0; 32];
    for (i, slot) in out.iter_mut().enumerate() {
        *slot = u8::from_str_radix(&value[2 * i..2 * i + 2], 16).map_err(|_| error())?;
    }
    Ok(out)
}
pub fn verify_inclusion(
    record: &[u8],
    link: &ProofLink,
    proof: &BatchProof,
) -> Result<(), CrawlError> {
    if record.len() > 16384
        || proof.request_der.len() > 8192
        || proof.response_der.len() > 90000
        || link.request_id.len() != 64
        || !link.request_id.bytes().all(|b| b.is_ascii_hexdigit())
    {
        return Err(error());
    }
    if link.profile != "oxcrawl-merkle-v1"
        || proof.profile != "oxcrawl-rfc3161-v1"
        || link.leaf_count == 0
        || link.leaf_count > 1024
        || link.leaf_index >= link.leaf_count
        || link.siblings.len() > 10
        || proof.root != link.root
        || hex(&hash(record)) != link.record_sha256
    {
        return Err(error());
    }
    let mut node = leaf(&link.request_id, &hash(record));
    let mut index = link.leaf_index;
    let mut count = link.leaf_count;
    for sibling in &link.siblings {
        if count <= 1 {
            return Err(error());
        }
        let sibling = decode_hash(sibling)?;
        node = if index.is_multiple_of(2) {
            parent(&node, &sibling)
        } else {
            parent(&sibling, &node)
        };
        count = count.div_ceil(2);
        index /= 2;
    }
    if count != 1
        || hex(&count_commit(&node, link.leaf_count)) != proof.root
        || proof.proof_key() != link.proof_key
    {
        return Err(error());
    }
    let request = STANDARD.decode(&proof.request_der).map_err(|_| error())?;
    let response = STANDARD.decode(&proof.response_der).map_err(|_| error())?;
    // Match the timestamp request imprint to the independently reconstructed Merkle root.
    verify_imprint(&request, count_commit(&node, link.leaf_count))?;
    if verify_response(&request, &response, None)? != proof.evidence {
        return Err(error());
    }
    Ok(())
}
impl BatchProof {
    pub fn proof_key(&self) -> String {
        format!("request-audit-v1/proofs/{}.json", self.root)
    }
}

/// Inputs retained by the website, not values supplied by an untrusted evidence service.
pub struct HistoricalRequest<'a> {
    pub method: &'a str,
    pub uri: &'a str,
    pub headers: &'a [(String, String)],
    pub body: &'a [u8],
}
pub struct TrustedSigner<'a> {
    pub identity: &'a str,
    pub key_id: &'a str,
    pub public_key: &'a [u8],
}
/// Verify BOTH crawler authorization and independent time. A TSA token alone does not
/// authenticate oxcrawl: anyone can obtain a timestamp for arbitrary bytes.
pub fn verify_request_receipt(
    request: HistoricalRequest<'_>,
    trusted: TrustedSigner<'_>,
    record: &[u8],
    link: &ProofLink,
    proof: &BatchProof,
) -> Result<TimestampEvidence, CrawlError> {
    use crate::request_signing::{
        RequestAuthorization, authorization_matches_target, verify_request,
    };
    if record.len() > 16384 {
        return Err(error());
    }
    let original = verify_request(
        request.method,
        request.uri,
        request.headers,
        request.body,
        trusted.identity,
        trusted.key_id,
        trusted.public_key,
        None,
    )?;
    let value: serde_json::Value = serde_json::from_slice(record).map_err(|_| error())?;
    if value["profile"] != "oxcrawl-audit-v1" {
        return Err(error());
    }
    let authorization: RequestAuthorization =
        serde_json::from_value(value["authorization"].clone()).map_err(|_| error())?;
    let get = |name: &str| {
        request
            .headers
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(name))
            .map(|(_, value)| value.trim_matches([' ', '\t']))
            .ok_or_else(error)
    };
    if authorization.billing != original.billing
        || authorization.request_id != original.request_id
        || link.request_id != original.request_id
        || authorization.created != original.created
        || authorization.expires != original.expires
        || authorization.method != request.method
        || authorization.key_id != trusted.key_id
        || authorization.signer != trusted.identity
        || authorization.signature != get("signature")?
        || authorization.signature_input != get("signature-input")?
        || authorization.content_digest != get("content-digest")?
        || authorization.content_type.as_deref()
            != request
                .headers
                .iter()
                .find(|(name, _)| name.eq_ignore_ascii_case("content-type"))
                .map(|(_, value)| value.trim_matches([' ', '\t']))
        || authorization.origin
            != url::Url::parse(request.uri)
                .map_err(|_| error())?
                .origin()
                .ascii_serialization()
        || !authorization_matches_target(&authorization, request.uri)?
    {
        return Err(error());
    }
    verify_inclusion(record, link, proof)?;
    if proof.evidence.generated_at.saturating_add(30) < authorization.created {
        return Err(error());
    }
    Ok(proof.evidence.clone())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn independently_generated_openssl_and_real_tsa_evidence_verifies_as_a_complete_chain() {
        let fixture: serde_json::Value =
            serde_json::from_str(include_str!("fixtures/inclusion.json")).unwrap();
        let query = include_bytes!("fixtures/inclusion.tsq");
        let reply = include_bytes!("fixtures/inclusion.tsr");
        let proof = BatchProof {
            profile: "oxcrawl-rfc3161-v1".into(),
            root: fixture["root"].as_str().unwrap().into(),
            request_der: STANDARD.encode(query),
            response_der: STANDARD.encode(reply),
            evidence: verify_response(query, reply, None).unwrap(),
        };
        let public = STANDARD
            .decode(fixture["public_key"].as_str().unwrap())
            .unwrap();
        for (index, row) in fixture["records"].as_array().unwrap().iter().enumerate() {
            let record = row["record"].as_str().unwrap().as_bytes();
            let link = ProofLink {
                profile: "oxcrawl-merkle-v1".into(),
                request_id: row["id"].as_str().unwrap().into(),
                record_sha256: hex(&hash(record)),
                leaf_index: index,
                leaf_count: 3,
                siblings: serde_json::from_value(row["siblings"].clone()).unwrap(),
                root: proof.root.clone(),
                proof_key: proof.proof_key(),
            };
            verify_inclusion(record, &link, &proof).unwrap();
            let headers: Vec<(String, String)> =
                serde_json::from_value(row["request"]["headers"].clone()).unwrap();
            let request = || HistoricalRequest {
                method: "GET",
                uri: row["request"]["uri"].as_str().unwrap(),
                headers: &headers,
                body: &[],
            };
            let trust = || TrustedSigner {
                identity: "https://crawler.example/",
                key_id: "fixture-key",
                public_key: &public,
            };
            verify_request_receipt(request(), trust(), record, &link, &proof).unwrap();
            assert!(
                verify_request_receipt(
                    request(),
                    TrustedSigner {
                        identity: "https://crawler.example/",
                        key_id: "fixture-key",
                        public_key: &[0; 32]
                    },
                    record,
                    &link,
                    &proof
                )
                .is_err(),
                "a valid TSA signature must not replace the crawler signature"
            );
            let mut wrong = link.clone();
            wrong.leaf_count = 4;
            assert!(
                verify_inclusion(record, &wrong, &proof).is_err(),
                "odd-node padding must not permit changing leaf count"
            );
            let mut wrong = proof.clone();
            wrong.evidence.generated_at += 1;
            assert!(verify_inclusion(record, &link, &wrong).is_err());
            let mut wrong = link.clone();
            wrong.siblings[0] = "é".repeat(32);
            assert!(verify_inclusion(record, &wrong, &proof).is_err());
        }
    }
}
