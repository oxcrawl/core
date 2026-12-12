//! Explicit offline verification of evidence captured from an owned deployment fixture.
//! Ordinary file I/O is confined to this test, never to a production verifier path.
use base64::{
    Engine,
    engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD},
};
use oxcrawl_core::{
    request_signing::verify_request,
    timestamp::proof::{
        BatchProof, HistoricalRequest, ProofLink, TrustedSigner, verify_request_receipt,
    },
};
use serde_json::Value;
use std::collections::HashSet;

#[test]
#[ignore = "requires explicit owned-fixture capture directory"]
fn deployed_wire_signatures_and_timestamp_receipts_verify_offline() {
    let root = std::path::PathBuf::from(
        std::env::var("OXCRAWL_VERIFY_CAPTURE").expect("capture directory"),
    );
    let keys: Value =
        serde_json::from_slice(&std::fs::read(root.join("keys.json")).unwrap()).unwrap();
    let trusted = &keys["keys"][0];
    let key = URL_SAFE_NO_PAD
        .decode(trusted["x"].as_str().unwrap())
        .unwrap();
    let wire = std::fs::read_to_string(root.join("wire.jsonl")).unwrap();
    let mut ids = HashSet::new();
    let mut nonces = HashSet::new();
    let mut receipts = 0;
    for line in wire.lines() {
        let row: Value = serde_json::from_str(line).unwrap();
        if row["signature"].as_str().unwrap_or("").is_empty() {
            continue;
        }
        assert_eq!(row["method"], "GET");
        assert!(
            row["uri"]
                .as_str()
                .unwrap()
                .starts_with("https://oxcrawl.com/health")
        );
        let client = row["cf_client"].as_str().unwrap();
        assert!(client.parse::<std::net::Ipv4Addr>().is_ok(), "{client}");
        let mut headers = [
            "signature",
            "signature-input",
            "content-digest",
            "oxcrawl-request-id",
            "oxcrawl-signer",
            "oxcrawl-signature-version",
        ]
        .into_iter()
        .map(|k| (k.to_string(), row[k].as_str().unwrap().to_string()))
        .collect::<Vec<_>>();
        if matches!(row["oxcrawl-signature-version"].as_str(), Some("2" | "3")) {
            headers.push((
                "oxcrawl-billing".into(),
                row["oxcrawl-billing"]
                    .as_str()
                    .expect("v2 billing capture")
                    .into(),
            ));
        }
        let method = row["method"].as_str().unwrap();
        let uri = row["uri"].as_str().unwrap();
        let identity = keys["identity"].as_str().unwrap();
        let kid = trusted["kid"].as_str().unwrap();
        if let Some(agent) = row["signature-agent"]
            .as_str()
            .filter(|value| !value.is_empty())
        {
            headers.push(("signature-agent".into(), agent.into()));
        }
        let verified =
            verify_request(method, uri, &headers, &[], identity, kid, &key, None).unwrap();
        assert!(
            ids.insert(verified.request_id.clone()),
            "wire request ID reused"
        );
        assert!(nonces.insert(verified.nonce.clone()), "wire nonce reused");
        let path = root.join(format!("receipt-{}.json", verified.request_id));
        let value: Value = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
        assert_eq!(value["state"], "timestamp_verified");
        let link: ProofLink = serde_json::from_value(value["inclusion"].clone()).unwrap();
        let proof: BatchProof = serde_json::from_value(value["timestamp"].clone()).unwrap();
        assert_eq!(link.request_id, verified.request_id);
        assert_eq!(proof.root, link.root);
        if let Some(encoded) = value["record_base64"].as_str() {
            let record = STANDARD.decode(encoded).unwrap();
            let evidence = verify_request_receipt(
                HistoricalRequest {
                    method,
                    uri,
                    headers: &headers,
                    body: &[],
                },
                TrustedSigner {
                    identity,
                    key_id: kid,
                    public_key: &key,
                },
                &record,
                &link,
                &proof,
            )
            .unwrap();
            assert!(evidence.generated_at >= verified.created.saturating_sub(30));
        } else {
            let record = &value["record"];
            assert_eq!(record["request_id"], verified.request_id);
            assert_eq!(record["origin"], "https://oxcrawl.com");
            assert_eq!(record["signature"], row["signature"]);
            for forbidden in [
                "billing", "tenant", "page_id", "crawl_id", "markdown", "html",
            ] {
                assert!(record.get(forbidden).is_none(), "{forbidden}");
            }
            assert!(!record["origin"].as_str().unwrap().contains("/health"));
            let request = STANDARD.decode(&proof.request_der).unwrap();
            let response = STANDARD.decode(&proof.response_der).unwrap();
            let evidence =
                oxcrawl_core::timestamp::verify_response(&request, &response, None).unwrap();
            assert!(evidence.generated_at >= verified.created.saturating_sub(30));
            assert_eq!(evidence.root_sha256, proof.evidence.root_sha256);
        }
        receipts += 1;
    }
    assert!(
        receipts >= 3,
        "need repeated HTTP and browser fixture receipts"
    );
    println!(
        "Verified {receipts} distinct production wire signatures, fixed egress and complete independent timestamp chains offline"
    );
}
