//! Rebuildable audit evidence worker. Durable source records and immutable proof links
//! live in regional S3. A fenced regional TiKV lease owns the durable checkpoint;
//! no local queue or checkpoint is authoritative.
use base64::{Engine, engine::general_purpose::STANDARD};
use crawl4rs_control::{AuditCursor, BlobStore, JobStore};
use crawl4rs_core::timestamp::proof::{BatchProof, ProofLink, verify_inclusion as verify_link};
use crawl4rs_core::{
    CrawlError, FetchRequest, Fetcher, request_signing::RequestAuthorization, timestamp,
};
use sha2::{Digest, Sha256};
use std::{
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

fn hash(bytes: &[u8]) -> [u8; 32] {
    Sha256::digest(bytes).into()
}
fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}
fn error() -> CrawlError {
    CrawlError::fetch("audit timestamp evidence unavailable or invalid")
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
/// Odd final nodes are duplicated; the profile fixes leaf count and leaf index.
fn tree(leaves: &[[u8; 32]]) -> ([u8; 32], Vec<Vec<[u8; 32]>>) {
    let mut levels = vec![leaves.to_vec()];
    while levels.last().unwrap().len() > 1 {
        let next = levels
            .last()
            .unwrap()
            .chunks(2)
            .map(|pair| parent(&pair[0], pair.get(1).unwrap_or(&pair[0])))
            .collect::<Vec<_>>();
        levels.push(next);
    }
    let paths = (0..leaves.len())
        .map(|mut index| {
            let mut path = Vec::new();
            for level in levels.iter().take(levels.len() - 1) {
                path.push(*level.get(index ^ 1).unwrap_or(&level[index]));
                index /= 2;
            }
            path
        })
        .collect();
    (
        count_commit(&levels.last().unwrap()[0], leaves.len()),
        paths,
    )
}
struct Row {
    id: String,
    digest: [u8; 32],
    bytes: Vec<u8>,
}

/// At most one configured publisher per regional service; duplicate publishers are safe
/// (create-only proof objects/links), but waste TSA calls. No credential or key is sent to TSA.
pub fn spawn_audit_anchor(
    jobs: Arc<dyn JobStore>,
    archive: Arc<dyn BlobStore>,
    transport: Arc<dyn Fetcher>,
    mut shutdown: crawl4rs_async::sync::watch::Receiver<bool>,
) -> crawl4rs_async::JoinHandle<()> {
    crawl4rs_async::spawn(async move {
        let mut seed = None;
        let mut tick = crawl4rs_async::interval(Duration::from_secs(60));
        tick.set_missed_tick_behavior(crawl4rs_async::MissedTickBehavior::Skip);
        loop {
            crawl4rs_async::select! { _=shutdown.changed()=>break,_=tick.tick()=>{} }
            // A single timeout bounds scan, network and storage work. Cancellation may leave
            // immutable orphan proofs; the next scan reconstructs links from durable records.
            if seed.is_none() {
                let first = archive.list_after("request-audit-v1/records/", "", 1).await;
                match first {
                    Ok(keys) => {
                        seed = Some(
                            keys.first()
                                .and_then(|key| key.split('/').nth(2))
                                .and_then(|minute| minute.parse::<u64>().ok())
                                .unwrap_or_else(|| {
                                    SystemTime::now()
                                        .duration_since(UNIX_EPOCH)
                                        .unwrap_or_default()
                                        .as_secs()
                                        / 60
                                        - 3
                                }),
                        );
                    }
                    Err(_) => {
                        tracing::warn!("regional audit inventory unavailable");
                        continue;
                    }
                }
            }
            let claim = match jobs.claim_audit_anchor(seed.unwrap()).await {
                Ok(Some(claim)) => claim,
                Ok(None) => continue,
                Err(_) => {
                    tracing::warn!("regional audit anchor claim unavailable");
                    continue;
                }
            };
            match crawl4rs_async::timeout(
                Duration::from_secs(45),
                anchor_batch(archive.as_ref(), transport.as_ref(), &claim.cursor),
            )
            .await
            {
                Ok(Ok((next, count, links))) => {
                    if jobs
                        .finish_audit_anchor(&claim, &next, &links)
                        .await
                        .is_err()
                    {
                        tracing::warn!(
                            "audit anchor lease lost; immutable proofs retained for recovery"
                        );
                    }
                    tracing::info!(anchored = count, "request audit timestamp scan completed");
                }
                _ => {
                    tracing::warn!(
                        "request audit timestamp scan failed; retained S3 records will be retried"
                    );
                }
            }
        }
    })
}
async fn anchor_batch(
    archive: &dyn BlobStore,
    transport: &dyn Fetcher,
    cursor: &AuditCursor,
) -> Result<(AuditCursor, usize, Vec<(String, String)>), CrawlError> {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|_| error())?
        .as_secs();
    if cursor.minute.saturating_add(3) > now / 60 {
        return Ok((cursor.clone(), 0, Vec::new()));
    }
    let prefix = format!("request-audit-v1/records/{:012}/", cursor.minute);
    let keys = archive
        .list_after(&prefix, &cursor.after, 1024)
        .await
        .map_err(|_| error())?;
    let next = if keys.len() == 1024 {
        AuditCursor {
            minute: cursor.minute,
            after: keys.last().unwrap().clone(),
        }
    } else {
        let after = format!("request-audit-v1/records/{:012}/~", cursor.minute);
        let following = archive
            .list_after("request-audit-v1/records/", &after, 1)
            .await
            .map_err(|_| error())?;
        let minute = following
            .first()
            .and_then(|key| key.split('/').nth(2))
            .and_then(|value| value.parse::<u64>().ok())
            .unwrap_or(now / 60 - 2)
            .max(cursor.minute + 1);
        AuditCursor {
            minute,
            after: String::new(),
        }
    };
    if keys.is_empty() {
        return Ok((next, 0, Vec::new()));
    }
    use futures_util::{StreamExt, TryStreamExt};
    let minute = cursor.minute;
    let candidates: Vec<_> = futures_util::stream::iter(keys)
        .map(|key| pending_record(archive, key, now, minute))
        .buffer_unordered(8)
        .try_collect()
        .await?;
    let mut rows = Vec::new();
    let mut links = Vec::new();
    for (pending, anchored) in candidates {
        if let Some(row) = pending {
            rows.push(row);
        }
        if let Some(link) = anchored {
            links.push(link);
        }
    }
    if rows.is_empty() {
        let count = links.len();
        return Ok((next, count, links));
    }
    rows.sort_by(|a, b| a.id.cmp(&b.id));
    if rows.windows(2).any(|r| r[0].id == r[1].id) {
        return Err(error());
    }
    let inputs = rows
        .iter()
        .map(|r| (r.id.clone(), r.digest))
        .collect::<Vec<_>>();
    let (root, paths) = crawl4rs_core::run_cpu(move || {
        tree(
            &inputs
                .iter()
                .map(|(id, digest)| leaf(id, digest))
                .collect::<Vec<_>>(),
        )
    })
    .await;
    let request = crawl4rs_core::run_cpu(move || timestamp::make_request(root)).await?;
    let response = transport
        .fetch(FetchRequest {
            url: "http://timestamp.digicert.com/".into(),
            method: "POST".into(),
            headers: vec![
                ("content-type".into(), "application/timestamp-query".into()),
                ("accept".into(), "application/timestamp-reply".into()),
            ],
            body: request.clone(),
            timeout: Duration::from_secs(10),
            follow_redirects: false,
            ..Default::default()
        })
        .await?;
    if response.status != 200 || response.truncated || response.body.len() > 65536 {
        return Err(error());
    }
    let response = response.body;
    let query = request.clone();
    let reply = response.clone();
    let evidence =
        crawl4rs_core::run_cpu(move || timestamp::verify_response(&query, &reply, Some(now)))
            .await?;
    let proof = BatchProof {
        profile: "oxcrawl-rfc3161-v1".into(),
        root: hex(&root),
        request_der: STANDARD.encode(request),
        response_der: STANDARD.encode(response),
        evidence,
    };
    let proof_key = proof.proof_key();
    let serialized = serde_json::to_vec(&proof).map_err(|_| error())?;
    let proof = match archive.put(&proof_key, &serialized).await {
        Ok(()) => proof,
        Err(_) => {
            let bytes = archive
                .get(&proof_key)
                .await
                .map_err(|_| error())?
                .ok_or_else(error)?;
            if bytes.len() > 100000 {
                return Err(error());
            }
            serde_json::from_slice(&bytes).map_err(|_| error())?
        }
    };
    for (index, (row, path)) in rows.iter().zip(paths).enumerate() {
        let link = ProofLink {
            profile: "oxcrawl-merkle-v1".into(),
            request_id: row.id.clone(),
            record_sha256: hex(&row.digest),
            leaf_index: index,
            leaf_count: rows.len(),
            siblings: path.iter().map(|h| hex(h)).collect(),
            root: hex(&root),
            proof_key: proof_key.clone(),
        };
        let record = row.bytes.clone();
        let test_link = link.clone();
        let test_proof = proof.clone();
        crawl4rs_core::run_cpu(move || verify_link(&record, &test_link, &test_proof)).await?;
        let key = format!("request-audit-v1/links/{}.json", row.id);
        let bytes = serde_json::to_vec(&link).map_err(|_| error())?;
        if archive.put(&key, &bytes).await.is_err()
            && archive.get(&key).await.map_err(|_| error())?.is_none()
        {
            return Err(error());
        }
        links.push((row.id.clone(), key));
    }
    Ok((next, links.len(), links))
}

async fn pending_record(
    archive: &dyn BlobStore,
    key: String,
    now: u64,
    minute: u64,
) -> Result<(Option<Row>, Option<(String, String)>), CrawlError> {
    let bytes = archive
        .get(&key)
        .await
        .map_err(|_| error())?
        .ok_or_else(error)?;
    if bytes.len() > 16384 {
        return Err(error());
    }
    let value: serde_json::Value = serde_json::from_slice(&bytes).map_err(|_| error())?;
    if value["profile"] == crawl4rs_core::request_signing::PRIVATE_AUDIT_PROFILE {
        return Ok((None, None));
    }
    let auth: RequestAuthorization =
        serde_json::from_value(value["authorization"].clone()).map_err(|_| error())?;
    if auth.created.saturating_add(90 * 86400) < now {
        return Ok((None, None));
    }
    if auth.created / 60 != minute || auth.created.saturating_add(120) > now {
        return Err(error());
    }
    if auth.request_id.len() != 64
        || !auth.request_id.bytes().all(|b| b.is_ascii_hexdigit())
        || !key.ends_with(&format!("/{}.json", auth.request_id))
    {
        return Err(error());
    }
    let link_key = format!("request-audit-v1/links/{}.json", auth.request_id);
    if let Some(link) = archive.get(&link_key).await.map_err(|_| error())? {
        if link.len() > 4096 {
            return Err(error());
        }
        let link: ProofLink = serde_json::from_slice(&link).map_err(|_| error())?;
        if !link.proof_key.starts_with("request-audit-v1/proofs/") || link.proof_key.len() > 128 {
            return Err(error());
        }
        let proof = archive
            .get(&link.proof_key)
            .await
            .map_err(|_| error())?
            .ok_or_else(error)?;
        if proof.len() > 100000 {
            return Err(error());
        }
        let proof: BatchProof = serde_json::from_slice(&proof).map_err(|_| error())?;
        let record = bytes.clone();
        crawl4rs_core::run_cpu(move || verify_link(&record, &link, &proof)).await?;
        return Ok((None, Some((auth.request_id, link_key))));
    }
    let for_hash = bytes.clone();
    let digest = crawl4rs_core::run_cpu(move || hash(&for_hash)).await;
    Ok((
        Some(Row {
            id: auth.request_id,
            digest,
            bytes,
        }),
        None,
    ))
}

/// The 256-bit request ID selects one receipt. The public body is the website,
/// signature and request ID. Billing, tenant identity and page content stay out.
pub(crate) async fn public_request_proof(
    jobs: &dyn JobStore,
    archive: &dyn BlobStore,
    id: &str,
    created: u64,
) -> Result<serde_json::Value, CrawlError> {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|_| error())?
        .as_secs();
    if id.len() != 64
        || !id
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        || created > now.saturating_add(30)
        || created.saturating_add(90 * 86400) < now
    {
        return Err(error());
    }
    let key = format!("request-audit-v1/records/{:012}/{id}.json", created / 60);
    let bytes = archive
        .get(&key)
        .await
        .map_err(|_| error())?
        .ok_or_else(error)?;
    if bytes.len() > 16384 {
        return Err(error());
    }
    let record: serde_json::Value = serde_json::from_slice(&bytes).map_err(|_| error())?;
    if record["profile"] != "oxcrawl-audit-v1"
        || record.get("crawl_id").is_some()
        || record.get("item_id").is_some()
        || record["authorization"]["request_id"] != id
        || record["authorization"]["created"] != created
    {
        return Err(error());
    }
    let public_record = crawl4rs_core::request_signing::public_audit_view(&record)?;
    if public_record["request_id"] != id || public_record["created"] != created {
        return Err(error());
    }
    let published = jobs
        .audit_proof_link(id, created / 60)
        .await
        .map_err(|_| error())?;
    let link = if let Some(key) = published {
        if key != format!("request-audit-v1/links/{id}.json") {
            return Err(error());
        }
        archive.get(&key).await.map_err(|_| error())?
    } else {
        None
    };
    let Some(link) = link else {
        return Ok(
            serde_json::json!({"state":"timestamp_pending","evidence":"prepared_authorization_not_delivery","record":public_record}),
        );
    };
    if link.len() > 4096 {
        return Err(error());
    }
    let link: ProofLink = serde_json::from_slice(&link).map_err(|_| error())?;
    if link.request_id != id
        || link.proof_key.len() > 128
        || !link.proof_key.starts_with("request-audit-v1/proofs/")
    {
        return Err(error());
    }
    let proof = archive
        .get(&link.proof_key)
        .await
        .map_err(|_| error())?
        .ok_or_else(error)?;
    if proof.len() > 100000 {
        return Err(error());
    }
    let proof: BatchProof = serde_json::from_slice(&proof).map_err(|_| error())?;
    let check = bytes.clone();
    let check_link = link.clone();
    let check_proof = proof.clone();
    crawl4rs_core::run_cpu(move || verify_link(&check, &check_link, &check_proof)).await?;
    Ok(
        serde_json::json!({"state":"timestamp_verified","evidence":"prepared_authorization_not_delivery","record":public_record,"inclusion":link,"timestamp":proof}),
    )
}

pub(crate) async fn search_audits(
    archive: &dyn BlobStore,
    url: String,
    from: u64,
    to: u64,
    after: String,
    include_private: bool,
) -> Result<serde_json::Value, CrawlError> {
    use futures_util::{StreamExt, TryStreamExt};
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|_| error())?
        .as_secs();
    if to < from
        || to - from > 300
        || to > now.saturating_add(30)
        || from.saturating_add(90 * 86400) < now
        || url.len() > 8192
    {
        return Err(error());
    }
    let prefix = "request-audit-v1/records/";
    let start = if after.is_empty() {
        format!("{prefix}{:012}/", from / 60)
    } else {
        let parts = after.split('/').collect::<Vec<_>>();
        let minute = parts
            .get(2)
            .and_then(|p| p.parse::<u64>().ok())
            .ok_or_else(error)?;
        if !after.starts_with(prefix)
            || after.len() > 160
            || parts.len() != 4
            || minute < from / 60
            || minute > to / 60
            || !parts[3]
                .strip_suffix(".json")
                .is_some_and(|id| id.len() == 64 && id.bytes().all(|b| b.is_ascii_hexdigit()))
        {
            return Err(error());
        }
        after
    };
    let keys = archive
        .list_after(prefix, &start, 128)
        .await
        .map_err(|_| error())?;
    let in_range = keys
        .iter()
        .take_while(|key| {
            key.split('/')
                .nth(2)
                .and_then(|m| m.parse::<u64>().ok())
                .is_some_and(|m| m <= to / 60)
        })
        .cloned()
        .collect::<Vec<_>>();
    let next = if keys.len() == 128 && in_range.len() == keys.len() {
        keys.last().cloned()
    } else {
        None
    };
    let matches: Vec<RequestAuthorization> = futures_util::stream::iter(in_range)
        .map(|key| {
            let url = url.clone();
            async move {
                let bytes = archive
                    .get(&key)
                    .await
                    .map_err(|_| error())?
                    .ok_or_else(error)?;
                if bytes.len() > 16384 {
                    return Err(error());
                }
                crawl4rs_core::run_cpu(move || {
                    let value: serde_json::Value =
                        serde_json::from_slice(&bytes).map_err(|_| error())?;
                    if !include_private
                        && value["profile"] == crawl4rs_core::request_signing::PRIVATE_AUDIT_PROFILE
                    {
                        return Ok(None);
                    }
                    let record: RequestAuthorization =
                        serde_json::from_value(value["authorization"].clone())
                            .map_err(|_| error())?;
                    if record.created < from || record.created > to {
                        return Ok(None);
                    }
                    if crawl4rs_core::request_signing::authorization_matches_target(&record, &url)?
                    {
                        Ok(Some(record))
                    } else {
                        Ok(None)
                    }
                })
                .await
            }
        })
        .buffer_unordered(8)
        .try_filter_map(|record| async move { Ok(record) })
        .try_collect()
        .await?;
    Ok(
        serde_json::json!({"matches":matches,"next_after":next,"evidence":"prepared_authorization_not_delivery"}),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use async_trait::async_trait;
    use crawl4rs_control::ControlError;
    struct NoIo;
    #[async_trait]
    impl BlobStore for NoIo {
        async fn put(&self, _: &str, _: &[u8]) -> Result<(), ControlError> {
            panic!("premature storage write")
        }
        async fn get(&self, _: &str) -> Result<Option<Vec<u8>>, ControlError> {
            panic!("premature storage read")
        }
        async fn delete(&self, _: &str) -> Result<(), ControlError> {
            panic!("premature storage delete")
        }
        async fn list_after(
            &self,
            _: &str,
            _: &str,
            _: usize,
        ) -> Result<Vec<String>, ControlError> {
            panic!("minute still allows late committed records")
        }
    }
    #[async_trait]
    impl Fetcher for NoIo {
        async fn fetch(&self, _: FetchRequest) -> Result<crawl4rs_core::FetchedPage, CrawlError> {
            panic!("premature timestamp request")
        }
    }
    #[tokio::test]
    async fn minute_boundary_does_not_skip_records_from_the_last_second_of_a_minute() {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs();
        let cursor = AuditCursor {
            minute: now / 60 - 2,
            after: String::new(),
        };
        let (next, count, links) = anchor_batch(&NoIo, &NoIo, &cursor).await.unwrap();
        assert_eq!(next, cursor);
        assert_eq!(count, 0);
        assert!(links.is_empty());
    }
    #[test]
    fn merkle_builder_matches_independent_python_fixture_with_an_odd_leaf_count() {
        let fixture: serde_json::Value = serde_json::from_str(include_str!(
            "../../core/src/timestamp/fixtures/inclusion.json"
        ))
        .unwrap();
        let leaves = fixture["records"]
            .as_array()
            .unwrap()
            .iter()
            .map(|row| {
                leaf(
                    row["id"].as_str().unwrap(),
                    &hash(row["record"].as_str().unwrap().as_bytes()),
                )
            })
            .collect::<Vec<_>>();
        let (root, paths) = tree(&leaves);
        assert_eq!(hex(&root), fixture["root"]);
        for (index, path) in paths.iter().enumerate() {
            assert_eq!(
                serde_json::json!(path.iter().map(|h| hex(h)).collect::<Vec<_>>()),
                fixture["records"][index]["siblings"]
            );
        }
    }
}
