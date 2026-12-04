//! Public archive projections, indexes and retention over the signing audit state.

use super::{key_text, prefix_end, txn_get, txn_put};
use crate::error::ControlError;
use sha2::{Digest, Sha256};
use tikv_client::Transaction;

pub(super) const PUBLIC_ORIGINS: &str = "c4/audit/public-origins/";
pub(super) const SIGNATURE_LOOKUP: &str = "c4/audit/signature/";
pub(super) const SIGNATURE_LOOKUP_EXPIRY: &str = "c4/audit/signature-expiry/";
pub(super) const SIGNATURE_LOOKUP_TTL: u64 = 90 * 86400;
pub(super) const PUBLIC_RETENTION_SECS: u64 = 90 * 86400;

pub(super) fn valid_signature_digest(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

pub(super) fn crawl_signature_digest(header: &str) -> Option<String> {
    let crawl = header
        .split_once(", bot=:")
        .map_or(header, |(crawl, _)| crawl);
    let value = crawl.strip_prefix("crawl=:")?.strip_suffix(':')?;
    let (encoded, padding) = value.split_at_checked(86)?;
    if padding != "=="
        || !encoded
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'+' | b'/'))
    {
        return None;
    }
    Some(
        Sha256::digest(value.as_bytes())
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect(),
    )
}

pub(super) const PUBLIC_RECORDS: &str = "c4/audit/public-records/";
pub(super) const PUBLIC_BY_ID: &str = "c4/audit/public-by-id/";
pub(super) const PUBLIC_BY_ORIGIN: &str = "c4/audit/public-by-origin/";
pub(super) const PUBLIC_ARCHIVE: &str = "c4/board/recent/";
pub(super) const PUBLIC_ARCHIVE_ORIGIN: &str = "c4/board/by-origin/";
pub(super) fn origin_digest(origin: &str) -> String {
    Sha256::digest(origin.as_bytes())
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

pub(super) fn departure_archive_keys(
    origin: &str,
    crawled_at: u64,
    suffix: &str,
) -> (String, String) {
    let inverted = format!("{:020}", u64::MAX - crawled_at);
    let digest = origin_digest(origin);
    (
        format!("{PUBLIC_ARCHIVE}{inverted}/{digest}/{suffix}"),
        departure_origin_index_key(&digest, &inverted, suffix),
    )
}

fn departure_origin_index_key(digest: &str, inverted: &str, suffix: &str) -> String {
    format!("{PUBLIC_ARCHIVE_ORIGIN}{digest}/{inverted}/{suffix}")
}
pub(super) enum PublicRecordQuery {
    Recent,
    Origin(String),
    Id(String),
}
pub(super) fn parse_archive_query(raw: &str) -> Result<PublicRecordQuery, ControlError> {
    match parse_public_record_query(raw) {
        Ok(PublicRecordQuery::Id(_)) => Err(ControlError::msg("invalid public crawl query")),
        Ok(query) => Ok(query),
        Err(err) => archive_origin_query(raw)
            .map(PublicRecordQuery::Origin)
            .ok_or(err),
    }
}

fn archive_origin_query(raw: &str) -> Option<String> {
    let raw = raw.trim();
    let raw = raw.split_once('#').map(|(head, _)| head).unwrap_or(raw);
    if raw.is_empty()
        || raw.len() > 2048
        || raw.contains('@')
        || raw.contains("://") && !raw.starts_with("http://") && !raw.starts_with("https://")
    {
        return None;
    }
    let candidate = if raw.starts_with("http://") || raw.starts_with("https://") {
        raw.to_string()
    } else {
        format!("https://{raw}")
    };
    let url = url::Url::parse(&candidate).ok()?;
    let host = url.host_str()?;
    if !matches!(url.scheme(), "http" | "https")
        || !url.username().is_empty()
        || url.password().is_some()
        || (!host.contains('.') && host.parse::<std::net::IpAddr>().is_err())
    {
        return None;
    }
    Some(url.origin().ascii_serialization())
}

pub(super) fn archive_entry(
    origin: &str,
    url: &str,
    crawled_at: u64,
    crawled_at_ms: u64,
    suffix: &str,
) -> Option<serde_json::Value> {
    if crawled_at == 0
        || origin.len() > 512
        || !(origin.starts_with("http://") || origin.starts_with("https://"))
        || !url.starts_with(origin)
        || url.len() > 2048
        || url.contains('#')
        || url.contains('@')
        || suffix.is_empty()
        || suffix.len() > 40
        || !suffix.bytes().all(|byte| byte.is_ascii_hexdigit())
    {
        return None;
    }
    Some(serde_json::json!({
        "origin": origin,
        "url": url,
        "crawled_at": crawled_at,
        "crawled_at_ms": crawled_at_ms,
    }))
}

pub(super) fn public_departure_crawl_id(id: &str) -> Option<&str> {
    (crate::crawl_owner(id).is_some() || uuid::Uuid::parse_str(id).is_ok()).then_some(id)
}

pub(super) fn project_archive_entry(
    value: &serde_json::Value,
    now: u64,
) -> Option<serde_json::Value> {
    let origin = value.get("origin")?.as_str()?;
    let crawled_at = value.get("crawled_at")?.as_u64()?;
    if crawled_at == 0
        || origin.len() > 512
        || !(origin.starts_with("http://") || origin.starts_with("https://"))
        || crawled_at.saturating_add(PUBLIC_RETENTION_SECS) < now
    {
        return None;
    }
    let stored = value
        .get("url")
        .and_then(|item| item.as_str())
        .unwrap_or(origin);
    let url = if stored.starts_with(origin)
        && stored.len() <= 2048
        && !stored.contains('#')
        && !stored.contains('@')
    {
        stored
    } else {
        origin
    };
    let crawled_at_ms = value
        .get("crawled_at_ms")
        .and_then(|item| item.as_u64())
        .filter(|millis| millis / 1000 == crawled_at)
        .unwrap_or(crawled_at.saturating_mul(1000));
    let mut entry = serde_json::json!({
        "origin": origin,
        "url": url,
        "crawled_at": crawled_at,
        "crawled_at_ms": crawled_at_ms,
    });
    if let Some(id) = value
        .get("crawl_id")
        .and_then(serde_json::Value::as_str)
        .and_then(public_departure_crawl_id)
    {
        entry["crawl_id"] = serde_json::json!(id);
    }
    Some(entry)
}

pub(super) fn archive_cursor(after: &str) -> Result<(), ControlError> {
    let inverted_ok =
        |value: &str| value.len() == 20 && value.bytes().all(|byte| byte.is_ascii_digit());
    let suffix_ok = |value: &str| {
        !value.is_empty() && value.len() <= 40 && value.bytes().all(|byte| byte.is_ascii_hexdigit())
    };
    let digest_ok =
        |value: &str| value.len() == 64 && value.bytes().all(|byte| byte.is_ascii_hexdigit());
    let valid = after.split_once('/').is_some_and(|(inverted, rest)| {
        inverted_ok(inverted)
            && match rest.split_once('/') {
                Some((digest, suffix)) => digest_ok(digest) && suffix_ok(suffix),
                None => suffix_ok(rest),
            }
    });
    if valid {
        Ok(())
    } else {
        Err(ControlError::msg("invalid public crawl record cursor"))
    }
}

pub(super) fn parse_public_record_query(raw: &str) -> Result<PublicRecordQuery, ControlError> {
    let raw = raw.trim();
    if raw.is_empty() {
        return Ok(PublicRecordQuery::Recent);
    }
    if raw.len() > 512 {
        return Err(ControlError::msg("invalid public crawl query"));
    }
    if raw.len() == 64 && raw.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        return Ok(PublicRecordQuery::Id(raw.to_ascii_lowercase()));
    }
    if raw.contains("://") && !raw.starts_with("http://") && !raw.starts_with("https://") {
        return Err(ControlError::msg("invalid public crawl query"));
    }
    let candidate = if raw.starts_with("http://") || raw.starts_with("https://") {
        raw.to_string()
    } else {
        format!("https://{raw}")
    };
    let url =
        url::Url::parse(&candidate).map_err(|_| ControlError::msg("invalid public crawl query"))?;
    let host = url
        .host_str()
        .ok_or_else(|| ControlError::msg("invalid public crawl query"))?;
    if !matches!(url.scheme(), "http" | "https")
        || !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
        || (url.path() != "/" && !url.path().is_empty())
        || (!host.contains('.') && host.parse::<std::net::IpAddr>().is_err())
        || url.origin().ascii_serialization() != url[..url::Position::BeforePath]
    {
        return Err(ControlError::msg("invalid public crawl query"));
    }
    Ok(PublicRecordQuery::Origin(
        url.origin().ascii_serialization(),
    ))
}
pub(super) fn public_record_page(
    records: Vec<serde_json::Value>,
    next_after: Option<String>,
    query: String,
) -> serde_json::Value {
    serde_json::json!({
        "profile": "oxcrawl-public-records-v1",
        "evidence": "request_authorized_not_delivery",
        "query": query,
        "records": records,
        "next_after": next_after,
    })
}
pub(super) fn public_record_cursor(after: &str) -> Result<(), ControlError> {
    let Some((created, id)) = after.split_once('/') else {
        return Err(ControlError::msg("invalid public crawl record cursor"));
    };
    if created.len() == 20
        && created.bytes().all(|byte| byte.is_ascii_digit())
        && id.len() == 64
        && id.bytes().all(|byte| byte.is_ascii_hexdigit())
        && !after[created.len() + 1..].contains('/')
    {
        Ok(())
    } else {
        Err(ControlError::msg("invalid public crawl record cursor"))
    }
}
fn public_record_key(key: &str) -> bool {
    key.strip_prefix(PUBLIC_RECORDS)
        .is_some_and(|rest| public_record_cursor(rest).is_ok())
}
const PUBLIC_COUNT: &str = "c4/audit/public-count";
const PUBLIC_GC_CURSOR: &str = "c4/audit/public-gc-cursor";
async fn public_count(txn: &mut Transaction) -> Result<u64, ControlError> {
    let value = txn
        .get_for_update(PUBLIC_COUNT.to_string())
        .await
        .map_err(|_| ControlError::msg("public registry count unavailable"))?;
    value
        .map(|v| {
            serde_json::from_slice(&v)
                .map_err(|_| ControlError::msg("invalid public registry count"))
        })
        .transpose()
        .map(|v| v.unwrap_or(0))
}
pub(super) async fn register_public_origin(
    txn: &mut Transaction,
    key: &str,
    value: &serde_json::Value,
) -> Result<(), ControlError> {
    let prior = txn
        .get_for_update(key.to_string())
        .await
        .map_err(|_| ControlError::msg("public registry unavailable"))?;
    if prior.is_none() {
        let count = public_count(txn).await?;
        if count >= 100_000 {
            return Err(ControlError::msg(
                "public registry capacity reached; request blocked until expired entries are reclaimed",
            ));
        }
        txn_put(
            txn,
            PUBLIC_COUNT,
            &serde_json::to_vec(&(count + 1))
                .map_err(|_| ControlError::msg("public registry encoding failed"))?,
        )
        .await?;
    }
    if let Some(prior) = prior {
        let prior: serde_json::Value = serde_json::from_slice(&prior)
            .map_err(|_| ControlError::msg("invalid public registry entry"))?;
        if prior["last_authorized_at"].as_u64() > value["last_authorized_at"].as_u64() {
            return Ok(());
        }
    }
    txn_put(
        txn,
        key,
        &serde_json::to_vec(value)
            .map_err(|_| ControlError::msg("public registry encoding failed"))?,
    )
    .await
}
fn archive_key_parts(key: &str) -> Option<(&str, &str, &str)> {
    let rest = key.strip_prefix(PUBLIC_ARCHIVE)?;
    let mut parts = rest.split('/');
    let inverted = parts.next()?;
    let digest = parts.next()?;
    let suffix = parts.next()?;
    if parts.next().is_some() {
        return None;
    }
    Some((digest, inverted, suffix))
}

async fn gc_public_archive(txn: &mut Transaction, now: u64) -> Result<(), ControlError> {
    let cutoff = now.saturating_sub(PUBLIC_RETENTION_SECS);
    let start = format!(
        "{PUBLIC_ARCHIVE}{:020}/",
        (u64::MAX - cutoff).saturating_add(1)
    );
    let expired = txn
        .scan(start..prefix_end(PUBLIC_ARCHIVE), 4096)
        .await
        .map_err(|_| ControlError::msg("public archive GC unavailable"))?;
    for pair in expired {
        let key = key_text(pair.key());
        if let Some((digest, inverted, suffix)) = archive_key_parts(&key) {
            txn.delete(departure_origin_index_key(digest, inverted, suffix))
                .await
                .map_err(|_| ControlError::msg("public archive GC delete failed"))?;
        }
        txn.delete(key)
            .await
            .map_err(|_| ControlError::msg("public archive GC delete failed"))?;
    }
    Ok(())
}

pub(super) async fn gc_public_origins(txn: &mut Transaction, now: u64) -> Result<(), ControlError> {
    let expired_events = txn
        .scan(
            "c4/audit/event-expiry/".to_string()
                ..format!("c4/audit/event-expiry/{:012}/", now / 60),
            4096,
        )
        .await
        .map_err(|_| ControlError::msg("audit event GC unavailable"))?;
    for pair in expired_events {
        let event = String::from_utf8_lossy(pair.value()).into_owned();
        if !event.starts_with("c4/e/") || event.len() > 512 {
            return Err(ControlError::msg("invalid audit event expiry pointer"));
        }
        txn.delete(event)
            .await
            .map_err(|_| ControlError::msg("audit event GC delete failed"))?;
        txn.delete(pair.key().clone())
            .await
            .map_err(|_| ControlError::msg("audit event expiry GC failed"))?;
    }
    let expired_signatures = txn
        .scan(
            SIGNATURE_LOOKUP_EXPIRY.to_string()
                ..format!("{SIGNATURE_LOOKUP_EXPIRY}{:012}/", now / 60),
            4096,
        )
        .await
        .map_err(|_| ControlError::msg("signing lookup GC unavailable"))?;
    for pair in expired_signatures {
        let marker = key_text(pair.key());
        let digest = marker
            .strip_prefix(SIGNATURE_LOOKUP_EXPIRY)
            .and_then(|value| value.split_once('/'))
            .map(|(_, digest)| digest)
            .filter(|digest| valid_signature_digest(digest))
            .ok_or_else(|| ControlError::msg("invalid signing lookup expiry key"))?;
        txn.delete(format!("{SIGNATURE_LOOKUP}{digest}"))
            .await
            .map_err(|_| ControlError::msg("signing lookup GC delete failed"))?;
        txn.delete(marker)
            .await
            .map_err(|_| ControlError::msg("signing lookup expiry GC delete failed"))?;
    }
    let cutoff = now.saturating_sub(90 * 86400) / 60;
    let expired = txn
        .scan(
            "c4/audit/receipts/".to_string()..format!("c4/audit/receipts/{cutoff:012}/"),
            4096,
        )
        .await
        .map_err(|_| ControlError::msg("audit receipt GC unavailable"))?;
    for pair in expired {
        txn.delete(pair.key().clone())
            .await
            .map_err(|_| ControlError::msg("audit receipt GC delete failed"))?;
    }
    let record_cutoff = now.saturating_sub(PUBLIC_RETENTION_SECS);
    let expired_records = txn
        .scan(
            PUBLIC_RECORDS.to_string()..format!("{PUBLIC_RECORDS}{record_cutoff:020}/"),
            4096,
        )
        .await
        .map_err(|_| ControlError::msg("public crawl record GC unavailable"))?;
    for pair in expired_records {
        let key = key_text(pair.key());
        if !public_record_key(&key) {
            return Err(ControlError::msg("invalid public crawl record key"));
        }
        let raw = pair.value();
        let value: serde_json::Value = serde_json::from_slice(raw)
            .map_err(|_| ControlError::msg("invalid public crawl record"))?;
        let value = crawl4rs_core::request_signing::parse_public_crawl_record(&value)
            .map_err(|_| ControlError::msg("invalid public crawl record"))?;
        let id = value["request_id"]
            .as_str()
            .ok_or_else(|| ControlError::msg("invalid public crawl record"))?;
        let origin = value["origin"]
            .as_str()
            .ok_or_else(|| ControlError::msg("invalid public crawl record"))?;
        let created = value["created"]
            .as_u64()
            .ok_or_else(|| ControlError::msg("invalid public crawl record"))?;
        txn.delete(key)
            .await
            .map_err(|_| ControlError::msg("public crawl record GC delete failed"))?;
        txn.delete(format!("{PUBLIC_BY_ID}{id}"))
            .await
            .map_err(|_| ControlError::msg("public crawl record GC delete failed"))?;
        txn.delete(format!(
            "{PUBLIC_BY_ORIGIN}{}/{created:020}/{id}",
            origin_digest(origin)
        ))
        .await
        .map_err(|_| ControlError::msg("public crawl record GC delete failed"))?;
    }
    gc_public_archive(txn, now).await?;
    let after = txn_get(txn, PUBLIC_GC_CURSOR)
        .await?
        .map(|v| String::from_utf8_lossy(&v).into_owned())
        .unwrap_or_default();
    let start = if after.is_empty() {
        PUBLIC_ORIGINS.into()
    } else {
        format!("{after}\0")
    };
    let rows = txn
        .scan(start..prefix_end(PUBLIC_ORIGINS), 512)
        .await
        .map_err(|_| ControlError::msg("public registry GC unavailable"))?;
    let mut removed = 0u64;
    let mut last = String::new();
    for row in rows {
        last = key_text(row.key());
        if let Some(bytes) = txn
            .get_for_update(last.clone())
            .await
            .map_err(|_| ControlError::msg("public registry GC read failed"))?
        {
            let value: serde_json::Value = serde_json::from_slice(&bytes)
                .map_err(|_| ControlError::msg("invalid public registry entry"))?;
            if value["last_authorized_at"]
                .as_u64()
                .unwrap_or(0)
                .saturating_add(PUBLIC_RETENTION_SECS)
                < now
            {
                txn.delete(last.clone())
                    .await
                    .map_err(|_| ControlError::msg("public registry GC delete failed"))?;
                removed += 1;
            }
        }
    }
    if removed > 0 {
        let count = public_count(txn).await?;
        txn_put(
            txn,
            PUBLIC_COUNT,
            &serde_json::to_vec(&count.saturating_sub(removed))
                .map_err(|_| ControlError::msg("public registry count encoding failed"))?,
        )
        .await?;
    }
    txn_put(txn, PUBLIC_GC_CURSOR, last.as_bytes()).await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn archive_indexes_keep_the_persisted_key_and_cursor_formats() {
        let (recent, by_origin) =
            departure_archive_keys("https://example.com", 1_700_000_000, "a123");
        let digest = "100680ad546ce6a577f42f52df33b4cfdca756859e664b8d7de329b150d09ce9";
        let inverted = "18446744072009551615";
        assert_eq!(recent, format!("c4/board/recent/{inverted}/{digest}/a123"));
        assert_eq!(
            by_origin,
            format!("c4/board/by-origin/{digest}/{inverted}/a123")
        );
        let (parsed_digest, parsed_inverted, suffix) = archive_key_parts(&recent).unwrap();
        assert_eq!(
            departure_origin_index_key(parsed_digest, parsed_inverted, suffix),
            by_origin
        );
        assert!(archive_cursor(recent.strip_prefix("c4/board/recent/").unwrap()).is_ok());
        assert!(archive_cursor(&format!("{inverted}/a123")).is_ok());
        assert!(archive_cursor(&format!("{inverted}/{digest}/a123/extra")).is_err());
        assert!(archive_cursor(&format!("{inverted}/{digest}/")).is_err());
    }

    #[test]
    fn signature_lookup_uses_only_the_crawl_signature() {
        let signature = format!("crawl=:{}==:", "a".repeat(86));
        let digest = crawl_signature_digest(&signature).unwrap();
        assert!(valid_signature_digest(&digest));
        assert_eq!(
            crawl_signature_digest(&format!("{signature}, bot=:AA==:")),
            Some(digest)
        );
        assert!(crawl_signature_digest("crawl=:AA==:").is_none());
    }

    #[test]
    fn public_queries_accept_a_website_or_request_id() {
        assert!(matches!(
            parse_public_record_query("").unwrap(),
            PublicRecordQuery::Recent
        ));
        assert!(matches!(
            parse_public_record_query("example.com").unwrap(),
            PublicRecordQuery::Origin(origin) if origin == "https://example.com"
        ));
        assert!(matches!(
            parse_public_record_query("https://example.com/").unwrap(),
            PublicRecordQuery::Origin(origin) if origin == "https://example.com"
        ));
        assert!(matches!(
            parse_public_record_query("http://example.com/").unwrap(),
            PublicRecordQuery::Origin(origin) if origin == "http://example.com"
        ));
        let id = "ab".repeat(32);
        assert!(matches!(
            parse_public_record_query(&id.to_ascii_uppercase()).unwrap(),
            PublicRecordQuery::Id(found) if found == id
        ));
        assert!(parse_public_record_query("https://example.com/secret").is_err());
        assert!(parse_public_record_query("customer-name").is_err());
    }

    #[test]
    fn anonymous_archive_shows_public_crawl_metadata() {
        assert!(matches!(
            parse_archive_query("example.com").unwrap(),
            PublicRecordQuery::Origin(origin) if origin == "https://example.com"
        ));
        assert!(matches!(
            parse_archive_query("https://example.com/docs/intro?q=1").unwrap(),
            PublicRecordQuery::Origin(origin) if origin == "https://example.com"
        ));
        assert!(parse_archive_query(&"ab".repeat(32)).is_err());
        let mut stored = serde_json::json!({
            "origin": "https://example.com",
            "url": "https://example.com/docs/intro?q=1",
            "crawled_at": 1_700_000_000_u64,
            "crawled_at_ms": 1_700_000_000_123_u64,
            "signature": "crawl=:secret:",
            "request_id": "ab".repeat(32),
            "billing": {"reservation": "customer-hold"}
        });
        let entry = project_archive_entry(&stored, 1_700_000_100).unwrap();
        let text = entry.to_string();
        assert_eq!(entry["origin"], "https://example.com");
        assert_eq!(entry["url"], "https://example.com/docs/intro?q=1");
        assert_eq!(entry["crawled_at"], 1_700_000_000_u64);
        assert_eq!(entry["crawled_at_ms"], 1_700_000_000_123_u64);
        assert!(!text.contains("signature"));
        assert!(!text.contains("request_id"));
        assert!(!text.contains("customer-hold"));
        assert!(entry.get("crawl_id").is_none());
        let id = "ap-northeast-1~7c9d9a51-7149-405a-bfa6-cba4e1b2157e";
        stored["crawl_id"] = serde_json::json!(id);
        let entry = project_archive_entry(&stored, 1_700_000_100).unwrap();
        assert_eq!(entry["crawl_id"], id);
        stored["crawl_id"] = serde_json::json!("invalid-task-id");
        assert!(
            project_archive_entry(&stored, 1_700_000_100)
                .unwrap()
                .get("crawl_id")
                .is_none()
        );
        let last_visible = 1_700_000_000 + PUBLIC_RETENTION_SECS;
        assert!(project_archive_entry(&stored, last_visible).is_some());
        assert!(project_archive_entry(&stored, last_visible + 1).is_none());
    }
}
