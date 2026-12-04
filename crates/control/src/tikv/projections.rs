//! TiKV storage and expiry indexing for retained extracted page values.

use super::{key_text, txn_error, txn_put};
use crate::error::ControlError;
use crate::job::{extracted_expiry, redact_expired_projection};
use serde_json::Value;
use std::time::{SystemTime, UNIX_EPOCH};
use tikv_client::Transaction;

const PROJECTION_EXPIRY: &str = "c4/projection-expiry/";
const PROJECTION_EXPIRY_BATCH: u32 = 128;

pub(super) fn projection_expiry_key(expires: u64, page_key: &str) -> String {
    format!("{PROJECTION_EXPIRY}{expires:020}/{page_key}")
}

fn indexed_page(marker: &str) -> Result<&str, ControlError> {
    marker
        .strip_prefix(PROJECTION_EXPIRY)
        .and_then(|rest| rest.split_once('/'))
        .map(|(_, target)| target)
        .filter(|target| target.starts_with("c4/p/"))
        .ok_or_else(|| ControlError::msg("invalid extracted value expiry index"))
}

fn prepare_page(body: &mut Value, now: Option<u64>) -> Result<Option<u64>, ControlError> {
    let has_artifacts = body["artifacts"]
        .as_array()
        .is_some_and(|refs| !refs.is_empty());
    if let Some(cutoff) = body
        .pointer("/policy/approval_expires_at")
        .and_then(Value::as_u64)
    {
        if has_artifacts {
            return Err(ControlError::msg(
                "timed source approvals require inline storage",
            ));
        }
        if now.is_none_or(|now| now >= cutoff)
            && let Some(body) = body.as_object_mut()
        {
            body.remove("extracted");
        }
    }
    let Some(expires) = extracted_expiry(body) else {
        return Ok(None);
    };
    if has_artifacts {
        return Err(ControlError::msg(
            "expiring extracted values require inline storage",
        ));
    }
    redact_expired_projection(body, now.unwrap_or(0));
    Ok(body
        .get("extracted")
        .filter(|value| !value.is_null())
        .map(|_| expires))
}

pub(super) async fn write_page_with_retention(
    txn: &mut Transaction,
    key: String,
    body: &mut Value,
) -> Result<(), ControlError> {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .ok()
        .map(|now| now.as_secs());
    if let Some(expires) = prepare_page(body, now)? {
        txn_put(txn, &projection_expiry_key(expires, &key), b"1").await?;
    }
    txn_put(txn, &key, body.to_string().as_bytes()).await
}

pub(super) async fn purge_projection_batch(
    txn: &mut Transaction,
    now: u64,
) -> Result<usize, ControlError> {
    let end = format!("{PROJECTION_EXPIRY}{:020}/", now.saturating_add(1));
    let rows = txn
        .scan(PROJECTION_EXPIRY.to_string()..end, PROJECTION_EXPIRY_BATCH)
        .await
        .map_err(txn_error)?
        .collect::<Vec<_>>();
    let count = rows.len();
    for row in rows {
        let marker = key_text(row.key());
        let target = indexed_page(&marker)?;
        if let Some(bytes) = txn
            .get_for_update(target.to_owned())
            .await
            .map_err(txn_error)?
        {
            let mut body: Value = serde_json::from_slice(&bytes)
                .map_err(|_| ControlError::msg("invalid indexed page"))?;
            if redact_expired_projection(&mut body, now) {
                txn_put(txn, target, body.to_string().as_bytes()).await?;
            }
        }
        txn.delete(marker).await.map_err(txn_error)?;
    }
    Ok(count)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn expiry_markers_keep_the_persisted_format_and_point_to_pages() {
        let page = "c4/p/ap-northeast-1~crawl/00000000000000000001";
        let marker = projection_expiry_key(123, page);
        assert_eq!(
            marker,
            format!("c4/projection-expiry/00000000000000000123/{page}")
        );
        assert_eq!(indexed_page(&marker).unwrap(), page);
        assert!(indexed_page("c4/projection-expiry/00000000000000000123/c4/c/crawl").is_err());
    }

    #[test]
    fn publication_indexes_only_live_extracted_values() {
        let body = json!({"extracted":{"count":7},"card":{"success":true},
                          "policy":{"extracted_expires_at":25,"approval_expires_at":30}});
        assert_eq!(prepare_page(&mut body.clone(), Some(24)).unwrap(), Some(25));
        let mut expired = body.clone();
        assert_eq!(prepare_page(&mut expired, Some(25)).unwrap(), None);
        assert!(expired.get("extracted").is_none());
        assert_eq!(expired["card"]["success"], true);

        let mut approval_expired = body.clone();
        approval_expired["policy"]["approval_expires_at"] = json!(24);
        assert_eq!(prepare_page(&mut approval_expired, Some(24)).unwrap(), None);
        assert!(approval_expired.get("extracted").is_none());

        let mut empty = body.clone();
        empty["extracted"] = Value::Null;
        assert_eq!(prepare_page(&mut empty, Some(24)).unwrap(), None);

        let mut no_clock = body;
        assert_eq!(prepare_page(&mut no_clock, None).unwrap(), None);
        assert!(no_clock.get("extracted").is_none());
    }

    #[test]
    fn timed_approvals_and_expiring_projections_reject_external_artifacts() {
        for (field, message) in [
            (
                "approval_expires_at",
                "timed source approvals require inline storage",
            ),
            (
                "extracted_expires_at",
                "expiring extracted values require inline storage",
            ),
        ] {
            let mut body = json!({"policy":{(field):30},"artifacts":[{"key":"object"}]});
            assert_eq!(
                prepare_page(&mut body, Some(29)).unwrap_err().to_string(),
                message
            );
        }
    }
}
