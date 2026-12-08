use super::ControlError;
use super::Transaction;
use crate::PublisherCommand;
use serde_json::Value;
use serde_json::json;
fn encode(s: &str) -> String {
    s.as_bytes().iter().map(|b| format!("{b:02x}")).collect()
}
fn decode(v: &[u8]) -> Result<Value, ControlError> {
    serde_json::from_slice(v).map_err(|_| ControlError::msg("invalid publisher record"))
}
async fn put(txn: &mut Transaction, key: &str, v: &Value) -> Result<(), ControlError> {
    super::txn_put(
        txn,
        key,
        &serde_json::to_vec(v).map_err(|_| ControlError::msg("invalid publisher record"))?,
    )
    .await
}
pub(super) async fn apply(
    txn: &mut Transaction,
    command: &PublisherCommand,
) -> Result<Value, ControlError> {
    match command {
        PublisherCommand::Batch { id } => decode(
            &super::txn_get(txn, &format!("c4/publisher/v3/batch/{id}"))
                .await?
                .ok_or_else(|| ControlError::msg("missing payout batch"))?,
        ),
        PublisherCommand::List {
            origin,
            after,
            limit,
        } => {
            let prefix = format!("c4/publisher/v3/accrual/{}/", encode(origin));
            let start = if after.is_empty() {
                prefix.clone()
            } else {
                format!("{prefix}{after}\0")
            };
            let rows = txn
                .scan(start..super::prefix_end(&prefix), limit + 1)
                .await
                .map_err(|_| ControlError::msg("publisher scan failed"))?
                .collect::<Vec<_>>();
            let more = rows.len() > usize::try_from(*limit).unwrap_or(100);
            let mut next = None;
            let mut entries = Vec::new();
            for row in rows
                .into_iter()
                .take(usize::try_from(*limit).unwrap_or(100))
            {
                let cursor = super::key_text(row.key())
                    .strip_prefix(&prefix)
                    .ok_or_else(|| ControlError::msg("publisher cursor mismatch"))?
                    .to_string();
                let mut v = decode(row.value())?;
                v["cursor"] = json!(cursor);
                next = Some(cursor);
                entries.push(v);
            }
            Ok(json!({"entries":entries,"next":if more {next}else{None}}))
        }
        PublisherCommand::Claim { origin, owner } => {
            let key = format!("c4/publisher/v3/owner/{}", encode(origin));
            if let Some(raw) = super::txn_get(txn, &key).await? {
                let prior = decode(&raw)?;
                if prior["owner"] != *owner {
                    return Err(ControlError::msg(
                        "publisher already claimed; ownership transfer requires review",
                    ));
                }
                return Ok(prior);
            }
            let v = json!({"origin":origin,"owner":owner,"claimed_at":super::unix_ms()/1000});
            put(txn, &key, &v).await?;
            Ok(v)
        }
        PublisherCommand::Prepare {
            origin,
            owner,
            id,
            asset,
            entries,
        } => {
            let key = format!("c4/publisher/v3/batch/{id}");
            let request = json!(command);
            if let Some(raw) = super::txn_get(txn, &key).await? {
                let prior = decode(&raw)?;
                if prior["request"] != request {
                    return Err(ControlError::msg("conflicting payout batch"));
                }
                return Ok(prior);
            }
            let ownership =
                super::txn_get(txn, &format!("c4/publisher/v3/owner/{}", encode(origin)))
                    .await?
                    .ok_or_else(|| ControlError::msg("unclaimed publisher"))?;
            if decode(&ownership)?["owner"] != *owner {
                return Err(ControlError::msg("publisher ownership mismatch"));
            }
            let prefix = format!("c4/publisher/v3/accrual/{}/", encode(origin));
            let mut seen = std::collections::HashSet::new();
            let mut totals = std::collections::BTreeMap::<String, (u128, u128)>::new();
            let mut records = Vec::new();
            for cursor in entries {
                if !seen.insert(cursor) {
                    return Err(ControlError::msg("duplicate payout entry"));
                }
                let entry_key = format!("{prefix}{cursor}");
                let mut v = decode(
                    &super::txn_get(txn, &entry_key)
                        .await?
                        .ok_or_else(|| ControlError::msg("missing payout entry"))?,
                )?;
                if v["state"] != "unclaimed" || v["asset"] != *asset {
                    return Err(ControlError::msg("entry unavailable for payout"));
                }
                let lot = v["lot"]
                    .as_str()
                    .ok_or_else(|| ControlError::msg("missing credit lot"))?
                    .to_string();
                let n = v["numerator"]
                    .as_str()
                    .and_then(|s| s.parse::<u128>().ok())
                    .ok_or_else(|| ControlError::msg("invalid payable"))?;
                let d = v["denominator"]
                    .as_str()
                    .and_then(|s| s.parse::<u128>().ok())
                    .filter(|d| *d > 0)
                    .ok_or_else(|| ControlError::msg("invalid denominator"))?;
                let total = totals.entry(lot).or_insert((0, d));
                if total.1 != d {
                    return Err(ControlError::msg("credit lot valuation changed"));
                }
                total.0 = total
                    .0
                    .checked_add(n)
                    .ok_or_else(|| ControlError::msg("payable overflow"))?;
                v["state"] = json!("approved");
                v["batch"] = json!(id);
                records.push((entry_key, v));
            }
            let mut amount = 0u128;
            for (lot, (n, d)) in totals {
                let carry_key = format!("c4/publisher/v3/carry/{}/{asset}/{lot}", encode(origin));
                let carry = match super::txn_get(txn, &carry_key).await? {
                    Some(v) => decode(&v)?["numerator"]
                        .as_str()
                        .and_then(|s| s.parse::<u128>().ok())
                        .ok_or_else(|| ControlError::msg("invalid carry"))?,
                    None => 0,
                };
                let n = n
                    .checked_add(carry)
                    .ok_or_else(|| ControlError::msg("carry overflow"))?;
                amount = amount
                    .checked_add(n / d)
                    .ok_or_else(|| ControlError::msg("payout overflow"))?;
                put(
                    txn,
                    &carry_key,
                    &json!({"numerator":(n%d).to_string(),"denominator":d.to_string()}),
                )
                .await?;
            }
            if amount == 0 {
                return Err(ControlError::msg(
                    "payout below one asset atom; add more entries",
                ));
            }
            for (k, v) in records {
                put(txn, &k, &v).await?;
            }
            let batch = json!({"id":id,"origin":origin,"owner":owner,"asset":asset,"decimals":6,"amount_atoms":amount.to_string(),"state":"approved","request":request,"created_at":super::unix_ms()/1000});
            put(txn, &key, &batch).await?;
            Ok(batch)
        }
        PublisherCommand::Confirm {
            id,
            transaction,
            actor,
        } => {
            let key = format!("c4/publisher/v3/batch/{id}");
            let mut batch = decode(
                &super::txn_get(txn, &key)
                    .await?
                    .ok_or_else(|| ControlError::msg("missing payout batch"))?,
            )?;
            if batch["state"] == "confirmed" {
                if batch["transaction"] != *transaction {
                    return Err(ControlError::msg("conflicting payout confirmation"));
                }
                return Ok(batch);
            }
            let txkey = format!("c4/publisher/v3/transaction/{transaction}");
            if super::txn_get(txn, &txkey).await?.is_some() {
                return Err(ControlError::msg("transaction already assigned"));
            }
            super::txn_put(txn, &txkey, id.as_bytes()).await?;
            let origin = batch["origin"]
                .as_str()
                .ok_or_else(|| ControlError::msg("invalid batch origin"))?;
            let prefix = format!("c4/publisher/v3/accrual/{}/", encode(origin));
            let cursors = batch
                .pointer("/request/entries")
                .and_then(Value::as_array)
                .ok_or_else(|| ControlError::msg("invalid batch entries"))?
                .clone();
            for cursor in cursors {
                let k = format!(
                    "{prefix}{}",
                    cursor
                        .as_str()
                        .ok_or_else(|| ControlError::msg("invalid batch cursor"))?
                );
                let mut v = decode(
                    &super::txn_get(txn, &k)
                        .await?
                        .ok_or_else(|| ControlError::msg("missing batch entry"))?,
                )?;
                if v["batch"] != *id || v["state"] != "approved" {
                    return Err(ControlError::msg("payout entry ownership changed"));
                }
                v["state"] = json!("confirmed");
                v["transaction"] = json!(transaction);
                put(txn, &k, &v).await?;
            }
            batch["state"] = json!("confirmed");
            batch["transaction"] = json!(transaction);
            batch["confirmed_by"] = json!(actor);
            batch["confirmed_at"] = json!(super::unix_ms() / 1000);
            put(txn, &key, &batch).await?;
            Ok(batch)
        }
    }
}
