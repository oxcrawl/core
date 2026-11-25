//! Versioned, exact per-credit revenue sharing. No I/O and no floating point.
use crate::CrawlError;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BillingMode {
    #[default]
    Free,
    Paid,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Operation {
    Scrape,
    Crawl,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CreditValue {
    /// Asset identity, not an assumed USD exchange rate.
    pub asset: String,
    pub decimals: u8,
    pub received_atoms: u64,
    pub purchased_credits: u64,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CreditLot {
    pub id: String,
    pub funding: crate::publisher_billing::Funding,
    pub quantity: u64,
    pub value: CreditValue,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CreditContract {
    #[serde(default)]
    pub agreements: Vec<ShareAgreement>,
    pub version: u8,
    pub mode: BillingMode,
    pub operation: Operation,
    pub scrape_share_bps: u16,
    pub crawl_share_bps: u16,
    pub lots: Vec<CreditLot>,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ShareAgreement {
    pub origin: String,
    pub version: String,
    pub scrape_share_bps: u16,
    pub crawl_share_bps: u16,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CreditAllocation {
    pub lot: String,
    pub slot: u64,
    pub value: CreditValue,
}
/// This is the public conditional authorization, never a payment receipt.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RevenueAuthorization {
    pub authorization: String,
    pub operation: Operation,
    pub billing_mode: BillingMode,
    pub origin: String,
    pub resource: bool,
    pub policy: String,
    pub agreement: String,
    pub share_bps: u16,
    pub value: Option<CreditValue>,
}
fn invalid() -> CrawlError {
    CrawlError::fetch("invalid credit revenue contract")
}
pub fn valid_id(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= 128
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"-_.:~".contains(&b))
}
impl CreditValue {
    pub fn validate(&self) -> Result<(), CrawlError> {
        if !matches!(self.asset.as_str(), "USDC" | "USDT")
            || self.decimals != 6
            || self.received_atoms == 0
            || self.received_atoms > 9_007_199_254_740_991
            || self.purchased_credits == 0
            || self.purchased_credits > 9_007_199_254_740_991
        {
            return Err(invalid());
        }
        Ok(())
    }
    /// Exact rational atoms. Aggregate numerators before rounding for payout.
    pub fn share(&self, pages: u64, bps: u16) -> Result<(u128, u128), CrawlError> {
        self.validate()?;
        if !(7000..=10000).contains(&bps) {
            return Err(invalid());
        }
        let numerator = u128::from(self.received_atoms)
            .checked_mul(u128::from(pages))
            .and_then(|n| n.checked_mul(u128::from(bps)))
            .ok_or_else(invalid)?;
        Ok((numerator, u128::from(self.purchased_credits) * 10000))
    }
}
impl CreditContract {
    pub fn validate(&self, monthly: u64, purchased: u64, bonus: u64) -> Result<(), CrawlError> {
        if self.version != 3
            || !(7000..=10000).contains(&self.scrape_share_bps)
            || !(7000..=10000).contains(&self.crawl_share_bps)
            || self.lots.len() > 128
        {
            return Err(invalid());
        }
        if self.agreements.len() > 128 {
            return Err(invalid());
        }
        let mut origins = std::collections::HashSet::new();
        for a in &self.agreements {
            if crate::publisher_billing::origin(&a.origin)? != a.origin
                || !valid_id(&a.version)
                || !origins.insert(&a.origin)
                || !(7000..=10000).contains(&a.scrape_share_bps)
                || !(7000..=10000).contains(&a.crawl_share_bps)
            {
                return Err(invalid());
            }
        }
        let mut ids = std::collections::HashSet::new();
        let (mut m, mut p) = (0u64, 0u64);
        let mut permanent = false;
        for lot in &self.lots {
            lot.value.validate()?;
            if !valid_id(&lot.id) || !ids.insert(&lot.id) || lot.quantity == 0 {
                return Err(invalid());
            }
            let total = match lot.funding {
                crate::publisher_billing::Funding::Monthly if !permanent => &mut m,
                crate::publisher_billing::Funding::Purchased => {
                    permanent = true;
                    &mut p
                }
                _ => return Err(invalid()),
            };
            *total = total.checked_add(lot.quantity).ok_or_else(invalid)?;
        }
        match self.mode {
            BillingMode::Free if monthly == 0 && purchased == 0 && self.lots.is_empty() => Ok(()),
            BillingMode::Paid
                if bonus == 0
                    && m == monthly
                    && p == purchased
                    && m.checked_add(p).is_some_and(|n| n > 0) =>
            {
                Ok(())
            }
            _ => Err(invalid()),
        }
    }
    pub fn allocation(&self, mut slot: u64) -> Result<Option<CreditAllocation>, CrawlError> {
        if self.mode == BillingMode::Free {
            return Ok(None);
        }
        for lot in &self.lots {
            if slot < lot.quantity {
                return Ok(Some(CreditAllocation {
                    lot: lot.id.clone(),
                    slot,
                    value: lot.value.clone(),
                }));
            }
            slot = slot.checked_sub(lot.quantity).ok_or_else(invalid)?;
        }
        Err(invalid())
    }
    pub fn rate(&self, origin: &str) -> (u16, String) {
        let (scrape, crawl, version) = match self.agreements.iter().find(|a| a.origin == origin) {
            Some(a) => (a.scrape_share_bps, a.crawl_share_bps, a.version.clone()),
            None => (
                self.scrape_share_bps,
                self.crawl_share_bps,
                "default-70-v3".into(),
            ),
        };
        (
            match self.operation {
                Operation::Scrape => scrape,
                Operation::Crawl => crawl,
            },
            version,
        )
    }
}
impl RevenueAuthorization {
    pub fn validate(&self) -> Result<(), CrawlError> {
        if !valid_id(&self.authorization)
            || !valid_id(&self.agreement)
            || self.policy != "credit-revenue-v3"
            || crate::publisher_billing::target_origin(&self.origin)? != self.origin
            || (self.billing_mode == BillingMode::Paid && self.origin.starts_with("http://"))
        {
            return Err(invalid());
        }
        let payable = self.billing_mode == BillingMode::Paid && !self.resource;
        if payable {
            if !(7000..=10000).contains(&self.share_bps) {
                return Err(invalid());
            }
            self.value.as_ref().ok_or_else(invalid)?.validate()?;
        } else if self.share_bps != 0 || self.value.is_some() {
            return Err(invalid());
        }
        Ok(())
    }
}
/// A returned error or challenge is evidence of an attempt, not billable content.
pub fn effective_page(value: &serde_json::Value) -> bool {
    let card = &value["card"];
    card["success"].as_bool() == Some(true)
        && card["status_code"]
            .as_u64()
            .is_some_and(|s| (200..300).contains(&s))
        && card
            .get("block_reason")
            .is_none_or(|b| b.is_null() || b.as_str() == Some(""))
        && (value["markdown"]
            .as_str()
            .is_some_and(|s| !s.trim().is_empty())
            || value["html"].as_str().is_some_and(|s| !s.trim().is_empty())
            || value["extracted"]
                .as_object()
                .is_some_and(|o| !o.is_empty()))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn exact_seventy_percent_retains_fractional_atoms() {
        let v = CreditValue {
            asset: "USDC".into(),
            decimals: 6,
            received_atoms: 59_400_000,
            purchased_credits: 100_000,
        };
        let (n, d) = v.share(1, 7000).unwrap();
        assert_eq!(n / d, 415);
        assert_eq!(
            v.share(100_000, 7000).map(|(n, d)| n / d).unwrap(),
            41_580_000
        );
        assert!(v.share(1, 6999).is_err());
    }
    #[test]
    fn errors_and_empty_documents_are_not_content() {
        let mut p =
            serde_json::json!({"card":{"success":true,"status_code":200},"markdown":"content"});
        assert!(effective_page(&p));
        p["card"]["status_code"] = 403.into();
        assert!(!effective_page(&p));
        p["card"]["status_code"] = 200.into();
        p["markdown"] = "  ".into();
        assert!(!effective_page(&p));
        p["markdown"] = "challenge".into();
        p["card"]["block_reason"] = "captcha".into();
        assert!(!effective_page(&p));
    }
}
