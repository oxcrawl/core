//! Pure, bounded publisher settlement contracts. Amounts are integer minor units.
use crate::CrawlError;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct PublisherPrice {
    pub origin: String,
    pub agreement: String,
    pub version: String,
    pub currency: String,
    pub amount: u64,
}
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct BillingBudget {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub credit_contract: Option<crate::credit_billing::CreditContract>,
    pub reservation: String,
    pub entrypoint: String,
    pub monthly: u64,
    pub purchased: u64,
    pub bonus: u64,
    pub prices: Vec<PublisherPrice>,
}
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Funding {
    Free,
    Monthly,
    Purchased,
    Bonus,
}
impl Funding {
    pub fn paid(self) -> bool {
        matches!(self, Self::Monthly | Self::Purchased)
    }
}
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct PageBilling {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub credit: Option<crate::credit_billing::CreditAllocation>,
    pub page_id: String,
    /// Regional execution ID makes synchronous results and signatures queryable.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub crawl_id: Option<String>,
    pub reservation: String,
    pub entrypoint: String,
    pub funding: Funding,
}
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum PaymentClass {
    Free,
    Paid,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct BillingAuthorization {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub revenue: Option<crate::credit_billing::RevenueAuthorization>,
    pub page: PageBilling,
    pub payment: PaymentClass,
    /// None means zero publisher fee, including resources of a paid page.
    pub price: Option<PublisherPrice>,
    pub resource: bool,
}
fn invalid() -> CrawlError {
    CrawlError::fetch("invalid publisher billing contract")
}
fn token(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= 128
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"-_.:".contains(&b))
}
pub fn origin(url: &str) -> Result<String, CrawlError> {
    let origin = target_origin(url)?;
    if !origin.starts_with("https://") {
        return Err(invalid());
    }
    Ok(origin)
}
/// Origin of a crawl target. Publisher agreement origins still require HTTPS.
pub(crate) fn target_origin(url: &str) -> Result<String, CrawlError> {
    let u = url::Url::parse(url).map_err(|_| invalid())?;
    if !matches!(u.scheme(), "http" | "https")
        || u.host_str().is_none()
        || !u.username().is_empty()
        || u.password().is_some()
    {
        return Err(invalid());
    }
    Ok(u.origin().ascii_serialization())
}
impl BillingBudget {
    pub fn validate(&self) -> Result<u64, CrawlError> {
        let total = self
            .monthly
            .checked_add(self.purchased)
            .and_then(|n| n.checked_add(self.bonus))
            .ok_or_else(invalid)?;
        if !token(&self.reservation)
            || !matches!(
                self.entrypoint.as_str(),
                "fetch" | "batch" | "crawl" | "search"
            )
            || total == 0
            || total > 1_000_000
            || self.prices.len() > 128
        {
            return Err(invalid());
        }
        if let Some(contract) = &self.credit_contract {
            contract.validate(self.monthly, self.purchased, self.bonus)?;
            if (self.entrypoint == "crawl")
                != (contract.operation == crate::credit_billing::Operation::Crawl)
            {
                return Err(invalid());
            }
        }
        let mut origins = std::collections::HashSet::new();
        for p in &self.prices {
            if p.origin.len() > 512
                || origin(&p.origin)? != p.origin
                || !token(&p.agreement)
                || !token(&p.version)
                || p.currency.len() != 3
                || !p.currency.bytes().all(|b| b.is_ascii_uppercase())
                || p.amount == 0
                || p.amount > 9_007_199_254_740_991
                || !origins.insert(&p.origin)
            {
                return Err(invalid());
            }
        }
        Ok(total)
    }
    pub fn allocate(&self, page_id: String, slot: u64) -> Result<PageBilling, CrawlError> {
        if slot >= self.validate()? || !token(&page_id) {
            return Err(invalid());
        }
        let funding = if slot < self.monthly {
            Funding::Monthly
        } else if slot < self.monthly + self.purchased {
            Funding::Purchased
        } else {
            Funding::Bonus
        };
        Ok(PageBilling {
            credit: self
                .credit_contract
                .as_ref()
                .map(|c| c.allocation(slot))
                .transpose()?
                .flatten(),
            page_id,
            crawl_id: None,
            reservation: self.reservation.clone(),
            entrypoint: self.entrypoint.clone(),
            funding,
        })
    }
    pub fn authorize(
        &self,
        page: &PageBilling,
        url: &str,
        resource: bool,
    ) -> Result<BillingAuthorization, CrawlError> {
        self.validate()?;
        if page.reservation != self.reservation || page.entrypoint != self.entrypoint {
            return Err(invalid());
        }
        let target = target_origin(url)?;
        if target.starts_with("http://") && page.funding.paid() {
            return Err(CrawlError::PolicyDenied(
                "plain HTTP crawling requires free billing".into(),
            ));
        }
        if let Some(contract) = &self.credit_contract {
            let payable = contract.mode == crate::credit_billing::BillingMode::Paid && !resource;
            if page.funding.paid() != (contract.mode == crate::credit_billing::BillingMode::Paid) {
                return Err(invalid());
            }
            let (rate, agreement) = contract.rate(&target);
            let revenue = crate::credit_billing::RevenueAuthorization {
                authorization: page.page_id.clone(),
                operation: contract.operation,
                billing_mode: contract.mode,
                origin: target,
                resource,
                policy: "credit-revenue-v3".into(),
                agreement,
                share_bps: if payable { rate } else { 0 },
                value: if payable {
                    Some(page.credit.as_ref().ok_or_else(invalid)?.value.clone())
                } else {
                    None
                },
            };
            revenue.validate()?;
            return Ok(BillingAuthorization {
                revenue: Some(revenue),
                page: page.clone(),
                payment: if page.funding.paid() {
                    PaymentClass::Paid
                } else {
                    PaymentClass::Free
                },
                price: None,
                resource,
            });
        }
        let price = if page.funding.paid() && !resource {
            Some(
                self.prices
                    .iter()
                    .find(|p| p.origin == target)
                    .ok_or_else(|| CrawlError::fetch("paid page has no publisher agreement"))?
                    .clone(),
            )
        } else {
            None
        };
        Ok(BillingAuthorization {
            revenue: None,
            page: page.clone(),
            payment: if page.funding.paid() {
                PaymentClass::Paid
            } else {
                PaymentClass::Free
            },
            price,
            resource,
        })
    }
}
impl BillingAuthorization {
    pub fn validate(&self) -> Result<(), CrawlError> {
        if let Some(revenue) = &self.revenue {
            revenue.validate()?;
            if revenue.authorization != self.page.page_id
                || revenue.resource != self.resource
                || (revenue.billing_mode == crate::credit_billing::BillingMode::Paid)
                    != (self.payment == PaymentClass::Paid)
                || (self.payment == PaymentClass::Paid) != self.page.funding.paid()
                || self.price.is_some()
            {
                return Err(invalid());
            }
            return Ok(());
        }
        if self.page.crawl_id.as_ref().is_some_and(|id| {
            id.is_empty()
                || id.len() > 128
                || !id
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"-_.:~".contains(&b))
        }) || (self.payment == PaymentClass::Paid) != self.page.funding.paid()
            || !token(&self.page.page_id)
            || !token(&self.page.reservation)
            || !matches!(
                self.page.entrypoint.as_str(),
                "fetch" | "batch" | "crawl" | "search"
            )
            || (self.page.funding.paid() && !self.resource) != self.price.is_some()
        {
            return Err(invalid());
        }
        if let Some(price) = &self.price {
            BillingBudget {
                credit_contract: None,
                reservation: self.page.reservation.clone(),
                entrypoint: self.page.entrypoint.clone(),
                monthly: 1,
                purchased: 0,
                bonus: 0,
                prices: vec![price.clone()],
            }
            .validate()?;
        }
        Ok(())
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    fn budget() -> BillingBudget {
        BillingBudget {
            credit_contract: None,
            reservation: "hold-1".into(),
            entrypoint: "crawl".into(),
            monthly: 1,
            purchased: 1,
            bonus: 1,
            prices: vec![PublisherPrice {
                origin: "https://example.com".into(),
                agreement: "a".into(),
                version: "v1".into(),
                currency: "USD".into(),
                amount: 2,
            }],
        }
    }
    #[test]
    fn mixed_sources_and_missing_agreements() {
        let b = budget();
        for (i, f) in [Funding::Monthly, Funding::Purchased, Funding::Bonus]
            .into_iter()
            .enumerate()
        {
            let p = b.allocate("page-1".into(), i as u64).unwrap();
            assert_eq!(p.funding, f);
            let a = b.authorize(&p, "https://example.com/a", false).unwrap();
            a.validate().unwrap();
            assert_eq!(a.price.is_some(), f.paid());
            assert!(b.authorize(&p, "https://unknown.com/", false).is_ok() != f.paid());
            assert!(
                b.authorize(&p, "https://assets.com/a", true)
                    .unwrap()
                    .price
                    .is_none()
            );
        }
        assert!(b.allocate("page-1".into(), 3).is_err());
    }
    #[test]
    fn four_entrypoints_keep_bonus_requests_free() {
        for entrypoint in ["fetch", "batch", "crawl", "search"] {
            let mut b = budget();
            b.entrypoint = entrypoint.into();
            b.monthly = 0;
            b.purchased = 0;
            b.bonus = 1;
            b.prices.clear();
            let page = b.allocate("page-1".into(), 0).unwrap();
            assert_eq!(page.entrypoint, entrypoint);
            assert!(
                b.authorize(&page, "https://unpriced.example/", false)
                    .unwrap()
                    .price
                    .is_none()
            );
        }
    }
    #[test]
    fn bounded_and_unambiguous_prices() {
        let mut b = budget();
        b.prices.push(b.prices[0].clone());
        assert!(b.validate().is_err());
        let mut b = budget();
        b.monthly = u64::MAX;
        assert!(b.validate().is_err());
        let mut b = budget();
        b.prices[0].origin.push('/');
        assert!(b.validate().is_err());
    }
}
