//! Scope all TiKV transactions performed by an execution to its delivery token.
//! The token is validated in the same optimistic transaction as each mutation,
//! so a competing re-delivery conflicts with a stale result publication.
use crate::FrontierItem;
use std::future::Future;

tokio::task_local! { static ACTIVE_ITEM: FrontierItem; }

pub async fn with_item_lease<T>(item: FrontierItem, work: impl Future<Output = T>) -> T {
    ACTIVE_ITEM.scope(item, work).await
}

#[cfg(feature = "tikv")]
pub(crate) fn active_item() -> Option<FrontierItem> {
    ACTIVE_ITEM.try_with(Clone::clone).ok()
}

/// Lane of the delivery currently owning this execution, if any.
pub fn active_item_lane() -> Option<&'static str> {
    ACTIVE_ITEM
        .try_with(|item| {
            if item.lane == "browser" {
                "browser"
            } else {
                "http"
            }
        })
        .ok()
}
