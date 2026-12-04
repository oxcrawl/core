//! Persisted frontier key formats and the bounds used to scan them.

use crate::frontier::{FrontierItem, item_lane};

pub(super) const QUEUE_KEYS: &str = "c4/f/";
pub(super) const LEASE_KEYS: &str = "c4/w/";
pub(super) const LIVE_KEYS: &str = "c4/live/";
const CLAIM_KEYS: &str = "c4/claim/";
const INDEX_KEYS: &str = "c4/x/";

pub(super) fn queue_prefix(partition: u32, lane: &str) -> String {
    format!("{QUEUE_KEYS}{partition:010}/{lane}/")
}

pub(super) fn queue_host_prefix(lane_prefix: &str, host: &str) -> String {
    format!("{lane_prefix}{}/", host_segment(host))
}

pub(super) fn queue_key(item: &FrontierItem) -> String {
    format!(
        "{QUEUE_KEYS}{:010}/{}/{}/{}",
        item.shard,
        item_lane(item),
        host_segment(&item.host),
        item.id
    )
}

fn host_segment(host: &str) -> String {
    if host.is_empty() {
        "_".into()
    } else {
        host.replace('/', "_")
    }
}

pub(super) fn lease_prefix(partition: u32) -> String {
    format!("{LEASE_KEYS}{partition:010}/")
}

pub(super) fn lease_key(partition: u32, id: &str) -> String {
    format!("{LEASE_KEYS}{partition:010}/{id}")
}

pub(super) fn ack_key(id: &str) -> String {
    format!("c4/a/{id}")
}

pub(super) fn frontier_index_prefix(crawl_id: &str) -> String {
    format!("{INDEX_KEYS}{crawl_id}/")
}

pub(super) fn frontier_index_key(crawl_id: &str, item_id: &str) -> String {
    format!("{INDEX_KEYS}{crawl_id}/{item_id}")
}

pub(super) fn claim_prefix(lane: &str) -> String {
    format!("{CLAIM_KEYS}{lane}/")
}

pub(super) fn claim_key(lane: &str, partition: u32) -> String {
    format!("{CLAIM_KEYS}{lane}/{partition:010}")
}

pub(super) fn live_prefix(lane: &str) -> String {
    format!("{LIVE_KEYS}{lane}/")
}

pub(super) fn live_key(lane: &str, replica: &str) -> String {
    format!("{LIVE_KEYS}{lane}/{replica}")
}

pub(super) fn wake_key(lane: &str) -> String {
    format!("c4/wake/{lane}")
}

pub(super) fn rate_key(host: &str) -> String {
    let host = if host.is_empty() {
        "_".to_string()
    } else {
        crawl4rs_core::registrable_host(host)
    };
    format!("c4/rate/{}", host.replace('/', "_"))
}
