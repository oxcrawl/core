//! Optional CPU affinity for Iggy-style thread-per-core orchestration.

use tracing::info;

/// Pin the current orchestration thread when `OXCRAWL_PIN_CORES=1`.
///
/// Ring shard threads already honor the same flag in `crawl4rs-fetch-uring`.
/// Pinning the compio orchestrator as well keeps Admit/Fetch scheduling on a
/// stable core next to those reactors.
pub fn pin_orchestrator() {
    if std::env::var("OXCRAWL_PIN_CORES").ok().as_deref() != Some("1") {
        return;
    }
    let Some(ids) = core_affinity::get_core_ids() else {
        return;
    };
    let Some(core) = ids.first().copied() else {
        return;
    };
    if core_affinity::set_for_current(core) {
        info!(core = core.id, "pinned orchestration thread");
    }
}
