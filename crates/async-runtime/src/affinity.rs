//! Optional CPU affinity for Iggy-style thread-per-core orchestration.

use tracing::info;

/// Pin the current orchestration thread when `OXCRAWL_PIN_CORES=1`.
///
/// Call this only after spawning the Tokio island, CPU executor, and fetch-uring
/// shards. Linux inherits the caller's affinity into child threads, so pinning
/// earlier collapses those pools onto a single core. Ring shard threads set
/// their own affinity independently.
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
