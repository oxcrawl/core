use async_trait::async_trait;
use crawl4rs_async::sync::Notify;
use crawl4rs_core::MemoryGate;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

#[derive(Debug, Clone)]
pub struct MemorySnapshot {
    pub pressure: f64,
    pub available_bytes: u64,
    pub total_bytes: u64,
    pub source: &'static str,
}

/// A cached, coherent snapshot; this call never reads files on the request thread.
pub fn memory_pressure() -> MemorySnapshot {
    crate::ring_sampler::snapshot()
}

pub(crate) fn cgroup_pressure(current: &str, max: &str) -> Option<MemorySnapshot> {
    let current: u64 = current.trim().parse().ok()?;
    let max: u64 = max.trim().parse().ok()?;
    if max == 0 {
        return None;
    }
    Some(MemorySnapshot {
        pressure: (current as f64 / max as f64).clamp(0.0, 1.0),
        available_bytes: max.saturating_sub(current),
        total_bytes: max,
        source: "cgroup",
    })
}
pub(crate) fn proc_pressure(text: &str) -> Option<MemorySnapshot> {
    let mut total = 0u64;
    let mut available = 0u64;
    for line in text.lines() {
        if let Some(rest) = line.strip_prefix("MemTotal:") {
            total = parse_kb(rest);
        } else if let Some(rest) = line.strip_prefix("MemAvailable:") {
            available = parse_kb(rest);
        }
    }
    if total == 0 || available > total {
        return None;
    }
    Some(MemorySnapshot {
        pressure: (1.0 - available as f64 / total as f64).clamp(0.0, 1.0),
        available_bytes: available,
        total_bytes: total,
        source: "proc",
    })
}

fn parse_kb(text: &str) -> u64 {
    text.split_whitespace()
        .next()
        .and_then(|n| n.parse::<u64>().ok())
        .unwrap_or(0)
        .saturating_mul(1024)
}

pub struct AdaptiveMemory {
    inflight: AtomicUsize,
    min: usize,
    max: usize,
    notify: Notify,
}

impl AdaptiveMemory {
    pub fn new(min: usize, max: usize) -> Arc<Self> {
        Arc::new(Self {
            inflight: AtomicUsize::new(0),
            min: min.max(1),
            max: max.max(min),
            notify: Notify::new(),
        })
    }

    pub fn limit(&self) -> usize {
        let pressure = memory_pressure().pressure;
        if pressure > 0.90 {
            self.min
        } else if pressure > 0.75 {
            (self.min + self.max) / 2
        } else {
            self.max
        }
    }
}

#[async_trait]
impl MemoryGate for AdaptiveMemory {
    fn limit(&self) -> usize {
        AdaptiveMemory::limit(self)
    }

    async fn enter(&self) {
        let mut samples = crate::ring_sampler::subscribe().expect("mandatory memory sampler");
        let mut monitoring = true;
        loop {
            let notified = self.notify.notified();
            let limit = self.limit();
            let current = self.inflight.load(Ordering::Acquire);
            if current < limit
                && self
                    .inflight
                    .compare_exchange(current, current + 1, Ordering::AcqRel, Ordering::Acquire)
                    .is_ok()
            {
                return;
            }
            crawl4rs_async::select! {
                _ = notified => {},
                changed = samples.changed(), if monitoring => { if changed.is_err() {monitoring=false;} }
            }
        }
    }

    fn exit(&self) {
        self.inflight.fetch_sub(1, Ordering::AcqRel);
        self.notify.notify_waiters();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn accounting_sources_are_validated_and_unlimited_cgroups_use_proc() {
        assert!(cgroup_pressure("12", "max").is_none());
        assert!(cgroup_pressure("12", "0").is_none());
        assert_eq!(cgroup_pressure("150", "100").unwrap().pressure, 1.0);
        let snapshot = proc_pressure("MemTotal: 100 kB\nMemAvailable: 40 kB\n").unwrap();
        assert_eq!(snapshot.available_bytes, 40960);
        assert_eq!(snapshot.pressure, 0.6);
        assert!(proc_pressure("MemAvailable: 40 kB").is_none());
        assert!(proc_pressure("MemTotal: 1 kB\nMemAvailable: 40 kB").is_none());
    }
    #[compio::test]
    async fn pressure_is_in_range() {
        crate::ring_sampler::initialize().await.unwrap();
        let snap = memory_pressure();
        assert!((0.0..=1.0).contains(&snap.pressure), "{snap:?}");
        assert!(snap.total_bytes > 0);
    }

    #[compio::test]
    async fn gate_enter_exit() {
        let gate = AdaptiveMemory::new(1, 4);
        gate.enter().await;
        gate.exit();
    }
}
