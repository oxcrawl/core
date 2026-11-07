use async_trait::async_trait;
use crawl4rs_core::MemoryGate;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use tokio::sync::Notify;

#[derive(Debug, Clone)]
pub struct MemorySnapshot {
    pub pressure: f64,
    pub available_bytes: u64,
    pub total_bytes: u64,
    pub source: &'static str,
}

pub fn memory_pressure() -> MemorySnapshot {
    if let Some(snap) = cgroup_pressure() {
        return snap;
    }
    proc_pressure()
}

fn cgroup_pressure() -> Option<MemorySnapshot> {
    let current = std::fs::read_to_string("/sys/fs/cgroup/memory.current").ok()?;
    let max = std::fs::read_to_string("/sys/fs/cgroup/memory.max").ok()?;
    let current: u64 = current.trim().parse().ok()?;
    let max: u64 = max.trim().parse().ok()?;
    if max == 0 {
        return None;
    }
    let pressure = (current as f64 / max as f64).clamp(0.0, 1.0);
    Some(MemorySnapshot {
        pressure,
        available_bytes: max.saturating_sub(current),
        total_bytes: max,
        source: "cgroup",
    })
}

fn proc_pressure() -> MemorySnapshot {
    let text = std::fs::read_to_string("/proc/meminfo").unwrap_or_default();
    let mut total = 0u64;
    let mut available = 0u64;
    for line in text.lines() {
        if let Some(rest) = line.strip_prefix("MemTotal:") {
            total = parse_kb(rest);
        } else if let Some(rest) = line.strip_prefix("MemAvailable:") {
            available = parse_kb(rest);
        }
    }
    let pressure = if total == 0 {
        0.0
    } else {
        1.0 - (available as f64 / total as f64)
    };
    MemorySnapshot {
        pressure: pressure.clamp(0.0, 1.0),
        available_bytes: available,
        total_bytes: total,
        source: "proc",
    }
}

fn cached_pressure() -> f64 {
    use std::sync::atomic::{AtomicU64, Ordering};
    static TICK: AtomicU64 = AtomicU64::new(0);
    static CACHED: AtomicU64 = AtomicU64::new(0);
    let tick = TICK.fetch_add(1, Ordering::Relaxed);
    if tick % 32 != 0 {
        return f64::from_bits(CACHED.load(Ordering::Relaxed));
    }
    let pressure = memory_pressure().pressure;
    CACHED.store(pressure.to_bits(), Ordering::Relaxed);
    pressure
}

fn parse_kb(text: &str) -> u64 {
    text.split_whitespace()
        .next()
        .and_then(|n| n.parse().ok())
        .unwrap_or(0)
        * 1024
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
        let pressure = cached_pressure();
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
            notified.await;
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
    fn pressure_is_in_range() {
        let snap = memory_pressure();
        assert!((0.0..=1.0).contains(&snap.pressure), "{snap:?}");
        assert!(snap.total_bytes > 0);
    }

    #[tokio::test]
    async fn gate_enter_exit() {
        let gate = AdaptiveMemory::new(1, 4);
        gate.enter().await;
        gate.exit();
    }
}
