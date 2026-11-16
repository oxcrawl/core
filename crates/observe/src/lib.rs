//! Memory pressure for the adaptive dispatcher, plus an optional eBPF program load.
//! The probe is a socket filter that is loaded and never attached, so it cannot
//! drop traffic. Without `CAP_BPF` the caller keeps the `/proc` and cgroup numbers.

mod ebpf;
mod memory;
mod ring_sampler;
pub use ring_sampler::{initialize as initialize_memory_monitor, prepare as start_memory_monitor};

pub use ebpf::{EbpfProbe, try_load_probe};
pub use memory::{AdaptiveMemory, MemorySnapshot, memory_pressure};
