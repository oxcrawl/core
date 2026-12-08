//! One bounded, process-lifetime io_uring sampler; request threads only read snapshots.
use crate::memory::{MemorySnapshot, cgroup_pressure, proc_pressure};
use crawl4rs_async::sync::watch;
use io_uring::{IoUring, Probe, opcode, squeue, types};
use std::{
    io,
    sync::{OnceLock, mpsc},
    thread,
    time::{Duration, Instant},
};
const SAMPLE_INTERVAL: Duration = Duration::from_millis(250);
const MAX_AGE: Duration = Duration::from_secs(2);
const FILE_BOUND: usize = 32768;
#[derive(Clone)]
pub(crate) struct Sample {
    at: Instant,
    value: Result<MemorySnapshot, String>,
}
struct Sampler {
    current: watch::Receiver<Option<Sample>>,
    _worker: thread::JoinHandle<()>,
}
static SAMPLER: OnceLock<Result<Sampler, String>> = OnceLock::new();
fn create_ring() -> io::Result<IoUring> {
    let ring = IoUring::new(8)?;
    let mut probe = Probe::new();
    ring.submitter().register_probe(&mut probe)?;
    for op in [
        opcode::OpenAt::CODE,
        opcode::Read::CODE,
        opcode::Close::CODE,
    ] {
        if !probe.is_supported(op) {
            return Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "mandatory memory sampler ring opcode unavailable",
            ));
        }
    }
    Ok(ring)
}
fn operation(ring: &mut IoUring, entry: squeue::Entry) -> io::Result<i32> {
    // SAFETY: The caller keeps the buffers alive until this function drains the CQE. On an
    // indeterminate driver failure, abort rather than unwind kernel-visible memory.
    if unsafe { ring.submission().push(&entry) }.is_err() {
        std::process::abort();
    }
    loop {
        match ring.submit_and_wait(1) {
            Ok(_) => {}
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(_) => std::process::abort(),
        }
        if let Some(completion) = ring.completion().next() {
            return if completion.result() < 0 {
                Err(io::Error::from_raw_os_error(-completion.result()))
            } else {
                Ok(completion.result())
            };
        }
    }
}
fn read_text(ring: &mut IoUring, path: &'static std::ffi::CStr) -> io::Result<String> {
    let fd = operation(
        ring,
        opcode::OpenAt::new(types::Fd(libc::AT_FDCWD), path.as_ptr())
            .flags(libc::O_RDONLY | libc::O_CLOEXEC)
            .build(),
    )?;
    let result = (|| {
        let mut bytes = vec![0; FILE_BOUND];
        let mut used = 0;
        loop {
            if used == FILE_BOUND {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "memory sample exceeds file bound",
                ));
            }
            let count = (FILE_BOUND - used).min(4096);
            let n = operation(
                ring,
                opcode::Read::new(types::Fd(fd), bytes[used..].as_mut_ptr(), count as u32)
                    .offset(used as u64)
                    .build(),
            )?;
            let n = usize::try_from(n).map_err(io::Error::other)?;
            if n == 0 {
                break;
            }
            used += n;
        }
        bytes.truncate(used);
        String::from_utf8(bytes).map_err(io::Error::other)
    })();
    let close = operation(ring, opcode::Close::new(types::Fd(fd)).build());
    close?;
    result
}
fn sample(ring: &mut IoUring) -> io::Result<MemorySnapshot> {
    if let (Ok(current), Ok(max)) = (
        read_text(ring, c"/sys/fs/cgroup/memory.current"),
        read_text(ring, c"/sys/fs/cgroup/memory.max"),
    ) && let Some(snapshot) = cgroup_pressure(&current, &max)
    {
        return Ok(snapshot);
    }
    // This is a data-source fallback on the same mandatory ring backend.
    proc_pressure(&read_text(ring, c"/proc/meminfo")?)
        .ok_or_else(|| io::Error::other("memory accounting unavailable"))
}
fn start() -> io::Result<Sampler> {
    let (ready, started) = mpsc::sync_channel(1);
    let (publish, current) = watch::channel(None);
    let worker = thread::Builder::new()
        .name("oxcrawl-memory".into())
        .spawn(move || {
            let mut ring = match create_ring() {
                Ok(ring) => {
                    let _ = ready.send(Ok(()));
                    ring
                }
                Err(e) => {
                    let _ = ready.send(Err(e));
                    return;
                }
            };
            let mut failed = false;
            loop {
                let value = sample(&mut ring).map_err(|e| e.to_string());
                if value.is_err() && !failed {
                    tracing::warn!("memory sampling unavailable; conservative admission active");
                }
                if value.is_ok() && failed {
                    tracing::info!("memory sampling recovered");
                }
                failed = value.is_err();
                publish.send_replace(Some(Sample {
                    at: Instant::now(),
                    value,
                }));
                thread::park_timeout(SAMPLE_INTERVAL);
            }
        })?;
    // Startup synchronization carries only ring capability status, never file bytes.
    started.recv().map_err(io::Error::other)??;
    Ok(Sampler {
        current,
        _worker: worker,
    })
}
fn sampler() -> io::Result<&'static Sampler> {
    SAMPLER
        .get_or_init(|| start().map_err(|e| e.to_string()))
        .as_ref()
        .map_err(|e| io::Error::other(e.clone()))
}
/// Probe and start the ring at startup; file reads stay on the dedicated worker.
pub fn prepare() -> io::Result<()> {
    sampler().map(|_| ())
}
pub(crate) fn subscribe() -> io::Result<watch::Receiver<Option<Sample>>> {
    Ok(sampler()?.current.clone())
}
pub fn snapshot() -> MemorySnapshot {
    let current = &sampler()
        .expect("mandatory memory sampler initialization")
        .current;
    snapshot_at(current.borrow().as_ref(), Instant::now())
}
fn snapshot_at(sample: Option<&Sample>, now: Instant) -> MemorySnapshot {
    if let Some(sample) = sample
        && now.saturating_duration_since(sample.at) <= MAX_AGE
        && let Ok(value) = &sample.value
    {
        return value.clone();
    }
    MemorySnapshot {
        pressure: 1.0,
        available_bytes: 0,
        total_bytes: 0,
        source: "unavailable",
    }
}
/// Await the first real sample before crawler readiness. No synchronous file I/O or backend fallback.
pub async fn initialize() -> io::Result<()> {
    let mut current = subscribe()?;
    loop {
        if let Some(sample) = current.borrow().as_ref()
            && sample.at.elapsed() <= MAX_AGE
        {
            return sample
                .value
                .as_ref()
                .map(|_| ())
                .map_err(|e| io::Error::other(e.clone()));
        }
        current.changed().await.map_err(io::Error::other)?;
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[compio::test]
    async fn actual_ring_produces_a_bounded_memory_snapshot() {
        crawl4rs_async::timeout(Duration::from_secs(3), initialize())
            .await
            .unwrap()
            .unwrap();
        let value = snapshot();
        assert!(value.total_bytes > 0);
        assert!((0.0..=1.0).contains(&value.pressure));
        assert!(matches!(value.source, "cgroup" | "proc"));
    }
    #[test]
    fn bounded_ring_reads_cross_chunks_and_recover_after_rejection() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("sample");
        let name = std::ffi::CString::new(path.to_str().unwrap())
            .unwrap()
            .into_boxed_c_str();
        let name = Box::leak(name);
        let mut ring = create_ring().unwrap();
        std::fs::write(&path, "x".repeat(12000)).unwrap();
        assert_eq!(read_text(&mut ring, name).unwrap().len(), 12000);
        std::fs::write(&path, "x".repeat(FILE_BOUND)).unwrap();
        assert_eq!(
            read_text(&mut ring, name).unwrap_err().kind(),
            io::ErrorKind::InvalidData
        );
        std::fs::write(&path, "valid").unwrap();
        assert_eq!(read_text(&mut ring, name).unwrap(), "valid");
    }
    #[test]
    fn missing_failed_and_stale_samples_reduce_admission() {
        let at = Instant::now();
        let value = MemorySnapshot {
            pressure: 0.1,
            available_bytes: 90,
            total_bytes: 100,
            source: "fixture",
        };
        let sample = Sample {
            at,
            value: Ok(value),
        };
        assert_eq!(snapshot_at(Some(&sample), at).pressure, 0.1);
        assert_eq!(
            snapshot_at(Some(&sample), at + MAX_AGE + Duration::from_millis(1)).pressure,
            1.0
        );
        assert_eq!(snapshot_at(None, at).pressure, 1.0);
        assert_eq!(
            snapshot_at(
                Some(&Sample {
                    at,
                    value: Err("fixture".into())
                }),
                at
            )
            .pressure,
            1.0
        );
    }
}
