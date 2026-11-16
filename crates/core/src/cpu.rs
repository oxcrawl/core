//! Process-lifetime bounded CPU workers. Request cancellation never frees a busy slot.
use std::{
    io,
    panic::{AssertUnwindSafe, catch_unwind},
    sync::{Arc, Mutex, OnceLock, mpsc},
    thread,
};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, oneshot};
type Work = Box<dyn FnOnce() + Send>;
type Outcome<T> = std::thread::Result<T>;
struct Job {
    work: Work,
    _permit: OwnedSemaphorePermit,
}
const MAX_WORKERS: usize = 32;
struct CpuPool {
    queue: mpsc::SyncSender<Job>,
    slots: Arc<Semaphore>,
    _workers: Vec<thread::JoinHandle<()>>,
}
fn owned_work<T: Send + 'static>(
    work: impl FnOnce() -> T + Send + 'static,
) -> (Work, oneshot::Receiver<Outcome<T>>) {
    let (reply, result) = oneshot::channel();
    let job = Box::new(move || {
        // Catch per-job panics so a bad parser cannot retire a worker.
        let value = catch_unwind(AssertUnwindSafe(work));
        let _ = reply.send(value); // A cancelled caller does not cancel the CPU job.
    });
    (job, result)
}
impl CpuPool {
    fn new(count: usize) -> io::Result<Self> {
        if !(1..=MAX_WORKERS).contains(&count) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "CPU workers must be in 1..=32",
            ));
        }
        let (queue, receive) = mpsc::sync_channel::<Job>(count);
        let receive = Arc::new(Mutex::new(receive));
        let mut workers = Vec::with_capacity(count);
        for id in 0..count {
            let receive = receive.clone();
            workers.push(
                thread::Builder::new()
                    .name(format!("oxcrawl-cpu-{id}"))
                    .spawn(move || {
                        loop {
                            // Release queue ownership before executing CPU work.
                            let next = {
                                let receiver = receive.lock().unwrap();
                                receiver.recv()
                            };
                            match next {
                                Ok(Job { work, _permit }) => {
                                    work();
                                    drop(_permit);
                                }
                                Err(_) => break,
                            }
                        }
                    })?,
            );
        }
        Ok(Self {
            queue,
            slots: Arc::new(Semaphore::new(count)),
            _workers: workers,
        })
    }
    fn dispatch(&self, work: Work, permit: OwnedSemaphorePermit) {
        // Exactly `count` permits and queue entries: admitted jobs cannot fill
        // an already full queue. The worker owns the permit through completion.
        if self
            .queue
            .try_send(Job {
                work,
                _permit: permit,
            })
            .is_err()
        {
            panic!("bounded CPU executor unavailable");
        }
    }
    fn run<T: Send + 'static>(
        &self,
        work: impl FnOnce() -> T + Send + 'static,
    ) -> impl Future<Output = T> + Send + '_ {
        // Erase and heap-own large captures before constructing the async frame.
        let (job, result) = owned_work(work);
        async move {
            let permit = self
                .slots
                .clone()
                .acquire_owned()
                .await
                .expect("CPU admission remains open");
            self.dispatch(job, permit);
            match result
                .await
                .expect("CPU worker returns a result even when the parser panics")
            {
                Ok(value) => value,
                Err(panic) => std::panic::resume_unwind(panic),
            }
        }
    }
    fn try_run<T: Send + 'static>(
        &self,
        work: impl FnOnce() -> T + Send + 'static,
    ) -> impl Future<Output = Option<T>> + Send + '_ {
        let (job, result) = owned_work(work);
        async move {
            let permit = self.slots.clone().try_acquire_owned().ok()?;
            self.dispatch(job, permit);
            match result
                .await
                .expect("CPU worker returns a result even when the parser panics")
            {
                Ok(value) => Some(value),
                Err(panic) => std::panic::resume_unwind(panic),
            }
        }
    }
}
fn worker_count(raw: Option<&str>, parallelism: usize) -> io::Result<usize> {
    match raw {
        Some(raw) => raw
            .parse::<usize>()
            .ok()
            .filter(|n| (1..=MAX_WORKERS).contains(n))
            .ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "CRAWL4RS_PARSE must be in 1..=32",
                )
            }),
        None => Ok(parallelism.clamp(1, MAX_WORKERS)),
    }
}
fn affinity_parallelism() -> usize {
    #[cfg(target_os = "linux")]
    {
        // Query CPU affinity directly. std::available_parallelism may read
        // cgroup files synchronously, which does not belong on this path.
        // SAFETY: cpu_set_t is a plain bit mask; all-zero is a valid empty mask.
        let mut set = unsafe { std::mem::zeroed::<libc::cpu_set_t>() };
        // SAFETY: `set` is an initialized writable CPU mask of the stated size;
        // sched_getaffinity completes before this stack buffer is released.
        if unsafe { libc::sched_getaffinity(0, std::mem::size_of_val(&set), &mut set) } == 0 {
            // SAFETY: the successful syscall initialized this valid cpu_set_t.
            return usize::try_from(unsafe { libc::CPU_COUNT(&set) })
                .unwrap_or(2)
                .max(1);
        }
    }
    2
}
fn pool() -> io::Result<&'static CpuPool> {
    static POOL: OnceLock<Result<CpuPool, String>> = OnceLock::new();
    POOL.get_or_init(|| {
        let raw = std::env::var("CRAWL4RS_PARSE").ok();
        let n = worker_count(raw.as_deref(), affinity_parallelism());
        n.and_then(CpuPool::new).map_err(|e| e.to_string())
    })
    .as_ref()
    .map_err(|e| io::Error::other(e.clone()))
}
/// Warm the fixed worker set during crawler startup, before accepting requests.
pub fn initialize() -> io::Result<()> {
    pool().map(|_| ())
}
pub fn run<T: Send + 'static>(
    work: impl FnOnce() -> T + Send + 'static,
) -> impl Future<Output = T> + Send {
    pool()
        .expect("mandatory CPU executor initialization")
        .run(work)
}
/// Optional previews never queue ahead of required parsing.
pub fn try_run<T: Send + 'static>(
    work: impl FnOnce() -> T + Send + 'static,
) -> impl Future<Output = Option<T>> + Send {
    pool()
        .expect("mandatory CPU executor initialization")
        .try_run(work)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn large_captures_do_not_expand_async_frames() {
        let pool = CpuPool::new(1).unwrap();
        let input = [17u8; 32768];
        let future = pool.run(move || input.iter().copied().map(u64::from).sum::<u64>());
        assert!(std::mem::size_of_val(&future) < 1024);
        let input = [17u8; 32768];
        let optional = pool.try_run(move || input.iter().copied().map(u64::from).sum::<u64>());
        assert!(std::mem::size_of_val(&optional) < 1024);
    }
    #[test]
    fn configuration_is_bounded() {
        assert_eq!(worker_count(None, 256).unwrap(), 32);
        assert_eq!(worker_count(Some("2"), 8).unwrap(), 2);
        for invalid in ["0", "33", "-1", "no"] {
            assert!(worker_count(Some(invalid), 8).is_err());
        }
    }
    #[tokio::test(flavor = "current_thread")]
    async fn cancellation_retains_capacity_and_cpu_runs_outside_tokio() {
        let pool = Arc::new(CpuPool::new(1).unwrap());
        let (started, ready) = oneshot::channel();
        let (release, blocked) = mpsc::sync_channel(1);
        let task = {
            let pool = pool.clone();
            tokio::spawn(async move {
                pool.run(move || {
                    started
                        .send(thread::current().name().unwrap().to_string())
                        .unwrap();
                    blocked.recv().unwrap();
                })
                .await
            })
        };
        let name = ready.await.unwrap();
        assert!(name.starts_with("oxcrawl-cpu-"));
        task.abort();
        let _ = task.await;
        assert_eq!(pool.slots.available_permits(), 0);
        assert!(pool.try_run(|| 7).await.is_none());
        release.send(()).unwrap();
        assert_eq!(
            tokio::time::timeout(std::time::Duration::from_secs(2), pool.run(|| 42))
                .await
                .unwrap(),
            42
        );
    }
    #[test]
    fn parsing_progresses_while_tokios_blocking_pool_is_saturated() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .max_blocking_threads(1)
            .build()
            .unwrap();
        let pool = CpuPool::new(1).unwrap();
        runtime.block_on(async {
            let (started, ready) = oneshot::channel();
            let (release, blocked) = mpsc::sync_channel(1);
            let blocking = tokio::task::spawn_blocking(move || {
                started.send(()).unwrap();
                blocked.recv().unwrap();
            });
            ready.await.unwrap();
            let parsed =
                tokio::time::timeout(std::time::Duration::from_millis(200), pool.run(|| 42)).await;
            release.send(()).unwrap();
            blocking.await.unwrap();
            assert_eq!(
                parsed.expect("parsing must not queue behind unrelated blocking work"),
                42
            );
        });
    }
    #[tokio::test]
    async fn parser_panic_reaches_caller_without_retiring_worker() {
        let pool = Arc::new(CpuPool::new(1).unwrap());
        let task = {
            let pool = pool.clone();
            tokio::spawn(async move { pool.run(|| panic!("parser fixture")).await })
        };
        assert!(task.await.unwrap_err().is_panic());
        assert_eq!(pool.run(|| 42).await, 42);
    }
}
