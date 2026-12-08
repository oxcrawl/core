//! Bounded startup I/O for core's Chromium launcher.
use crate::ingress::{operation, timed};
use crawl4rs_async::sync::{Semaphore, oneshot};
use io_uring::{IoUring, Probe, opcode, types};
use std::{
    ffi::CString,
    io,
    os::{
        fd::{AsRawFd, FromRawFd, OwnedFd},
        unix::ffi::OsStrExt,
    },
    path::PathBuf,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};

static STARTUP_SLOTS: Semaphore = Semaphore::const_new(8);
static STDERR_SLOTS: Semaphore = Semaphore::const_new(32);
const STDERR_LIMIT: usize = 64 * 1024;
const STDERR_CHECK_INTERVAL: Duration = Duration::from_millis(500);

async fn run<T: Send + 'static>(
    required: &'static [u8],
    work: impl FnOnce(&mut IoUring) -> io::Result<T> + Send + 'static,
) -> io::Result<T> {
    let permit = STARTUP_SLOTS.try_acquire().map_err(|_| {
        io::Error::new(
            io::ErrorKind::WouldBlock,
            "Chromium startup ring workers at capacity",
        )
    })?;
    run_ring(permit, required, "chrome-startup", work).await
}

pub(crate) async fn run_ring<T: Send + 'static>(
    permit: crawl4rs_async::sync::SemaphorePermit<'static>,
    required: &'static [u8],
    thread_name: &str,
    work: impl FnOnce(&mut IoUring) -> io::Result<T> + Send + 'static,
) -> io::Result<T> {
    let (reply, result) = oneshot::channel();
    std::thread::Builder::new()
        .name(thread_name.into())
        .spawn(move || {
            let _permit = permit;
            let result = startup_ring(required).and_then(|mut ring| work(&mut ring));
            let _ = reply.send(result);
        })?;
    result
        .await
        .map_err(|_| io::Error::other("I/O ring worker stopped"))?
}

pub(crate) fn startup_ring(required: &[u8]) -> io::Result<IoUring> {
    let ring = IoUring::new(8)?;
    let mut probe = Probe::new();
    ring.submitter().register_probe(&mut probe)?;
    let missing: Vec<_> = required
        .iter()
        .copied()
        .filter(|&code| !probe.is_supported(code))
        .collect();
    if !missing.is_empty() {
        return Err(io::Error::new(
            io::ErrorKind::Unsupported,
            format!("mandatory io_uring opcodes unavailable: {missing:?}"),
        ));
    }
    Ok(ring)
}

pub fn probe_browser_startup() -> io::Result<()> {
    find_chromium_on_path()?.ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::NotFound,
            "executable Chromium not found on PATH",
        )
    })?;
    startup_ring(&[
        opcode::Socket::CODE,
        opcode::Bind::CODE,
        opcode::Listen::CODE,
        opcode::Accept::CODE,
        opcode::Recv::CODE,
        opcode::Send::CODE,
        opcode::Close::CODE,
        opcode::Statx::CODE,
        opcode::MkDirAt::CODE,
        opcode::OpenAt::CODE,
        opcode::Read::CODE,
        opcode::LinkTimeout::CODE,
    ])?;
    Ok(())
}

pub fn find_chromium_on_path() -> io::Result<Option<PathBuf>> {
    let Some(path) = std::env::var_os("PATH") else {
        return Ok(None);
    };
    let mut ring = startup_ring(&[opcode::Statx::CODE])?;
    let names = [
        "chromium",
        "chromium-browser",
        "google-chrome",
        "google-chrome-stable",
    ];
    for directory in std::env::split_paths(&path) {
        for name in names {
            let candidate = directory.join(name);
            let Ok(path) = CString::new(candidate.as_os_str().as_bytes()) else {
                continue;
            };
            let mut stat = std::mem::MaybeUninit::<libc::statx>::zeroed();
            let request = opcode::Statx::new(
                types::Fd(libc::AT_FDCWD),
                path.as_ptr(),
                stat.as_mut_ptr().cast(),
            )
            .mask(libc::STATX_TYPE | libc::STATX_MODE)
            .build();
            match operation(&mut ring, request) {
                Ok(_) => {
                    // SAFETY: The successful Statx CQE guarantees the kernel initialized stat.
                    let stat = unsafe { stat.assume_init() };
                    let required = libc::STATX_TYPE | libc::STATX_MODE;
                    if stat.stx_mask & required == required
                        && stat.stx_mode & libc::S_IFMT as u16 == libc::S_IFREG as u16
                        && stat.stx_mode & 0o111 != 0
                    {
                        return Ok(Some(candidate));
                    }
                }
                Err(error)
                    if matches!(
                        error.raw_os_error(),
                        Some(
                            libc::ENOENT
                                | libc::ENOTDIR
                                | libc::EACCES
                                | libc::ELOOP
                                | libc::ENAMETOOLONG
                        )
                    ) => {}
                Err(error) => return Err(error),
            }
        }
    }
    Ok(None)
}

pub(crate) const DIRECTORY_OPS: &[u8] = &[opcode::MkDirAt::CODE, opcode::OpenAt::CODE];

pub(crate) fn open_or_create_directory(
    ring: &mut IoUring,
    path: &std::path::Path,
) -> io::Result<OwnedFd> {
    let cwd = types::Fd(libc::AT_FDCWD);
    let path_cstr = |path: &std::path::Path| {
        CString::new(path.as_os_str().as_bytes())
            .map_err(|error| io::Error::new(io::ErrorKind::InvalidInput, error))
    };
    let parents: Vec<_> = path
        .ancestors()
        .filter(|p| !p.as_os_str().is_empty() && p.parent().is_some())
        .collect();
    for parent in parents.into_iter().rev() {
        let name = path_cstr(parent)?;
        let mkdir = opcode::MkDirAt::new(cwd, name.as_ptr()).mode(0o777).build();
        match operation(ring, mkdir) {
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {}
            result => {
                result?;
            }
        }
    }
    let name = path_cstr(path)?;
    let fd = operation(
        ring,
        opcode::OpenAt::new(cwd, name.as_ptr())
            .flags(libc::O_PATH | libc::O_DIRECTORY | libc::O_CLOEXEC)
            .build(),
    )?;
    // SAFETY: The successful OpenAt CQE returned a new, unowned descriptor.
    Ok(unsafe { OwnedFd::from_raw_fd(fd) })
}

pub fn create_directory(path: &std::path::Path) -> io::Result<()> {
    let mut ring = startup_ring(DIRECTORY_OPS)?;
    open_or_create_directory(&mut ring, path).map(drop)
}

pub async fn create_browser_profile(path: PathBuf) -> io::Result<()> {
    run(DIRECTORY_OPS, move |ring| {
        open_or_create_directory(ring, &path).map(drop)
    })
    .await
}

/// Keeps the browser's stderr reader alive until its session finishes.
pub struct BrowserStderr(Arc<AtomicBool>);

impl Drop for BrowserStderr {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Relaxed);
    }
}

/// Return the DevTools advertisement and keep draining stderr with fixed storage.
pub async fn browser_devtools_advertisement(pipe: OwnedFd) -> io::Result<(String, BrowserStderr)> {
    let permit = STDERR_SLOTS.try_acquire().map_err(|_| {
        io::Error::new(
            io::ErrorKind::WouldBlock,
            "Chromium stderr readers at capacity",
        )
    })?;
    let stop = Arc::new(AtomicBool::new(false));
    let guard = BrowserStderr(stop.clone());
    let (reply, result) = oneshot::channel();
    std::thread::Builder::new()
        .name("chrome-stderr".into())
        .spawn(move || {
            let _permit = permit;
            let mut buffer = [0u8; 4096];
            let setup = startup_ring(&[opcode::Read::CODE, opcode::LinkTimeout::CODE]).and_then(
                |mut ring| {
                    read_advertisement(&mut ring, &pipe, &mut buffer, &stop)
                        .map(|endpoint| (ring, endpoint))
                },
            );
            let (mut ring, endpoint) = match setup {
                Ok(value) => value,
                Err(error) => {
                    let _ = reply.send(Err(error));
                    return;
                }
            };
            if reply.send(Ok(endpoint)).is_err() {
                return;
            }
            while !stop.load(Ordering::Relaxed) {
                match read_stderr(&mut ring, &pipe, &mut buffer, STDERR_CHECK_INTERVAL) {
                    Ok(0) => break,
                    Ok(_) => {}
                    Err(error) if error.raw_os_error() == Some(libc::ECANCELED) => {}
                    Err(_) => break,
                }
            }
            // The linked read and timeout both complete before the pipe and buffer drop.
        })?;
    let endpoint = result
        .await
        .map_err(|_| io::Error::other("Chromium stderr reader stopped"))??;
    Ok((endpoint, guard))
}

fn read_stderr(
    ring: &mut IoUring,
    pipe: &OwnedFd,
    buffer: &mut [u8],
    timeout: Duration,
) -> io::Result<usize> {
    let entry = opcode::Read::new(
        types::Fd(pipe.as_raw_fd()),
        buffer.as_mut_ptr(),
        buffer.len() as u32,
    )
    .offset(u64::MAX)
    .build();
    timed(ring, entry, timeout)
}

fn read_advertisement(
    ring: &mut IoUring,
    pipe: &OwnedFd,
    buffer: &mut [u8],
    stop: &AtomicBool,
) -> io::Result<String> {
    let deadline = Instant::now() + Duration::from_secs(10);
    let mut output = Vec::with_capacity(STDERR_LIMIT);
    while !stop.load(Ordering::Relaxed) {
        let Some(remaining) = deadline.checked_duration_since(Instant::now()) else {
            break;
        };
        let count = match read_stderr(ring, pipe, buffer, remaining.min(STDERR_CHECK_INTERVAL)) {
            Err(error) if error.raw_os_error() == Some(libc::ECANCELED) => continue,
            result => result?,
        };
        if count == 0 {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "Chromium exited before DevTools",
            ));
        }
        if output.len() + count > STDERR_LIMIT {
            return Err(io::Error::other("Chromium startup stderr exceeded limit"));
        }
        output.extend_from_slice(&buffer[..count]);
        if let Some(endpoint) = output
            .split_inclusive(|&byte| byte == b'\n')
            .find_map(|line| {
                let line = line.strip_suffix(b"\n")?;
                let url = line.strip_prefix(b"DevTools listening on ")?;
                std::str::from_utf8(url)
                    .ok()
                    .map(|url| url.trim_end_matches('\r').to_owned())
            })
        {
            return Ok(endpoint);
        }
    }
    Err(io::Error::new(
        io::ErrorKind::TimedOut,
        "Chromium DevTools startup timed out",
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;

    #[tokio::test]
    async fn devtools_advertisement_keeps_draining_stderr() {
        let (reader, mut writer) = std::io::pipe().unwrap();
        writer
            .write_all(b"DevTools listening on ws://127.0.0.1:9222/devtools/browser/test\n")
            .unwrap();
        let (endpoint, _reader) = browser_devtools_advertisement(reader.into()).await.unwrap();
        assert!(endpoint.ends_with("/devtools/browser/test"));
        tokio::time::sleep(STDERR_CHECK_INTERVAL + Duration::from_millis(100)).await;
        let (reply, result) = oneshot::channel();
        std::thread::spawn(move || {
            let _ = reply.send(writer.write_all(&vec![b'x'; 128 * 1024]));
        });
        tokio::time::timeout(Duration::from_secs(3), result)
            .await
            .expect("Chromium stderr filled its pipe")
            .unwrap()
            .expect("Chromium stderr reader closed after the advertisement");
    }
}
