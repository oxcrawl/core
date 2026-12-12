//! Resident crawler for Linux `fetch`.
//!
//! The first fetch starts a detached process that keeps the io_uring crawler.
//! Later fetches send one length-prefixed JSON request over a Unix socket and
//! print the Markdown. The resident process exits after ten idle minutes.
//! The socket lives under `XDG_RUNTIME_DIR` when that directory is set.

use std::{
    ffi::CString,
    io,
    os::fd::{AsRawFd, FromRawFd, OwnedFd},
    os::unix::ffi::OsStrExt,
    os::unix::process::CommandExt,
    path::{Path, PathBuf},
    time::{Duration, Instant},
};

use tokio::io::DuplexStream;

use crate::{
    LocalEngine, LocalFetchMode, LocalPage, MAX_LOCAL_URLS, PageQuery, bootstrap,
    fetch_page_bridged, fetch_pages_bridged, page_timeout_ms, parse_fetch_mode,
};

const MAX_FRAME: usize = 8 * 1024 * 1024;
const IDLE: Duration = Duration::from_secs(10 * 60);
const START_TIMEOUT: Duration = Duration::from_secs(60);
const REQUEST_TIMEOUT: Duration = Duration::from_secs(5);

#[derive(serde::Serialize, serde::Deserialize)]
struct ResidentRequest {
    #[serde(default)]
    url: String,
    #[serde(default)]
    urls: Vec<String>,
    fetch_mode: String,
    page_timeout_ms: u64,
}

fn mode_name(mode: LocalFetchMode) -> String {
    match mode {
        LocalFetchMode::Http => "http",
        LocalFetchMode::Browser => "browser",
    }
    .to_owned()
}

impl ResidentRequest {
    fn one(query: &PageQuery) -> Self {
        Self {
            url: query.url.clone(),
            urls: Vec::new(),
            fetch_mode: mode_name(query.fetch_mode),
            page_timeout_ms: query.page_timeout_ms,
        }
    }

    fn many(queries: &[PageQuery]) -> Self {
        let first = &queries[0];
        Self {
            url: String::new(),
            urls: queries.iter().map(|query| query.url.clone()).collect(),
            fetch_mode: mode_name(first.fetch_mode),
            page_timeout_ms: first.page_timeout_ms,
        }
    }

    fn is_batch(&self) -> bool {
        !self.urls.is_empty()
    }

    fn label(&self) -> &str {
        self.urls
            .first()
            .map(String::as_str)
            .filter(|url| !url.is_empty())
            .unwrap_or(self.url.as_str())
    }

    fn into_queries(self) -> Result<Vec<PageQuery>, Box<LocalPage>> {
        let label = self.label().to_owned();
        let fetch_mode = match parse_fetch_mode(&self.fetch_mode) {
            Ok(mode) => mode,
            Err(error) => {
                return Err(Box::new(LocalPage::failed(
                    &label,
                    "invalid_mode",
                    "validation",
                    error,
                )));
            }
        };
        let page_timeout_ms = match page_timeout_ms(Some(self.page_timeout_ms)) {
            Ok(timeout) => timeout,
            Err(error) => {
                return Err(Box::new(LocalPage::failed(
                    &label,
                    "invalid_timeout",
                    "validation",
                    error,
                )));
            }
        };
        let urls = if !self.urls.is_empty() {
            self.urls
        } else if !self.url.is_empty() {
            vec![self.url]
        } else {
            return Err(Box::new(LocalPage::failed(
                "",
                "invalid_options",
                "validation",
                "url or urls is required",
            )));
        };
        if urls.len() > MAX_LOCAL_URLS {
            return Err(Box::new(LocalPage::failed(
                &label,
                "invalid_options",
                "validation",
                format!("at most {MAX_LOCAL_URLS} urls"),
            )));
        }
        Ok(urls
            .into_iter()
            .map(|url| PageQuery {
                url,
                fetch_mode,
                page_timeout_ms,
            })
            .collect())
    }
}

/// Fetches one page through the resident crawler, starting it when needed.
pub async fn fetch_resident(query: PageQuery) -> Result<LocalPage, String> {
    let budget = Duration::from_millis(query.page_timeout_ms.saturating_add(5_000));
    let payload =
        serde_json::to_vec(&ResidentRequest::one(&query)).map_err(|error| error.to_string())?;
    let stream = open_resident().await?;
    exchange(stream, payload, budget).await
}

/// Fetches many pages through one resident connection. The resident runs them
/// together on the shared crawler.
pub async fn fetch_resident_many(queries: Vec<PageQuery>) -> Result<Vec<LocalPage>, String> {
    if queries.is_empty() {
        return Err("urls must not be empty".into());
    }
    let budget = Duration::from_millis(queries[0].page_timeout_ms.saturating_add(5_000));
    let payload =
        serde_json::to_vec(&ResidentRequest::many(&queries)).map_err(|error| error.to_string())?;
    let stream = open_resident().await?;
    exchange(stream, payload, budget).await
}

async fn open_resident() -> Result<compio::net::UnixStream, String> {
    let socket = socket_path().map_err(|error| error.to_string())?;
    if let Some(stream) = connect_socket(&socket).await? {
        return Ok(stream);
    }

    let mut gate = Some(lock_exclusive(&socket).map_err(|error| error.to_string())?);
    let started = Instant::now();
    let mut child = None;
    loop {
        if let Some(stream) = connect_socket(&socket).await? {
            drop(gate.take());
            return Ok(stream);
        }
        if let Some(pid) = child {
            if !child_running(pid) {
                return Err(startup_failure(&socket, Some(pid)));
            }
        } else if live_pid(&socket).is_none() {
            prepare_socket(&socket).map_err(|error| error.to_string())?;
            child = Some(spawn_resident(&socket).map_err(|error| error.to_string())?);
        }
        if started.elapsed() >= START_TIMEOUT {
            if let Some(pid) = child {
                // SAFETY: SIGTERM asks the child this command spawned to exit.
                unsafe { libc::kill(pid as libc::pid_t, libc::SIGTERM) };
            }
            return Err(startup_failure(
                &socket,
                child.or_else(|| live_pid(&socket)),
            ));
        }
        oxcrawl_async::time::sleep(Duration::from_millis(20)).await;
    }
}

/// Running or stopped resident, as seen from another process.
pub struct ResidentStatus {
    pub socket: PathBuf,
    pub running: bool,
    pub pid: Option<u32>,
    pub backend: String,
    pub chromium: bool,
}

/// Reports the resident pid, socket, and the I/O backend it is using.
pub fn resident_status() -> io::Result<ResidentStatus> {
    let socket = socket_path()?;
    let chromium = chromium_on_path();
    if let Some(pid) = live_pid(&socket) {
        let backend = read_text(&backend_file(&socket))
            .unwrap_or_else(|| crate::local_io_label().unwrap_or("io_uring").to_owned());
        return Ok(ResidentStatus {
            socket,
            running: true,
            pid: Some(pid),
            backend,
            chromium,
        });
    }
    Ok(ResidentStatus {
        socket,
        running: false,
        pid: None,
        backend: crate::local_io_label()?.to_owned(),
        chromium,
    })
}

/// Asks the resident to exit and removes its socket.
pub async fn stop_resident() -> io::Result<()> {
    let socket = socket_path()?;
    if let Some(pid) = live_pid(&socket) {
        // SAFETY: SIGTERM asks the resident recorded in the pid file to exit.
        unsafe { libc::kill(pid as libc::pid_t, libc::SIGTERM) };
        let started = Instant::now();
        while process_alive(pid) && started.elapsed() < Duration::from_secs(5) {
            oxcrawl_async::time::sleep(Duration::from_millis(50)).await;
        }
        if process_alive(pid) {
            return Err(io::Error::other(format!("resident pid {pid} did not exit")));
        }
    }
    let _ = remove_file(&socket);
    let _ = remove_file(&pid_file(&socket));
    let _ = remove_file(&backend_file(&socket));
    Ok(())
}

/// Runs the resident crawler until it is idle or signaled.
pub async fn serve_resident(socket: Option<PathBuf>) -> io::Result<()> {
    let socket = match socket {
        Some(path) => absolute(path)?,
        None => socket_path()?,
    };
    prepare_socket(&socket)?;
    let engine = bootstrap().await?;
    let _cleanup = Removed {
        paths: vec![socket.clone(), pid_file(&socket), backend_file(&socket)],
    };
    if engine.is_polling() {
        let listener = compio::net::UnixListener::bind(&socket).await?;
        mark_ready(&socket, &engine)?;
        run_polling(listener, engine).await
    } else {
        let ingress = oxcrawl_fetch_uring::RingStreamIngress::start_unix(&socket)?;
        mark_ready(&socket, &engine)?;
        run_ring(ingress, engine).await
    }
}

fn mark_ready(socket: &Path, engine: &LocalEngine) -> io::Result<()> {
    chmod(socket, 0o600)?;
    write_pid(&pid_file(socket))?;
    write_text(
        &backend_file(socket),
        &format!("{}\n", engine.backend_name()),
    )?;
    eprintln!("oxcrawl-local resident ready");
    Ok(())
}

fn watch_stop() -> oxcrawl_async::sync::watch::Receiver<bool> {
    let (shutdown_tx, shutdown) = oxcrawl_async::sync::watch::channel(false);
    // Detach so dropping the join handle cannot cancel the watcher and close
    // the channel. A closed channel would look like a shutdown request.
    oxcrawl_async::spawn_detached(async move {
        let terminate = oxcrawl_async::signal::unix::signal(
            oxcrawl_async::signal::unix::SignalKind::terminate(),
        );
        let ctrl_c = oxcrawl_async::signal::ctrl_c();
        oxcrawl_async::pin!(ctrl_c);
        let stop = oxcrawl_async::select! {
            result = terminate => result.is_ok(),
            result = &mut ctrl_c => result.is_ok(),
        };
        if stop {
            let _ = shutdown_tx.send(true);
        }
        std::future::pending::<()>().await
    });
    shutdown
}

async fn run_ring(
    mut ingress: oxcrawl_fetch_uring::RingStreamIngress,
    engine: LocalEngine,
) -> io::Result<()> {
    let mut shutdown = watch_stop();
    oxcrawl_async::island::initialize();
    let mut connections = oxcrawl_async::JoinSet::new();
    while !*shutdown.borrow() {
        let idle = oxcrawl_async::time::sleep(IDLE);
        oxcrawl_async::select! {
            biased;
            result = shutdown.changed() => {
                if result.is_ok() && *shutdown.borrow() {
                    break;
                }
            }
            Some(result) = connections.join_next(), if !connections.is_empty() => {
                if let Err(error) = result {
                    tracing::warn!(%error, "resident fetch task failed");
                }
            }
            stream = ingress.accept(), if connections.len() < oxcrawl_fetch_uring::STREAM_INGRESS_CONNECTIONS => {
                let Some(oxcrawl_fetch_uring::RingStreamConnection { io, closed: _ }) = stream else {
                    break;
                };
                let engine = engine.clone();
                connections.spawn(async move {
                    oxcrawl_async::hyper_exec::serve_on_island(async move {
                        if let Err(error) = conversation(io, engine).await {
                            tracing::debug!(%error, "resident connection closed");
                        }
                    })
                    .await;
                });
            }
            _ = idle, if connections.is_empty() => break,
        }
    }

    ingress.stop_accepting();
    let drain = Duration::from_secs(5);
    match oxcrawl_async::timeout(drain, async {
        while connections.join_next().await.is_some() {}
        ingress.join().await
    })
    .await
    {
        Ok(result) => result,
        Err(_) => {
            ingress.cancel();
            connections.shutdown().await;
            ingress.join().await
        }
    }
}

async fn run_polling(listener: compio::net::UnixListener, engine: LocalEngine) -> io::Result<()> {
    let mut shutdown = watch_stop();
    oxcrawl_async::island::initialize();
    let (done_tx, mut done_rx) =
        tokio::sync::mpsc::channel::<()>(oxcrawl_fetch_uring::STREAM_INGRESS_CONNECTIONS);
    let mut active = 0usize;
    while !*shutdown.borrow() {
        let idle = oxcrawl_async::time::sleep(IDLE);
        oxcrawl_async::select! {
            biased;
            result = shutdown.changed() => {
                if result.is_ok() && *shutdown.borrow() {
                    break;
                }
            }
            Some(()) = done_rx.recv() => {
                active = active.saturating_sub(1);
            }
            accepted = listener.accept(), if active < oxcrawl_fetch_uring::STREAM_INGRESS_CONNECTIONS => {
                let Ok((stream, _)) = accepted else {
                    break;
                };
                active += 1;
                let engine = engine.clone();
                let done_tx = done_tx.clone();
                // The compio socket is not Send. This task stays on the runtime thread.
                compio::runtime::spawn(async move {
                    if let Err(error) = conversation_polling(stream, engine).await {
                        tracing::debug!(%error, "resident connection closed");
                    }
                    let _ = done_tx.send(()).await;
                })
                .detach();
            }
            _ = idle, if active == 0 => break,
        }
    }
    let drain = Instant::now() + Duration::from_secs(5);
    while active > 0 && Instant::now() < drain {
        oxcrawl_async::select! {
            Some(()) = done_rx.recv() => active = active.saturating_sub(1),
            _ = oxcrawl_async::time::sleep(Duration::from_millis(50)) => {}
        }
    }
    Ok(())
}

async fn conversation_polling(
    mut stream: compio::net::UnixStream,
    engine: LocalEngine,
) -> io::Result<()> {
    let request = match read_compio_request(&mut stream).await {
        Ok(request) => request,
        Err(error) => {
            let page = LocalPage::failed("", "bad_request", "validation", error.to_string());
            return write_compio_json(&mut stream, &page).await;
        }
    };
    let batch = request.is_batch();
    let queries = match request.into_queries() {
        Ok(queries) => queries,
        Err(page) => {
            if batch {
                return write_compio_json(&mut stream, &vec![*page]).await;
            }
            return write_compio_json(&mut stream, &*page).await;
        }
    };
    if batch {
        let pages = fetch_pages_bridged(engine, queries).await;
        return write_compio_json(&mut stream, &pages).await;
    }
    let query = queries
        .into_iter()
        .next()
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "missing url"))?;
    let page = fetch_page_bridged(engine, query).await;
    write_compio_json(&mut stream, &page).await
}

async fn read_compio_request(stream: &mut compio::net::UnixStream) -> io::Result<ResidentRequest> {
    let payload = match oxcrawl_async::timeout(REQUEST_TIMEOUT, read_compio_payload(stream)).await {
        Ok(payload) => payload?,
        Err(_) => {
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "resident request timed out",
            ));
        }
    };
    serde_json::from_slice(&payload)
        .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))
}

async fn read_compio_payload(stream: &mut compio::net::UnixStream) -> io::Result<Vec<u8>> {
    use compio::io::AsyncReadExt;
    let header = stream.read_exact(vec![0u8; 4]).await;
    header.0?;
    let len = frame_len(&header.1)?;
    let body = stream.read_exact(vec![0u8; len]).await;
    body.0?;
    Ok(body.1)
}

async fn write_compio_json(
    stream: &mut compio::net::UnixStream,
    value: &impl serde::Serialize,
) -> io::Result<()> {
    use compio::io::AsyncWriteExt;
    let payload = serde_json::to_vec(value).map_err(io::Error::other)?;
    let frame = encode_frame(&payload)?;
    let written = stream.write_all(frame).await;
    written.0?;
    Ok(())
}

async fn conversation(mut io: DuplexStream, engine: LocalEngine) -> io::Result<()> {
    let request = match read_request(&mut io).await {
        Ok(request) => request,
        Err(error) => {
            let page = LocalPage::failed("", "bad_request", "validation", error.to_string());
            return write_json(&mut io, &page).await;
        }
    };
    let batch = request.is_batch();
    let queries = match request.into_queries() {
        Ok(queries) => queries,
        Err(page) => {
            if batch {
                return write_json(&mut io, &vec![*page]).await;
            }
            return write_json(&mut io, &page).await;
        }
    };
    if batch {
        let pages = fetch_pages_bridged(engine, queries).await;
        return write_json(&mut io, &pages).await;
    }
    let query = queries
        .into_iter()
        .next()
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "missing url"))?;
    let page = fetch_page_bridged(engine, query).await;
    write_json(&mut io, &page).await
}

async fn read_request(io: &mut DuplexStream) -> io::Result<ResidentRequest> {
    let payload = match tokio::time::timeout(REQUEST_TIMEOUT, read_payload(io)).await {
        Ok(payload) => payload?,
        Err(_) => {
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "resident request timed out",
            ));
        }
    };
    serde_json::from_slice(&payload)
        .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))
}

async fn read_payload(io: &mut DuplexStream) -> io::Result<Vec<u8>> {
    use tokio::io::AsyncReadExt;
    let mut len_buf = [0u8; 4];
    io.read_exact(&mut len_buf).await?;
    let len = frame_len(&len_buf)?;
    let mut body = vec![0u8; len];
    io.read_exact(&mut body).await?;
    Ok(body)
}

async fn write_json(io: &mut DuplexStream, value: &impl serde::Serialize) -> io::Result<()> {
    use tokio::io::AsyncWriteExt;
    let payload = serde_json::to_vec(value).map_err(io::Error::other)?;
    let frame = encode_frame(&payload)?;
    io.write_all(&frame).await?;
    Ok(())
}

async fn connect_socket(path: &Path) -> Result<Option<compio::net::UnixStream>, String> {
    match compio::net::UnixStream::connect(path).await {
        Ok(stream) => Ok(Some(stream)),
        Err(error) if is_absent(&error) => Ok(None),
        Err(error) => Err(format!("resident socket: {error}")),
    }
}

fn is_absent(error: &io::Error) -> bool {
    matches!(
        error.kind(),
        io::ErrorKind::NotFound
            | io::ErrorKind::ConnectionRefused
            | io::ErrorKind::ConnectionReset
            | io::ErrorKind::ConnectionAborted
    )
}

async fn exchange<T: serde::de::DeserializeOwned>(
    stream: compio::net::UnixStream,
    payload: Vec<u8>,
    budget: Duration,
) -> Result<T, String> {
    match oxcrawl_async::timeout(budget, round_trip(stream, payload)).await {
        Ok(result) => result,
        Err(_) => Err("resident fetch timed out".into()),
    }
}

async fn round_trip<T: serde::de::DeserializeOwned>(
    mut stream: compio::net::UnixStream,
    payload: Vec<u8>,
) -> Result<T, String> {
    use compio::io::{AsyncReadExt, AsyncWriteExt};
    let frame = encode_frame(&payload).map_err(|error| error.to_string())?;
    let written = stream.write_all(frame).await;
    written.0.map_err(|error| error.to_string())?;
    let read = stream.read_exact([0u8; 4]).await;
    read.0.map_err(|error| error.to_string())?;
    let len = frame_len(&read.1).map_err(|error| error.to_string())?;
    let body: Box<[u8]> = vec![0u8; len].into_boxed_slice();
    let read = stream.read_exact(body).await;
    read.0.map_err(|error| error.to_string())?;
    serde_json::from_slice(&read.1).map_err(|error| error.to_string())
}

fn encode_frame(payload: &[u8]) -> io::Result<Vec<u8>> {
    if payload.len() > MAX_FRAME {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "frame is too large",
        ));
    }
    let mut frame = Vec::with_capacity(4 + payload.len());
    frame.extend_from_slice(&(payload.len() as u32).to_le_bytes());
    frame.extend_from_slice(payload);
    Ok(frame)
}

fn frame_len(bytes: &[u8]) -> io::Result<usize> {
    let bytes: [u8; 4] = bytes
        .try_into()
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "short frame length"))?;
    let len = u32::from_le_bytes(bytes) as usize;
    if len > MAX_FRAME {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "frame is too large",
        ));
    }
    Ok(len)
}

fn socket_path() -> io::Result<PathBuf> {
    if let Some(path) = std::env::var_os("OXCRAWL_LOCAL_SOCKET") {
        return absolute(PathBuf::from(path));
    }
    let stamp = binary_stamp();
    Ok(runtime_dir()
        .join(format!("oxcrawl-local-{stamp:016x}"))
        .join("sock"))
}

fn absolute(path: PathBuf) -> io::Result<PathBuf> {
    if path.is_absolute() {
        Ok(path)
    } else {
        Ok(std::env::current_dir()?.join(path))
    }
}

fn runtime_dir() -> PathBuf {
    if let Some(dir) = std::env::var_os("XDG_RUNTIME_DIR") {
        let dir = PathBuf::from(dir);
        if dir.is_absolute() {
            return dir;
        }
    }
    // SAFETY: geteuid reads the effective user id and does not change process state.
    let user = unsafe { libc::geteuid() };
    std::env::temp_dir().join(format!("oxcrawl-local-{user}"))
}

fn binary_stamp() -> u64 {
    let Ok(exe) = std::env::current_exe() else {
        return 0;
    };
    let Ok(path) = path_cstr(&exe) else {
        return 0;
    };
    let mut info = std::mem::MaybeUninit::<libc::stat>::uninit();
    // SAFETY: `path` is nul-terminated and `info` is written by stat before it is read.
    if unsafe { libc::stat(path.as_ptr(), info.as_mut_ptr()) } != 0 {
        return 0;
    }
    // SAFETY: stat returned success, so `info` is initialized.
    let info = unsafe { info.assume_init() };
    (info.st_ino)
        ^ (info.st_mtime as u64).wrapping_mul(0x9e37_79b9_7f4a_7c15)
        ^ (info.st_mtime_nsec as u64)
        ^ (info.st_size as u64)
}

fn prepare_socket(socket: &Path) -> io::Result<()> {
    if let Some(parent) = socket.parent() {
        ensure_dir(parent)?;
    }
    remove_file(socket)
}

fn ensure_dir(path: &Path) -> io::Result<()> {
    if !path.is_absolute() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "socket directory must be absolute",
        ));
    }
    let mut built = PathBuf::from("/");
    for part in path.components() {
        let std::path::Component::Normal(name) = part else {
            continue;
        };
        built.push(name);
        let path = path_cstr(&built)?;
        // SAFETY: `path` is a nul-terminated directory path. The mode is a permission bit set.
        if unsafe { libc::mkdir(path.as_ptr(), 0o700) } == 0 {
            chmod(&built, 0o700)?;
        } else {
            let error = io::Error::last_os_error();
            if error.kind() != io::ErrorKind::AlreadyExists {
                return Err(error);
            }
        }
    }
    Ok(())
}

fn spawn_resident(socket: &Path) -> io::Result<u32> {
    let exe = std::env::current_exe()?;
    let dir = socket.parent().ok_or_else(|| {
        io::Error::new(io::ErrorKind::InvalidInput, "socket path has no directory")
    })?;
    let mut command = std::process::Command::new(exe);
    command
        .arg("resident")
        .arg(socket)
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        .stderr(log_stdio(&dir.join("resident.log"))?);
    // SAFETY: setsid is async-signal-safe and runs in the forked child before exec.
    unsafe {
        command.pre_exec(|| {
            if libc::setsid() == -1 {
                return Err(io::Error::last_os_error());
            }
            Ok(())
        });
    }
    let child = command.spawn()?;
    let pid = child.id();
    // This command exits after the request. The resident process keeps running
    // and is reparented when this process exits.
    drop(child);
    Ok(pid)
}

fn log_stdio(path: &Path) -> io::Result<std::process::Stdio> {
    Ok(std::process::Stdio::from(open_fd(
        path,
        libc::O_CREAT | libc::O_APPEND | libc::O_WRONLY,
        0o600,
    )?))
}

fn startup_failure(socket: &Path, pid: Option<u32>) -> String {
    let state = match pid {
        Some(pid) if process_alive(pid) => format!("pid {pid} is still running"),
        Some(pid) => format!("pid {pid} exited"),
        None => "no resident process".to_owned(),
    };
    let log = log_tail(
        &socket
            .parent()
            .unwrap_or(Path::new("."))
            .join("resident.log"),
    );
    if log.is_empty() {
        format!("oxcrawl-local resident did not start; {state}")
    } else {
        format!("oxcrawl-local resident did not start; {state}\n{log}")
    }
}

fn live_pid(socket: &Path) -> Option<u32> {
    let pid = read_pid(&pid_file(socket))?;
    process_alive(pid).then_some(pid)
}

fn pid_file(socket: &Path) -> PathBuf {
    socket
        .parent()
        .unwrap_or(Path::new("."))
        .join("resident.pid")
}

fn backend_file(socket: &Path) -> PathBuf {
    socket
        .parent()
        .unwrap_or(Path::new("."))
        .join("resident.backend")
}

fn write_pid(path: &Path) -> io::Result<()> {
    write_text(path, &format!("{}\n", std::process::id()))
}

fn write_text(path: &Path, text: &str) -> io::Result<()> {
    let fd = open_fd(path, libc::O_CREAT | libc::O_TRUNC | libc::O_WRONLY, 0o600)?;
    // SAFETY: `fd` owns a writable file and `text` stays alive through the call.
    let wrote = unsafe { libc::write(fd.as_raw_fd(), text.as_ptr().cast(), text.len()) };
    if wrote < 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

fn read_text(path: &Path) -> Option<String> {
    let fd = open_fd(path, libc::O_RDONLY, 0).ok()?;
    let mut buf = [0u8; 64];
    // SAFETY: `buf` is writable for 64 bytes and `fd` owns a readable file.
    let n = unsafe { libc::read(fd.as_raw_fd(), buf.as_mut_ptr().cast(), buf.len()) };
    if n <= 0 {
        return None;
    }
    let text = std::str::from_utf8(&buf[..n as usize]).ok()?.trim();
    if text.is_empty() {
        None
    } else {
        Some(text.to_owned())
    }
}

fn chromium_on_path() -> bool {
    let Some(path) = std::env::var_os("PATH") else {
        return false;
    };
    const NAMES: &[&str] = &[
        "chromium",
        "chromium-browser",
        "google-chrome",
        "google-chrome-stable",
    ];
    for directory in std::env::split_paths(&path) {
        for name in NAMES {
            if is_executable(&directory.join(name)) {
                return true;
            }
        }
    }
    false
}

fn is_executable(path: &Path) -> bool {
    let Ok(path) = path_cstr(path) else {
        return false;
    };
    let mut info = std::mem::MaybeUninit::<libc::stat>::uninit();
    // SAFETY: `path` is nul-terminated and `info` is written by stat before it is read.
    if unsafe { libc::stat(path.as_ptr(), info.as_mut_ptr()) } != 0 {
        return false;
    }
    // SAFETY: stat returned success, so `info` is initialized.
    let info = unsafe { info.assume_init() };
    info.st_mode & libc::S_IFMT == libc::S_IFREG && info.st_mode & 0o111 != 0
}

fn read_pid(path: &Path) -> Option<u32> {
    let fd = open_fd(path, libc::O_RDONLY, 0).ok()?;
    let mut buf = [0u8; 32];
    // SAFETY: `buf` is writable for 32 bytes and `fd` owns a readable file.
    let n = unsafe { libc::read(fd.as_raw_fd(), buf.as_mut_ptr().cast(), buf.len()) };
    if n <= 0 {
        return None;
    }
    std::str::from_utf8(&buf[..n as usize])
        .ok()?
        .trim()
        .parse()
        .ok()
}

fn log_tail(path: &Path) -> String {
    let Ok(fd) = open_fd(path, libc::O_RDONLY, 0) else {
        return String::new();
    };
    // SAFETY: `fd` owns a readable file. The offsets are absolute file positions.
    let end = unsafe { libc::lseek(fd.as_raw_fd(), 0, libc::SEEK_END) };
    if end < 0 {
        return String::new();
    }
    let start = (end - 4096).max(0);
    // SAFETY: `fd` owns a readable file and `start` is within the file.
    if unsafe { libc::lseek(fd.as_raw_fd(), start, libc::SEEK_SET) } < 0 {
        return String::new();
    }
    let mut buf = vec![0u8; (end - start) as usize];
    if buf.is_empty() {
        return String::new();
    }
    // SAFETY: `buf` is writable for its length and `fd` owns a readable file.
    let n = unsafe { libc::read(fd.as_raw_fd(), buf.as_mut_ptr().cast(), buf.len()) };
    if n <= 0 {
        return String::new();
    }
    buf.truncate(n as usize);
    String::from_utf8_lossy(&buf).trim().to_owned()
}

fn child_running(pid: u32) -> bool {
    let mut status = 0;
    // SAFETY: `status` is a writable int. WNOHANG returns immediately and reaps
    // an exited child so a zombie is not mistaken for a running process.
    let rc = unsafe { libc::waitpid(pid as libc::pid_t, &mut status, libc::WNOHANG) };
    if rc == 0 {
        return true;
    }
    if rc < 0 && io::Error::last_os_error().raw_os_error() == Some(libc::ECHILD) {
        return process_alive(pid);
    }
    false
}

fn process_alive(pid: u32) -> bool {
    // SAFETY: signal 0 checks that the process exists and does not deliver a signal.
    let rc = unsafe { libc::kill(pid as libc::pid_t, 0) };
    rc == 0 || io::Error::last_os_error().raw_os_error() == Some(libc::EPERM)
}

struct FileLock {
    fd: OwnedFd,
}

impl Drop for FileLock {
    fn drop(&mut self) {
        // SAFETY: `fd` still owns the lock file.
        unsafe { libc::flock(self.fd.as_raw_fd(), libc::LOCK_UN) };
    }
}

fn lock_exclusive(socket: &Path) -> io::Result<FileLock> {
    let path = socket.with_extension("lock");
    if let Some(parent) = path.parent() {
        ensure_dir(parent)?;
    }
    let fd = open_fd(&path, libc::O_CREAT | libc::O_RDWR, 0o600)?;
    loop {
        // SAFETY: `fd` owns the lock file for the life of `FileLock`.
        let rc = unsafe { libc::flock(fd.as_raw_fd(), libc::LOCK_EX) };
        if rc == 0 {
            return Ok(FileLock { fd });
        }
        let error = io::Error::last_os_error();
        if error.kind() != io::ErrorKind::Interrupted {
            return Err(error);
        }
    }
}

fn chmod(path: &Path, mode: libc::mode_t) -> io::Result<()> {
    let path = path_cstr(path)?;
    // SAFETY: `path` is nul-terminated and `mode` is a permission bit set.
    if unsafe { libc::chmod(path.as_ptr(), mode) } != 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

fn remove_file(path: &Path) -> io::Result<()> {
    let path = path_cstr(path)?;
    // SAFETY: `path` is a nul-terminated path.
    if unsafe { libc::unlink(path.as_ptr()) } == 0 {
        return Ok(());
    }
    let error = io::Error::last_os_error();
    if error.kind() == io::ErrorKind::NotFound {
        Ok(())
    } else {
        Err(error)
    }
}

fn open_fd(path: &Path, flags: i32, mode: libc::mode_t) -> io::Result<OwnedFd> {
    let path = path_cstr(path)?;
    // SAFETY: `path` is nul-terminated. `flags` and `mode` are scalar.
    let fd = unsafe { libc::open(path.as_ptr(), flags | libc::O_CLOEXEC, mode) };
    if fd < 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: open returned a new, owned descriptor.
    Ok(unsafe { OwnedFd::from_raw_fd(fd) })
}

fn path_cstr(path: &Path) -> io::Result<CString> {
    CString::new(path.as_os_str().as_bytes())
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "path contains a nul"))
}

struct Removed {
    paths: Vec<PathBuf>,
}

impl Drop for Removed {
    fn drop(&mut self) {
        for path in &self.paths {
            let _ = remove_file(path);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn frame_length_round_trips() {
        let frame = encode_frame(b"{}").unwrap();
        assert_eq!(frame_len(&frame[..4]).unwrap(), 2);
        assert_eq!(&frame[4..], b"{}");
    }

    #[test]
    fn frame_length_rejects_an_oversized_payload() {
        let error = encode_frame(&vec![0; MAX_FRAME + 1]).unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::InvalidData);
    }

    #[test]
    fn single_url_frames_stay_one_page_and_urls_are_a_batch() {
        let first = PageQuery {
            url: "https://example.com/a".into(),
            fetch_mode: LocalFetchMode::Http,
            page_timeout_ms: 30_000,
        };
        let single: ResidentRequest =
            serde_json::from_str(&serde_json::to_string(&ResidentRequest::one(&first)).unwrap())
                .unwrap();
        assert!(!single.is_batch());
        assert_eq!(single.into_queries().unwrap().len(), 1);

        let second = PageQuery {
            url: "https://example.org/b".into(),
            fetch_mode: LocalFetchMode::Http,
            page_timeout_ms: 30_000,
        };
        let batch: ResidentRequest = serde_json::from_str(
            &serde_json::to_string(&ResidentRequest::many(&[first, second])).unwrap(),
        )
        .unwrap();
        assert!(batch.is_batch());
        let urls: Vec<_> = batch
            .into_queries()
            .unwrap()
            .into_iter()
            .map(|query| query.url)
            .collect();
        assert_eq!(urls, ["https://example.com/a", "https://example.org/b"]);
    }
}
