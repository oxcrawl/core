//! Bounded full-duplex stream transport driven by io_uring.
use crate::ingress::{create_ring, open_listener, operation};
use crawl4rs_async::sync::{mpsc, oneshot};
use io_uring::{IoUring, opcode, squeue, types};
use std::{
    io,
    net::SocketAddr,
    os::fd::{AsRawFd, FromRawFd, OwnedFd},
    path::Path,
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU8, Ordering},
    },
    task::{Context, Poll, Wake, Waker},
    thread,
    time::Duration,
};
use tokio::io::{AsyncRead, AsyncWrite, DuplexStream, ReadBuf};

pub const STREAM_INGRESS_CONNECTIONS: usize = 64;
use STREAM_INGRESS_CONNECTIONS as CONNECTIONS;
const CHUNK: usize = 16 * 1024;
const OPEN: u8 = 0;
const DRAIN: u8 = 1;
const STOP: u8 = 2;
const WAKE: u64 = 1;
const ACCEPT: u64 = 2;
const CANCEL_ACCEPT: u64 = 3;
const CANCEL_WAKE: u64 = 4;
const FIRST_CONNECTION: u64 = 8;
const OPERATIONS: u64 = 5;
const RECV: u64 = 0;
const SEND: u64 = 1;
const SEND_TIMER: u64 = 2;
const CANCEL_RECV: u64 = 3;
const CANCEL_SEND: u64 = 4;

struct Control {
    event: OwnedFd,
    mode: AtomicU8,
    notified: AtomicBool,
}

impl Control {
    fn advance(&self, mode: u8) {
        self.mode.fetch_max(mode, Ordering::AcqRel);
        self.notify();
    }
}

impl Wake for Control {
    fn wake(self: Arc<Self>) {
        self.notify();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.notify();
    }
}

impl Control {
    fn notify(&self) {
        if self.notified.swap(true, Ordering::AcqRel) {
            return;
        }
        // Eventfd carries only a scheduler notification. It never carries payload.
        let signal = 1u64.to_ne_bytes();
        loop {
            // SAFETY: The eventfd and its eight-byte input live through the call.
            if unsafe { libc::write(self.event.as_raw_fd(), signal.as_ptr().cast(), signal.len()) }
                >= 0
            {
                return;
            }
            match io::Error::last_os_error().raw_os_error() {
                Some(libc::EINTR) => continue,
                Some(libc::EAGAIN) => return, // A saturated counter is already readable.
                _ => std::process::abort(),
            }
        }
    }
}

pub struct RingStreamConnection {
    pub io: DuplexStream,
    /// Resolves when the ring closes the socket, including on receive/send failure.
    pub closed: oneshot::Receiver<()>,
}

pub struct RingStreamIngress {
    incoming: mpsc::Receiver<RingStreamConnection>,
    control: Arc<Control>,
    done: oneshot::Receiver<io::Result<()>>,
    worker: Option<thread::JoinHandle<()>>,
    local_addr: Option<SocketAddr>,
}

impl RingStreamIngress {
    pub fn start(address: SocketAddr) -> io::Result<Self> {
        let mut ring = create_ring(512, &[opcode::PollAdd::CODE, opcode::AsyncCancel::CODE])?;
        let listener = open_listener(&mut ring, address, CONNECTIONS as i32)?;
        let local_addr = socket2::SockRef::from(&listener)
            .local_addr()?
            .as_socket()
            .ok_or_else(|| io::Error::other("HTTP ingress listener is not an IP socket"))?;
        Self::start_listener(ring, listener, Some(local_addr))
    }

    /// Bind a pathname in a directory owned and managed by the service launcher.
    /// The caller manages the path and its permissions across restarts.
    pub fn start_unix(path: &Path) -> io::Result<Self> {
        if !path.is_absolute() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "Unix listener requires an absolute path",
            ));
        }
        let address = socket2::SockAddr::unix(path)?;
        let mut ring = create_ring(512, &[opcode::PollAdd::CODE, opcode::AsyncCancel::CODE])?;
        let fd = operation(
            &mut ring,
            opcode::Socket::new(libc::AF_UNIX, libc::SOCK_STREAM | libc::SOCK_CLOEXEC, 0).build(),
        )?;
        // SAFETY: Socket returned a new descriptor owned by this listener.
        let listener = unsafe { OwnedFd::from_raw_fd(fd) };
        operation(
            &mut ring,
            opcode::Bind::new(types::Fd(fd), address.as_ptr().cast(), address.len()).build(),
        )?;
        operation(
            &mut ring,
            opcode::Listen::new(types::Fd(fd), CONNECTIONS as i32).build(),
        )?;
        Self::start_listener(ring, listener, None)
    }

    fn start_listener(
        ring: IoUring,
        listener: OwnedFd,
        local_addr: Option<SocketAddr>,
    ) -> io::Result<Self> {
        // SAFETY: eventfd takes an initial counter and scalar flags.
        let event = unsafe { libc::eventfd(0, libc::EFD_NONBLOCK | libc::EFD_CLOEXEC) };
        if event < 0 {
            return Err(io::Error::last_os_error());
        }
        let control = Arc::new(Control {
            // SAFETY: On success eventfd returned a new, unowned descriptor.
            event: unsafe { OwnedFd::from_raw_fd(event) },
            mode: AtomicU8::new(OPEN),
            notified: AtomicBool::new(false),
        });
        let (accepted, incoming) = mpsc::channel(CONNECTIONS);
        let (finished, done) = oneshot::channel();
        let worker_control = control.clone();
        let worker = thread::Builder::new()
            .name("fetch-http-ring".into())
            .spawn(move || {
                let mut reactor = Reactor {
                    ring,
                    listener: Some(listener),
                    connections: (0..CONNECTIONS).map(|_| None).collect(),
                    accepted,
                    control: worker_control,
                    accept_pending: false,
                    accept_cancel: false,
                    wake_pending: false,
                    wake_cancel: false,
                    send_timeout: types::Timespec::from(Duration::from_secs(10)),
                    failure: None,
                };
                // Do not unwind and release any memory still visible to the kernel.
                // Google Rust style forbids catch_unwind because those runtimes abort.
                // This thread catches only to abort: destructors must not run while
                // the kernel still holds the ring buffers.
                #[expect(
                    clippy::disallowed_methods,
                    reason = "abort instead of unwinding across kernel-visible io_uring memory"
                )]
                let result =
                    std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| reactor.run()))
                        .unwrap_or_else(|_| std::process::abort());
                drop(reactor);
                let _ = finished.send(result);
            })?;
        Ok(Self {
            incoming,
            control,
            done,
            worker: Some(worker),
            local_addr,
        })
    }

    pub fn local_addr(&self) -> SocketAddr {
        self.local_addr
            .expect("IP address requested for Unix listener")
    }

    pub async fn accept(&mut self) -> Option<RingStreamConnection> {
        self.incoming.recv().await
    }

    pub fn stop_accepting(&mut self) {
        self.control.advance(DRAIN);
        self.incoming.close();
        while self.incoming.try_recv().is_ok() {}
    }

    pub fn cancel(&self) {
        self.control.advance(STOP);
    }

    /// Cancel-safe until completion. Stop accepting before waiting for the ring.
    pub async fn join(&mut self) -> io::Result<()> {
        let result = (&mut self.done).await;
        let worker = self.worker.take().expect("ingress joined twice");
        // The thread only sends completion after all owned I/O and cleanup finish.
        worker
            .join()
            .map_err(|_| io::Error::other("HTTP ingress thread panicked"))?;
        result.map_err(|_| io::Error::other("HTTP ingress thread stopped without a result"))?
    }
}

impl Drop for RingStreamIngress {
    fn drop(&mut self) {
        if self.worker.is_some() {
            self.cancel();
        }
    }
}

struct Reactor {
    ring: IoUring,
    listener: Option<OwnedFd>,
    connections: Vec<Option<Connection>>,
    accepted: mpsc::Sender<RingStreamConnection>,
    control: Arc<Control>,
    accept_pending: bool,
    accept_cancel: bool,
    wake_pending: bool,
    wake_cancel: bool,
    send_timeout: types::Timespec,
    failure: Option<io::Error>,
}

fn push(ring: &mut IoUring, entry: squeue::Entry, id: u64) {
    // SAFETY: The reactor owns the buffers and timeout used by these SQEs
    // until their target and linked timeout completions have been drained.
    // Each connection has at most five SQEs plus four reactor-wide operations.
    if unsafe { ring.submission().push(&entry.user_data(id)) }.is_err() {
        std::process::abort();
    }
}

fn cancel(ring: &mut IoUring, operation: u64, id: u64) {
    push(ring, opcode::AsyncCancel::new(operation).build(), id);
}

impl Reactor {
    fn run(&mut self) -> io::Result<()> {
        let waker = Waker::from(self.control.clone());
        let mut cx = Context::from_waker(&waker);
        // Reuse the completion scratch space on every iteration.
        let mut completions = Vec::with_capacity(CONNECTIONS * OPERATIONS as usize + 4);
        loop {
            let mode = self.control.mode.load(Ordering::Acquire);
            for (index, slot) in self.connections.iter_mut().enumerate() {
                if let Some(connection) = slot
                    && connection.poll(
                        &mut self.ring,
                        FIRST_CONNECTION + index as u64 * OPERATIONS,
                        mode == STOP,
                        &self.send_timeout,
                        &mut cx,
                    )
                {
                    // All target, cancellation and linked-timeout CQEs are accounted for.
                    *slot = None;
                }
            }
            let have_capacity = self.connections.iter().any(Option::is_none);
            if mode == OPEN && have_capacity && !self.accept_pending {
                let fd = self.listener.as_ref().expect("active listener").as_raw_fd();
                push(
                    &mut self.ring,
                    opcode::Accept::new(types::Fd(fd), std::ptr::null_mut(), std::ptr::null_mut())
                        .flags(libc::SOCK_CLOEXEC)
                        .build(),
                    ACCEPT,
                );
                self.accept_pending = true;
            }
            if mode != OPEN {
                if self.accept_pending && !self.accept_cancel {
                    cancel(&mut self.ring, ACCEPT, CANCEL_ACCEPT);
                    self.accept_cancel = true;
                }
                if !self.accept_pending && !self.accept_cancel {
                    self.listener.take();
                }
            }

            let finished = mode != OPEN
                && self.listener.is_none()
                && self.connections.iter().all(Option::is_none);
            if finished {
                if !self.wake_pending && !self.wake_cancel {
                    return self.failure.take().map_or(Ok(()), Err);
                }
                if self.wake_pending && !self.wake_cancel {
                    cancel(&mut self.ring, WAKE, CANCEL_WAKE);
                    self.wake_cancel = true;
                }
            } else if !self.wake_pending {
                push(
                    &mut self.ring,
                    opcode::PollAdd::new(
                        types::Fd(self.control.event.as_raw_fd()),
                        libc::POLLIN as u32,
                    )
                    .build(),
                    WAKE,
                );
                self.wake_pending = true;
            }
            match self.ring.submit_and_wait(1) {
                Ok(_) => {}
                Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
                Err(_) => std::process::abort(),
            }
            completions.extend(
                self.ring
                    .completion()
                    .map(|cqe| (cqe.user_data(), cqe.result())),
            );
            for (id, result) in completions.drain(..) {
                match id {
                    ACCEPT => self.on_accept(result),
                    CANCEL_ACCEPT => self.accept_cancel = false,
                    WAKE => {
                        self.wake_pending = false;
                        if result >= 0 {
                            self.clear_notification();
                            // The next loop polls every connection. Wakes racing
                            // with the drain either join that pass or signal again.
                            self.control.notified.swap(false, Ordering::AcqRel);
                        } else if result != -libc::ECANCELED {
                            std::process::abort();
                        }
                    }
                    CANCEL_WAKE => self.wake_cancel = false,
                    id => {
                        let slot = ((id - FIRST_CONNECTION) / OPERATIONS) as usize;
                        let operation = (id - FIRST_CONNECTION) % OPERATIONS;
                        self.connections[slot]
                            .as_mut()
                            .expect("live kernel operation")
                            .complete(operation, result);
                    }
                }
            }
        }
    }

    fn on_accept(&mut self, result: i32) {
        self.accept_pending = false;
        if result < 0 {
            if self.control.mode.load(Ordering::Acquire) == OPEN
                && !matches!(-result, libc::EINTR | libc::ECONNABORTED)
            {
                self.failure = Some(io::Error::from_raw_os_error(-result));
                self.control.advance(STOP);
            }
            return;
        }
        // SAFETY: The successful Accept CQE returned a new, unowned descriptor.
        let fd = unsafe { OwnedFd::from_raw_fd(result) };
        if self.control.mode.load(Ordering::Acquire) != OPEN {
            return;
        }
        let slot = self
            .connections
            .iter_mut()
            .find(|slot| slot.is_none())
            .expect("connection capacity reserved before accept");
        let (app, io) = tokio::io::duplex(CHUNK);
        let (closed, notification) = oneshot::channel();
        if self
            .accepted
            .try_send(RingStreamConnection {
                io: app,
                closed: notification,
            })
            .is_ok()
        {
            *slot = Some(Connection::new(fd, io, closed));
        }
    }

    fn clear_notification(&self) {
        // Consume only the eventfd counter. A subsequent notification re-arms POLLIN.
        let mut signal = [0u8; 8];
        loop {
            // SAFETY: The eventfd and its writable eight-byte output live through the call.
            if unsafe {
                libc::read(
                    self.control.event.as_raw_fd(),
                    signal.as_mut_ptr().cast(),
                    signal.len(),
                )
            } >= 0
            {
                return;
            }
            match io::Error::last_os_error().raw_os_error() {
                Some(libc::EINTR) => continue,
                Some(libc::EAGAIN) => return,
                _ => std::process::abort(),
            }
        }
    }
}

struct Transfer {
    // The Vec allocation is never resized and its contents are not borrowed during I/O.
    buffer: Vec<u8>,
    start: usize,
    end: usize,
    pending: bool,
    cancelling: bool,
}

impl Transfer {
    fn new() -> Self {
        Self {
            buffer: vec![0; CHUNK],
            start: 0,
            end: 0,
            pending: false,
            cancelling: false,
        }
    }

    fn cancel(&mut self, ring: &mut IoUring, operation: u64, id: u64) {
        if self.pending && !self.cancelling {
            cancel(ring, operation, id);
            self.cancelling = true;
        }
    }

    fn idle(&self) -> bool {
        !self.pending && !self.cancelling
    }
}

struct Connection {
    fd: OwnedFd,
    io: DuplexStream,
    _closed: oneshot::Sender<()>,
    recv: Transfer,
    send: Transfer,
    input_closed: bool,
    output_closed: bool,
    send_timer: bool,
    closing: bool,
}

impl Connection {
    fn new(fd: OwnedFd, io: DuplexStream, closed: oneshot::Sender<()>) -> Self {
        Self {
            fd,
            io,
            _closed: closed,
            recv: Transfer::new(),
            send: Transfer::new(),
            input_closed: false,
            output_closed: false,
            send_timer: false,
            closing: false,
        }
    }

    fn poll(
        &mut self,
        ring: &mut IoUring,
        id: u64,
        force: bool,
        timeout: &types::Timespec,
        cx: &mut Context<'_>,
    ) -> bool {
        self.closing |= force;
        if !self.closing {
            self.pump_output(ring, id, timeout, cx);
            self.closing |= self.output_closed && self.send.start == self.send.end;
            if !self.closing {
                self.pump_input(ring, id, cx);
            }
        }
        if self.closing {
            self.recv.cancel(ring, id + RECV, id + CANCEL_RECV);
            self.send.cancel(ring, id + SEND, id + CANCEL_SEND);
            return self.recv.idle() && self.send.idle() && !self.send_timer;
        }
        false
    }

    fn pump_input(&mut self, ring: &mut IoUring, id: u64, cx: &mut Context<'_>) {
        if self.recv.pending || self.input_closed {
            return;
        }
        if self.recv.start < self.recv.end {
            match Pin::new(&mut self.io)
                .poll_write(cx, &self.recv.buffer[self.recv.start..self.recv.end])
            {
                Poll::Pending => return,
                Poll::Ready(Ok(n)) if n > 0 => {
                    self.recv.start += n;
                    if self.recv.start < self.recv.end {
                        // Arm the duplex waker if the partial write filled the buffer.
                        cx.waker().wake_by_ref();
                        return;
                    }
                }
                Poll::Ready(_) => {
                    // The HTTP side may already have produced a final response.
                    self.input_closed = true;
                    return;
                }
            }
        }
        push(
            ring,
            opcode::Recv::new(
                types::Fd(self.fd.as_raw_fd()),
                self.recv.buffer.as_mut_ptr(),
                CHUNK as u32,
            )
            .build(),
            id + RECV,
        );
        self.recv.pending = true;
    }

    fn pump_output(
        &mut self,
        ring: &mut IoUring,
        id: u64,
        timeout: &types::Timespec,
        cx: &mut Context<'_>,
    ) {
        if self.send.pending || self.send_timer || self.output_closed {
            return;
        }
        if self.send.start == self.send.end {
            let mut buffer = ReadBuf::new(&mut self.send.buffer);
            match Pin::new(&mut self.io).poll_read(cx, &mut buffer) {
                Poll::Pending => return,
                Poll::Ready(Ok(())) if !buffer.filled().is_empty() => {
                    self.send.start = 0;
                    self.send.end = buffer.filled().len();
                }
                Poll::Ready(_) => {
                    self.output_closed = true;
                    return;
                }
            }
        }
        push(
            ring,
            opcode::Send::new(
                types::Fd(self.fd.as_raw_fd()),
                self.send.buffer[self.send.start..self.send.end].as_ptr(),
                (self.send.end - self.send.start) as u32,
            )
            .flags(libc::MSG_NOSIGNAL)
            .build()
            .flags(squeue::Flags::IO_LINK),
            id + SEND,
        );
        push(
            ring,
            opcode::LinkTimeout::new(timeout).build(),
            id + SEND_TIMER,
        );
        self.send.pending = true;
        self.send_timer = true;
    }

    fn complete(&mut self, operation: u64, result: i32) {
        match operation {
            RECV => {
                self.recv.pending = false;
                match result {
                    1.. => {
                        self.recv.start = 0;
                        self.recv.end = result as usize;
                    }
                    0 => {
                        self.input_closed = true;
                        // Buffered input remains readable by HTTP before the EOF.
                        let mut cx = Context::from_waker(Waker::noop());
                        let _ = Pin::new(&mut self.io).poll_shutdown(&mut cx);
                    }
                    _ => self.closing = true,
                }
            }
            SEND => {
                self.send.pending = false;
                if result > 0 {
                    self.send.start += result as usize;
                } else {
                    self.closing = true;
                }
            }
            SEND_TIMER => self.send_timer = false,
            CANCEL_RECV => self.recv.cancelling = false,
            CANCEL_SEND => self.send.cancelling = false,
            _ => unreachable!(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    #[tokio::test]
    async fn unix_listener_transfers_bytes_and_drains() {
        let mut directory = std::env::temp_dir();
        directory.push(format!(
            "oxcrawl-uds-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir(&directory).unwrap();
        let path = directory.join("rpc");
        let result = unix_round_trip(&path).await;
        std::fs::remove_dir_all(&directory).unwrap();
        result.unwrap();
    }

    async fn unix_round_trip(path: &Path) -> io::Result<()> {
        let mut ingress = RingStreamIngress::start_unix(path)?;
        let transfer = async {
            let mut client = tokio::net::UnixStream::connect(path).await?;
            client.write_all(b"request").await?;
            let mut server = ingress.accept().await.expect("Unix connection").io;
            let mut request = [0; 7];
            server.read_exact(&mut request).await?;
            assert_eq!(&request, b"request");
            server.write_all(b"response").await?;
            let mut response = [0; 8];
            client.read_exact(&mut response).await?;
            assert_eq!(&response, b"response");
            Ok::<_, io::Error>(())
        };
        let result = tokio::time::timeout(Duration::from_secs(5), transfer).await;
        ingress.stop_accepting();
        ingress.cancel();
        ingress.join().await?;
        result.expect("Unix ring round trip timed out")
    }
}
