//! Probe the ring inside the task's security boundary; uname alone is insufficient.
use io_uring::{IoUring, Probe, opcode};
use serde::Serialize;
use std::io;

#[derive(Clone, Debug, Serialize)]
pub struct RingCapabilities {
    pub backend: &'static str,
    pub sqpoll: bool,
    pub connect: bool,
    pub send: bool,
    pub recv: bool,
    pub read: bool,
    pub timeout: bool,
    pub cancel: bool,
    pub provide_buffers: bool,
    pub send_zc: bool,
}

impl RingCapabilities {
    pub fn probe(ring: &IoUring) -> io::Result<Self> {
        let mut probe = Probe::new();
        ring.submitter().register_probe(&mut probe)?;
        let report = Self {
            backend: "io_uring",
            sqpoll: ring.params().is_setup_sqpoll(),
            connect: probe.is_supported(opcode::Connect::CODE),
            send: probe.is_supported(opcode::Send::CODE),
            recv: probe.is_supported(opcode::Recv::CODE),
            read: probe.is_supported(opcode::Read::CODE),
            timeout: probe.is_supported(opcode::Timeout::CODE),
            cancel: probe.is_supported(opcode::AsyncCancel::CODE),
            provide_buffers: probe.is_supported(opcode::ProvideBuffers::CODE),
            send_zc: probe.is_supported(opcode::SendZc::CODE),
        };
        if !(report.connect
            && report.send
            && report.recv
            && report.read
            && report.timeout
            && report.cancel)
        {
            return Err(io::Error::new(
                io::ErrorKind::Unsupported,
                format!("missing required io_uring opcodes: {report:?}"),
            ));
        }
        Ok(report)
    }
}

/// Opens a throwaway ring and checks the opcodes a local crawler needs.
///
/// `oxcrawl-local` uses this before it starts the fetch engine. A failure here
/// is a ring problem. The regional worker does not treat it as a reason to
/// change backends.
pub fn ring_available() -> io::Result<()> {
    let ring = IoUring::builder().setup_no_sqarray().build(32)?;
    RingCapabilities::probe(&ring).map(|_| ())
}
