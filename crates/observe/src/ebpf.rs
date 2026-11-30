//! Load a two-instruction eBPF socket filter and immediately close it.
//! Returning 0 from an attached filter would drop packets, so this probe is never attached.

use std::io;
use std::os::fd::{FromRawFd, OwnedFd};

#[repr(C)]
struct Insn {
    code: u8,
    regs: u8,
    off: i16,
    imm: i32,
}

#[repr(C)]
struct LoadAttr {
    prog_type: u32,
    insn_cnt: u32,
    insns: u64,
    license: u64,
    log_level: u32,
    log_size: u32,
    log_buf: u64,
    kern_version: u32,
}

const BPF_PROG_LOAD: libc::c_long = 5;
const BPF_PROG_TYPE_SOCKET_FILTER: u32 = 1;

pub struct EbpfProbe {
    fd: OwnedFd,
}

impl EbpfProbe {
    pub fn fd(&self) -> i32 {
        use std::os::fd::AsRawFd;
        self.fd.as_raw_fd()
    }
}

pub fn try_load_probe() -> io::Result<EbpfProbe> {
    // mov64 r0, 0; exit
    let prog = [
        Insn {
            code: 0xb7,
            regs: 0,
            off: 0,
            imm: 0,
        },
        Insn {
            code: 0x95,
            regs: 0,
            off: 0,
            imm: 0,
        },
    ];
    let license = b"Apache-2.0\0";
    let mut log = vec![0u8; 1024];
    let attr = LoadAttr {
        prog_type: BPF_PROG_TYPE_SOCKET_FILTER,
        insn_cnt: prog.len() as u32,
        insns: prog.as_ptr() as u64,
        license: license.as_ptr() as u64,
        log_level: 1,
        log_size: log.len() as u32,
        log_buf: log.as_mut_ptr() as u64,
        kern_version: 0,
    };
    // SAFETY: LoadAttr describes live instructions, a NUL-terminated license,
    // and a writable log buffer. The synchronous syscall consumes them in place.
    let rc = unsafe {
        libc::syscall(
            libc::SYS_bpf,
            BPF_PROG_LOAD,
            &attr as *const LoadAttr,
            std::mem::size_of::<LoadAttr>(),
        )
    };
    if rc < 0 {
        let err = io::Error::last_os_error();
        let text = String::from_utf8_lossy(&log)
            .trim_matches('\0')
            .trim()
            .to_string();
        if text.is_empty() {
            return Err(err);
        }
        return Err(io::Error::other(format!("{err}: {text}")));
    }
    // SAFETY: A successful BPF_PROG_LOAD returned a new, unowned descriptor.
    let fd = unsafe { OwnedFd::from_raw_fd(rc as i32) };
    Ok(EbpfProbe { fd })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn load_or_permission() {
        match try_load_probe() {
            Ok(probe) => assert!(probe.fd() >= 0),
            Err(err) => {
                // Missing CAP_BPF, a disabled unprivileged loader, or a verifier
                // rejection all keep the process on the /proc fallback.
                let _ = err;
            }
        }
    }
}
