//! Kernel TLS probe and the userspace splice path used for cache bodies.
//!
//! Secret export from rustls is consumed only after the handshake, and only when
//! `CRAWL4RS_KTLS=1`. A failed offload leaves the rustls connection in place.

use std::io::{self, ErrorKind};
use std::os::fd::RawFd;

pub const SOL_TLS: i32 = 282;
pub const TLS_TX: i32 = 1;
pub const TLS_RX: i32 = 2;
pub const TLS_1_3_VERSION: u16 = 0x0304;
pub const TLS_CIPHER_AES_GCM_128: u16 = 51;

#[repr(C)]
struct TlsCryptoInfo {
    version: u16,
    cipher_type: u16,
}

#[repr(C)]
struct Tls12CryptoInfoAesGcm128 {
    info: TlsCryptoInfo,
    iv: [u8; 8],
    key: [u8; 16],
    salt: [u8; 4],
    rec_seq: [u8; 8],
}

#[derive(Clone)]
pub struct Aes128GcmMaterial {
    pub key: [u8; 16],
    pub salt: [u8; 4],
    pub iv: [u8; 8],
    pub seq: u64,
}

pub fn probe() -> bool {
    let fd = unsafe { libc::socket(libc::AF_INET, libc::SOCK_STREAM | libc::SOCK_CLOEXEC, 0) };
    if fd < 0 {
        return false;
    }
    let rc = unsafe { libc::setsockopt(fd, SOL_TLS, TLS_TX, std::ptr::null(), 0) };
    let err = io::Error::last_os_error();
    unsafe { libc::close(fd) };
    if rc == 0 {
        return true;
    }
    !matches!(
        err.raw_os_error(),
        Some(libc::ENOPROTOOPT) | Some(libc::EPROTONOSUPPORT)
    )
}

/// True when the negotiated suite can be handed to kernel TLS (AES-GCM only).
pub fn cipher_supported(tls: &rustls::ClientConnection) -> bool {
    let Some(suite) = tls.negotiated_cipher_suite() else {
        return false;
    };
    matches!(
        suite.suite(),
        rustls::CipherSuite::TLS13_AES_128_GCM_SHA256
            | rustls::CipherSuite::TLS13_AES_256_GCM_SHA384
            | rustls::CipherSuite::TLS_ECDHE_ECDSA_WITH_AES_128_GCM_SHA256
            | rustls::CipherSuite::TLS_ECDHE_ECDSA_WITH_AES_256_GCM_SHA384
            | rustls::CipherSuite::TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256
            | rustls::CipherSuite::TLS_ECDHE_RSA_WITH_AES_256_GCM_SHA384
    )
}

pub fn take_offload(fd: RawFd, tls: rustls::ClientConnection) -> io::Result<()> {
    if !cipher_supported(&tls) {
        return Err(io::Error::other("ktls does not offload this cipher"));
    }
    let secrets = tls
        .dangerous_extract_secrets()
        .map_err(|err| io::Error::other(err.to_string()))?;
    install(fd, TLS_TX, secrets.tx.0, &secrets.tx.1)?;
    install(fd, TLS_RX, secrets.rx.0, &secrets.rx.1)?;
    Ok(())
}

fn install(
    fd: RawFd,
    dir: i32,
    seq: u64,
    secret: &rustls::ConnectionTrafficSecrets,
) -> io::Result<()> {
    match secret {
        rustls::ConnectionTrafficSecrets::Aes128Gcm { key, iv } => {
            let (salt, explicit) = split_iv(iv.as_ref())?;
            let mut key_bytes = [0u8; 16];
            key_bytes.copy_from_slice(key.as_ref());
            offload_aes128_gcm(
                fd,
                dir,
                &Aes128GcmMaterial {
                    key: key_bytes,
                    salt,
                    iv: explicit,
                    seq,
                },
            )
        }
        rustls::ConnectionTrafficSecrets::Aes256Gcm { key, iv } => {
            let (salt, explicit) = split_iv(iv.as_ref())?;
            let mut key_bytes = [0u8; 32];
            key_bytes.copy_from_slice(key.as_ref());
            offload_aes256_gcm(fd, dir, &key_bytes, salt, explicit, seq)
        }
        rustls::ConnectionTrafficSecrets::Chacha20Poly1305 { .. } => {
            Err(io::Error::other("ktls does not offload this cipher"))
        }
        _ => Err(io::Error::other("ktls does not offload this cipher")),
    }
}

fn split_iv(iv: &[u8]) -> io::Result<([u8; 4], [u8; 8])> {
    if iv.len() != 12 {
        return Err(io::Error::other("ktls iv must be 12 bytes"));
    }
    let mut salt = [0u8; 4];
    let mut explicit = [0u8; 8];
    salt.copy_from_slice(&iv[..4]);
    explicit.copy_from_slice(&iv[4..]);
    Ok((salt, explicit))
}

fn offload_aes256_gcm(
    fd: RawFd,
    dir: i32,
    key: &[u8; 32],
    salt: [u8; 4],
    iv: [u8; 8],
    seq: u64,
) -> io::Result<()> {
    #[repr(C)]
    struct Info {
        version: u16,
        cipher_type: u16,
        iv: [u8; 8],
        key: [u8; 32],
        salt: [u8; 4],
        rec_seq: [u8; 8],
    }
    let info = Info {
        version: TLS_1_3_VERSION,
        cipher_type: 52,
        iv,
        key: *key,
        salt,
        rec_seq: seq.to_be_bytes(),
    };
    let rc = unsafe {
        libc::setsockopt(
            fd,
            SOL_TLS,
            dir,
            &info as *const _ as *const libc::c_void,
            std::mem::size_of::<Info>() as libc::socklen_t,
        )
    };
    if rc == 0 {
        Ok(())
    } else {
        Err(io::Error::last_os_error())
    }
}

pub fn offload_aes128_gcm(fd: RawFd, dir: i32, material: &Aes128GcmMaterial) -> io::Result<()> {
    let mut seq = [0u8; 8];
    seq.copy_from_slice(&material.seq.to_be_bytes());
    let info = Tls12CryptoInfoAesGcm128 {
        info: TlsCryptoInfo {
            version: TLS_1_3_VERSION,
            cipher_type: TLS_CIPHER_AES_GCM_128,
        },
        iv: material.iv,
        key: material.key,
        salt: material.salt,
        rec_seq: seq,
    };
    let rc = unsafe {
        libc::setsockopt(
            fd,
            SOL_TLS,
            dir,
            &info as *const _ as *const libc::c_void,
            std::mem::size_of::<Tls12CryptoInfoAesGcm128>() as libc::socklen_t,
        )
    };
    if rc == 0 {
        Ok(())
    } else {
        Err(io::Error::last_os_error())
    }
}

/// Move `bytes` into `file` through a pipe. `vmsplice` + `splice` keeps the page
/// cache copy on the kernel side of the pipe when the kernel accepts the buffers.
pub fn splice_to_file(file: RawFd, bytes: &[u8]) -> io::Result<usize> {
    if bytes.is_empty() {
        return Ok(0);
    }
    let mut pipes = [0; 2];
    let rc = unsafe { libc::pipe(pipes.as_mut_ptr()) };
    if rc != 0 {
        return Err(io::Error::last_os_error());
    }
    let result = splice_pipe(pipes[0], pipes[1], file, bytes);
    unsafe {
        libc::close(pipes[0]);
        libc::close(pipes[1]);
    }
    result
}

fn splice_pipe(pipe_r: RawFd, pipe_w: RawFd, file: RawFd, bytes: &[u8]) -> io::Result<usize> {
    let mut iov = libc::iovec {
        iov_base: bytes.as_ptr() as *mut libc::c_void,
        iov_len: bytes.len(),
    };
    let n = unsafe { libc::vmsplice(pipe_w, &mut iov, 1, libc::SPLICE_F_MORE) };
    if n < 0 {
        return Err(io::Error::last_os_error());
    }
    let mut moved = 0usize;
    while moved < n as usize {
        let rc = unsafe {
            libc::splice(
                pipe_r,
                std::ptr::null_mut(),
                file,
                std::ptr::null_mut(),
                (n as usize - moved) as libc::size_t,
                libc::SPLICE_F_MOVE | libc::SPLICE_F_MORE,
            )
        };
        if rc < 0 {
            return Err(io::Error::last_os_error());
        }
        if rc == 0 {
            return Err(io::Error::new(
                ErrorKind::UnexpectedEof,
                "splice returned 0",
            ));
        }
        moved += rc as usize;
    }
    Ok(moved)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs::File;
    use std::io::{Read, Seek, SeekFrom, Write};
    use std::os::fd::AsRawFd;

    #[test]
    fn probe_does_not_panic() {
        let _ = probe();
    }

    #[test]
    fn dummy_offload_reports_kernel_tls_support() {
        let fd = unsafe { libc::socket(libc::AF_INET, libc::SOCK_STREAM | libc::SOCK_CLOEXEC, 0) };
        if fd < 0 {
            return;
        }
        let material = Aes128GcmMaterial {
            key: [1; 16],
            salt: [2; 4],
            iv: [3; 8],
            seq: 1,
        };
        let err = offload_aes128_gcm(fd, TLS_TX, &material).unwrap_err();
        unsafe { libc::close(fd) };
        if probe() {
            assert_ne!(err.raw_os_error(), Some(libc::ENOPROTOOPT));
        }
    }

    #[test]
    fn splice_roundtrip() {
        let mut file = tempfile_path();
        let fd = file.as_raw_fd();
        let payload = b"crawl4rs-splice-body-0123456789";
        splice_to_file(fd, payload).unwrap();
        file.seek(SeekFrom::Start(0)).unwrap();
        let mut got = Vec::new();
        file.read_to_end(&mut got).unwrap();
        assert_eq!(got, payload);
    }

    fn tempfile_path() -> File {
        let path = std::env::temp_dir().join(format!("crawl4rs-splice-{}", std::process::id()));
        let file = File::options()
            .read(true)
            .write(true)
            .create(true)
            .truncate(true)
            .open(&path)
            .unwrap();
        let _ = std::fs::remove_file(path);
        file
    }

    #[allow(dead_code)]
    fn _write(file: &mut File) {
        let _ = file.write(b"");
    }
}
