//! Positioned file I/O. Borrowed buffers stay alive until the CQE is drained.
use crate::ingress::operation;
use io_uring::{IoUring, opcode, types};
use std::{
    ffi::CStr,
    io,
    os::fd::{AsRawFd, BorrowedFd, FromRawFd, OwnedFd},
};

pub(crate) fn open_at(
    ring: &mut IoUring,
    directory: BorrowedFd<'_>,
    name: &CStr,
    flags: i32,
    mode: u32,
) -> io::Result<OwnedFd> {
    let fd = operation(
        ring,
        opcode::OpenAt::new(types::Fd(directory.as_raw_fd()), name.as_ptr())
            .flags(flags | libc::O_CLOEXEC)
            .mode(mode)
            .build(),
    )?;
    // SAFETY: OpenAt returned a new descriptor after successful completion.
    Ok(unsafe { OwnedFd::from_raw_fd(fd) })
}

fn read_at(
    ring: &mut IoUring,
    file: BorrowedFd<'_>,
    output: &mut [u8],
    offset: u64,
) -> io::Result<usize> {
    let length = u32::try_from(output.len()).map_err(io::Error::other)?;
    operation(
        ring,
        opcode::Read::new(types::Fd(file.as_raw_fd()), output.as_mut_ptr(), length)
            .offset(offset)
            .build(),
    )
    .map(|count| count as usize)
}

fn write_at(
    ring: &mut IoUring,
    file: BorrowedFd<'_>,
    bytes: &[u8],
    offset: u64,
) -> io::Result<usize> {
    let length = u32::try_from(bytes.len()).map_err(io::Error::other)?;
    operation(
        ring,
        opcode::Write::new(types::Fd(file.as_raw_fd()), bytes.as_ptr(), length)
            .offset(offset)
            .build(),
    )
    .map(|count| count as usize)
}

pub(crate) fn sync_data(ring: &mut IoUring, file: BorrowedFd<'_>) -> io::Result<()> {
    operation(
        ring,
        opcode::Fsync::new(types::Fd(file.as_raw_fd()))
            .flags(types::FsyncFlags::DATASYNC)
            .build(),
    )
    .map(drop)
}

/// Fill a caller-owned buffer from a file offset, returning the number of bytes
/// obtained before EOF. File I/O can complete short before reaching EOF.
pub(crate) fn read_up_to_at(
    ring: &mut IoUring,
    file: BorrowedFd<'_>,
    output: &mut [u8],
    offset: u64,
) -> io::Result<usize> {
    let mut filled = 0;
    while filled < output.len() {
        let position = offset
            .checked_add(filled as u64)
            .ok_or(io::ErrorKind::InvalidInput)?;
        let count = read_at(ring, file, &mut output[filled..], position)?;
        if count == 0 {
            break;
        }
        filled += count;
    }
    Ok(filled)
}

/// Write the complete slice at the specified offset, without sharing a cursor.
pub(crate) fn write_all_at(
    ring: &mut IoUring,
    file: BorrowedFd<'_>,
    input: &[u8],
    offset: u64,
) -> io::Result<()> {
    let mut written = 0;
    while written < input.len() {
        let position = offset
            .checked_add(written as u64)
            .ok_or(io::ErrorKind::InvalidInput)?;
        let count = write_at(ring, file, &input[written..], position)?;
        if count == 0 {
            return Err(io::ErrorKind::WriteZero.into());
        }
        written += count;
    }
    Ok(())
}

/// Read a systemd-provided credential at startup, with a fixed size limit.
pub fn read_credential_token(path: &std::path::Path) -> io::Result<[u8; 64]> {
    use std::os::fd::AsFd;
    use std::os::unix::ffi::OsStrExt;
    let invalid = || io::Error::new(io::ErrorKind::InvalidData, "invalid credential token");
    let path = std::ffi::CString::new(path.as_os_str().as_bytes()).map_err(|_| invalid())?;
    let mut ring =
        crate::browser_startup::startup_ring(&[opcode::OpenAt::CODE, opcode::Read::CODE])?;
    let fd = operation(
        &mut ring,
        opcode::OpenAt::new(types::Fd(libc::AT_FDCWD), path.as_ptr())
            .flags(libc::O_RDONLY | libc::O_CLOEXEC | libc::O_NOFOLLOW | libc::O_NONBLOCK)
            .build(),
    )?;
    // SAFETY: OpenAt returned a new descriptor after successful completion.
    let file = unsafe { OwnedFd::from_raw_fd(fd) };
    let mut bytes = [0u8; 65];
    let count = read_up_to_at(&mut ring, file.as_fd(), &mut bytes, 0)?;
    if count != 64
        || !bytes[..64]
            .iter()
            .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
    {
        return Err(invalid());
    }
    bytes[..64].try_into().map_err(|_| invalid())
}
