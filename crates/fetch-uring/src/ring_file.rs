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
    // OpenAt returned a new descriptor after successful completion.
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
