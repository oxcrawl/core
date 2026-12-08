//! Bounded local object storage. Each request owns its buffers through completion.
use crate::browser_startup::{open_or_create_directory, run_ring, startup_ring};
use crate::ingress::operation;
use crate::ring_file::{open_at, read_up_to_at, sync_data, write_all_at};
use crawl4rs_core::MAX_STORED_OBJECT_BYTES;
use io_uring::{IoUring, opcode, types};
use std::{
    ffi::{CStr, CString},
    io,
    os::fd::{AsFd, AsRawFd, BorrowedFd, OwnedFd},
    path::Path,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
};
use crawl4rs_async::sync::{Semaphore, SemaphorePermit};

const CHUNK: usize = 64 * 1024;
const OPCODES: &[u8] = &[
    opcode::MkDirAt::CODE,
    opcode::OpenAt::CODE,
    opcode::Read::CODE,
    opcode::Write::CODE,
    opcode::Fsync::CODE,
    opcode::RenameAt::CODE,
    opcode::UnlinkAt::CODE,
    opcode::Statx::CODE,
];
static WAITING_SLOTS: Semaphore = Semaphore::const_new(64);
static FILE_SLOTS: Semaphore = Semaphore::const_new(8);
static TEMP_SEQUENCE: AtomicU64 = AtomicU64::new(0);

pub struct RingLocalObjects {
    directory: Arc<OwnedFd>,
}

impl RingLocalObjects {
    pub fn open(path: &Path) -> io::Result<Self> {
        let mut ring = startup_ring(OPCODES)?;
        let directory = Arc::new(open_or_create_directory(&mut ring, path)?);
        Ok(Self { directory })
    }

    pub async fn put(&self, key: &str, bytes: &[u8]) -> io::Result<()> {
        if bytes.len() > MAX_STORED_OBJECT_BYTES {
            return Err(too_large());
        }
        let name = object_key(key)?;
        let permit = admit().await?;
        let bytes = bytes.to_vec();
        let directory = Arc::clone(&self.directory);
        run_ring(permit, OPCODES, "object-ring", move |ring| {
            replace(ring, directory.as_fd(), &name, &bytes)
        })
        .await
    }

    pub async fn get(&self, key: &str) -> io::Result<Option<Vec<u8>>> {
        let name = object_key(key)?;
        let directory = Arc::clone(&self.directory);
        run_ring(admit().await?, OPCODES, "object-ring", move |ring| {
            let file = match open_at(
                ring,
                directory.as_fd(),
                &name,
                libc::O_RDONLY | libc::O_NONBLOCK | libc::O_NOFOLLOW,
                0,
            ) {
                Ok(file) => file,
                Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
                Err(error) => return Err(error),
            };
            read_object(ring, &file).map(Some)
        })
        .await
    }

    pub async fn delete(&self, key: &str) -> io::Result<()> {
        let name = object_key(key)?;
        let directory = Arc::clone(&self.directory);
        run_ring(admit().await?, OPCODES, "object-ring", move |ring| {
            unlink(ring, types::Fd(directory.as_raw_fd()), &name)
        })
        .await
    }
}

async fn admit() -> io::Result<SemaphorePermit<'static>> {
    let _waiting = WAITING_SLOTS.try_acquire().map_err(|_| {
        io::Error::new(
            io::ErrorKind::WouldBlock,
            "local object I/O queue at capacity",
        )
    })?;
    FILE_SLOTS.acquire().await.map_err(io::Error::other)
}

fn object_key(key: &str) -> io::Result<CString> {
    if key.is_empty() || key == "." || key.contains("..") || key.contains(['/', '\\']) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "invalid object key",
        ));
    }
    CString::new(key).map_err(|error| io::Error::new(io::ErrorKind::InvalidInput, error))
}

fn too_large() -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidData,
        "local object exceeds 64 MiB limit",
    )
}

fn unlink(ring: &mut IoUring, directory: types::Fd, name: &CStr) -> io::Result<()> {
    match operation(
        ring,
        opcode::UnlinkAt::new(directory, name.as_ptr()).build(),
    ) {
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        result => result.map(drop),
    }
}

fn read_object(ring: &mut IoUring, file: &OwnedFd) -> io::Result<Vec<u8>> {
    let fd = types::Fd(file.as_raw_fd());
    let mut stat = std::mem::MaybeUninit::<libc::statx>::zeroed();
    operation(
        ring,
        opcode::Statx::new(fd, c"".as_ptr(), stat.as_mut_ptr().cast())
            .flags(libc::AT_EMPTY_PATH)
            .mask(libc::STATX_TYPE | libc::STATX_SIZE)
            .build(),
    )?;
    // SAFETY: The successful Statx CQE guarantees the kernel initialized stat.
    let stat = unsafe { stat.assume_init() };
    if stat.stx_mode & libc::S_IFMT as u16 != libc::S_IFREG as u16 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "local object is not a regular file",
        ));
    }
    if stat.stx_size > MAX_STORED_OBJECT_BYTES as u64 {
        return Err(too_large());
    }
    let mut output = Vec::with_capacity(stat.stx_size as usize);
    let mut buffer = vec![0; CHUNK];
    loop {
        let size = CHUNK.min(MAX_STORED_OBJECT_BYTES + 1 - output.len());
        let count = read_up_to_at(ring, file.as_fd(), &mut buffer[..size], output.len() as u64)?;
        if count == 0 {
            return Ok(output);
        }
        if count > MAX_STORED_OBJECT_BYTES - output.len() {
            return Err(too_large());
        }
        output.extend_from_slice(&buffer[..count]);
    }
}

fn replace(
    ring: &mut IoUring,
    directory: BorrowedFd<'_>,
    name: &CStr,
    bytes: &[u8],
) -> io::Result<()> {
    let dir = types::Fd(directory.as_raw_fd());
    for _ in 0..8 {
        let sequence = TEMP_SEQUENCE.fetch_add(1, Ordering::Relaxed);
        // Object keys cannot contain "..", so interrupted writes never shadow a key.
        let temporary = CString::new(format!("..ring-{}-{sequence}", std::process::id())).unwrap();
        let file = match open_at(
            ring,
            directory,
            &temporary,
            libc::O_WRONLY | libc::O_CREAT | libc::O_EXCL,
            0o666,
        ) {
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => continue,
            result => result?,
        };
        let result = write_object(ring, &file, bytes)
            .and_then(|()| sync_data(ring, file.as_fd()))
            .and_then(|()| {
                operation(
                    ring,
                    opcode::RenameAt::new(dir, temporary.as_ptr(), dir, name.as_ptr()).build(),
                )
                .map(drop)
            });
        if result.is_err() {
            let _ = unlink(ring, dir, &temporary);
        }
        return result;
    }
    Err(io::Error::new(
        io::ErrorKind::AlreadyExists,
        "could not reserve a temporary object",
    ))
}

fn write_object(ring: &mut IoUring, file: &OwnedFd, bytes: &[u8]) -> io::Result<()> {
    for (index, chunk) in bytes.chunks(CHUNK).enumerate() {
        write_all_at(ring, file.as_fd(), chunk, (index * CHUNK) as u64)?;
    }
    Ok(())
}
