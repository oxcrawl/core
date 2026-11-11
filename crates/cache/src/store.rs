use async_trait::async_trait;
use crawl4rs_core::{CacheStore, CachedPage, CrawlResult};
use io_uring::{IoUring, opcode, types};
use rusqlite::{Connection, params};
use std::io::{self, Write};
use std::os::fd::AsRawFd;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use xxhash_rust::xxh3::xxh3_64;

pub struct SqliteCache {
    conn: Arc<Mutex<Connection>>,
    dir: PathBuf,
}

impl SqliteCache {
    pub fn open(dir: impl Into<PathBuf>) -> io::Result<Self> {
        let dir = dir.into();
        std::fs::create_dir_all(dir.join("bodies"))?;
        let conn = Connection::open(dir.join("cache.sqlite")).map_err(io::Error::other)?;
        conn.execute_batch(
            "CREATE TABLE IF NOT EXISTS pages (
                url TEXT PRIMARY KEY,
                etag TEXT,
                last_modified TEXT,
                head_fingerprint INTEGER NOT NULL,
                body_path TEXT NOT NULL,
                result_json TEXT NOT NULL,
                fetched_at INTEGER NOT NULL
            );",
        )
        .map_err(io::Error::other)?;
        conn.pragma_update(None, "journal_mode", "WAL")
            .map_err(io::Error::other)?;
        conn.pragma_update(None, "synchronous", "NORMAL")
            .map_err(io::Error::other)?;
        Ok(Self {
            conn: Arc::new(Mutex::new(conn)),
            dir,
        })
    }

    fn body_path(&self, url: &str) -> PathBuf {
        self.dir
            .join("bodies")
            .join(format!("{:016x}.bin", xxh3_64(url.as_bytes())))
    }
}

#[async_trait]
impl CacheStore for SqliteCache {
    async fn lookup(&self, url: &str) -> Option<CachedPage> {
        let conn = Arc::clone(&self.conn);
        let url = url.to_string();
        tokio::task::spawn_blocking(move || lookup_sync(&conn, &url))
            .await
            .ok()
            .flatten()
    }

    async fn remove(&self, url: &str) {
        let conn = Arc::clone(&self.conn);
        let path = self.body_path(url);
        let url = url.to_string();
        let _ = tokio::task::spawn_blocking(move || {
            if let Ok(conn) = conn.lock() {
                let _ = conn.execute("DELETE FROM pages WHERE url=?1", params![url]);
            }
            let _ = std::fs::remove_file(path);
        })
        .await;
    }
    async fn store(&self, page: &CrawlResult) {
        if page
            .policy
            .as_ref()
            .is_none_or(|p| !p.allowed || p.saving_mode != crawl4rs_core::SavingMode::Full)
        {
            return;
        }
        let conn = Arc::clone(&self.conn);
        let path = self.body_path(&page.url);
        let mut meta = page.clone();
        let html = std::mem::take(&mut meta.html);
        let _ = tokio::task::spawn_blocking(move || store_sync(&conn, &path, &html, &meta)).await;
    }

    async fn touch(
        &self,
        url: &str,
        etag: Option<String>,
        last_modified: Option<String>,
        fingerprint: u64,
    ) {
        let conn = Arc::clone(&self.conn);
        let url = url.to_string();
        let _ = tokio::task::spawn_blocking(move || {
            let Ok(conn) = conn.lock() else { return };
            let _ = conn.execute(
                "UPDATE pages SET etag=?2, last_modified=?3, head_fingerprint=?4, fetched_at=?5 WHERE url=?1",
                params![url, etag, last_modified, fingerprint as i64, now_secs()],
            );
        })
        .await;
    }
}

fn lookup_sync(conn: &Mutex<Connection>, url: &str) -> Option<CachedPage> {
    let conn = conn.lock().ok()?;
    let mut stmt = conn
        .prepare("SELECT etag, last_modified, head_fingerprint, body_path, result_json, fetched_at FROM pages WHERE url = ?1")
        .ok()?;
    let mut rows = stmt
        .query_map(params![url], |row| {
            Ok((
                row.get::<_, Option<String>>(0)?,
                row.get::<_, Option<String>>(1)?,
                row.get::<_, i64>(2)?,
                row.get::<_, String>(3)?,
                row.get::<_, String>(4)?,
                row.get::<_, i64>(5)?,
            ))
        })
        .ok()?;
    let (etag, last_modified, fingerprint, body_path, json, fetched_at) = rows.next()?.ok()?;
    let mut result: CrawlResult = serde_json::from_str(&json).ok()?;
    if result.html.is_empty() {
        if let Ok(bytes) = std::fs::read(&body_path) {
            result.html = String::from_utf8_lossy(&bytes).into_owned();
        }
    }
    Some(CachedPage {
        result,
        etag,
        last_modified,
        head_fingerprint: fingerprint as u64,
        fetched_at,
    })
}

fn store_sync(conn: &Mutex<Connection>, path: &Path, html: &str, meta: &CrawlResult) {
    let bytes = html.as_bytes();
    if splice_to_file(path, bytes).is_err() && write_uring(path, bytes).is_err() {
        let _ = std::fs::write(path, bytes);
    }
    let Ok(json) = serde_json::to_string(meta) else {
        return;
    };
    let Ok(conn) = conn.lock() else { return };
    let _ = conn.execute(
        "INSERT INTO pages (url, etag, last_modified, head_fingerprint, body_path, result_json, fetched_at)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)
         ON CONFLICT(url) DO UPDATE SET
            etag=excluded.etag,
            last_modified=excluded.last_modified,
            head_fingerprint=excluded.head_fingerprint,
            body_path=excluded.body_path,
            result_json=excluded.result_json,
            fetched_at=excluded.fetched_at",
        params![
            meta.url,
            meta.etag,
            meta.last_modified,
            meta.head_fingerprint as i64,
            path.to_string_lossy().to_string(),
            json,
            now_secs()
        ],
    );
}

fn now_secs() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

pub fn write_uring(path: &Path, bytes: &[u8]) -> io::Result<()> {
    if bytes.is_empty() {
        return std::fs::write(path, bytes);
    }
    let file = std::fs::OpenOptions::new()
        .create(true)
        .write(true)
        .truncate(true)
        .open(path)?;
    let fd = file.as_raw_fd();
    let mut ring = IoUring::new(8)?;
    let op = opcode::Write::new(types::Fd(fd), bytes.as_ptr(), bytes.len() as u32)
        .build()
        .user_data(1);
    unsafe {
        ring.submission()
            .push(&op)
            .map_err(|err| io::Error::other(err.to_string()))?;
    }
    ring.submit_and_wait(1)?;
    let cqe = ring
        .completion()
        .next()
        .ok_or_else(|| io::Error::other("missing completion"))?;
    if cqe.result() < 0 {
        return Err(io::Error::from_raw_os_error(-cqe.result()));
    }
    Ok(())
}

pub fn splice_to_file(path: &Path, bytes: &[u8]) -> io::Result<()> {
    if bytes.len() < 4096 {
        return Err(io::Error::other("small body stays on the uring write path"));
    }
    let file = std::fs::OpenOptions::new()
        .create(true)
        .write(true)
        .truncate(true)
        .open(path)?;
    let mut pipes = [0i32; 2];
    if unsafe { libc::pipe(pipes.as_mut_ptr()) } != 0 {
        return Err(io::Error::last_os_error());
    }
    let result = (|| {
        let mut iov = libc::iovec {
            iov_base: bytes.as_ptr() as *mut libc::c_void,
            iov_len: bytes.len(),
        };
        let n = unsafe { libc::vmsplice(pipes[1], &mut iov, 1, libc::SPLICE_F_MORE) };
        if n < 0 {
            return Err(io::Error::last_os_error());
        }
        let mut moved = 0usize;
        while moved < n as usize {
            let rc = unsafe {
                libc::splice(
                    pipes[0],
                    std::ptr::null_mut(),
                    file.as_raw_fd(),
                    std::ptr::null_mut(),
                    (n as usize - moved) as libc::size_t,
                    libc::SPLICE_F_MOVE,
                )
            };
            if rc < 0 {
                return Err(io::Error::last_os_error());
            }
            if rc == 0 {
                break;
            }
            moved += rc as usize;
        }
        Ok(())
    })();
    unsafe {
        libc::close(pipes[0]);
        libc::close(pipes[1]);
    }
    result
}

#[allow(dead_code)]
fn _write_hint(file: &mut impl Write, bytes: &[u8]) -> io::Result<()> {
    file.write_all(bytes)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crawl4rs_core::CrawlResult;

    #[tokio::test]
    async fn roundtrip() {
        let dir = std::env::temp_dir().join(format!("crawl4rs-cache-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let cache = SqliteCache::open(&dir).unwrap();
        let mut page = CrawlResult::failure("https://example.com/a", "");
        page.success = true;
        page.policy = Some(crawl4rs_core::PolicyDecision {
            allowed: true,
            reason: "test publisher policy".into(),
            sources: vec!["https://example.com/robots.txt".into()],
            checked_at: 1,
            purpose: Default::default(),
            saving_mode: Default::default(),
            signals: Default::default(),
        });
        page.html = "<html><head></head><body>cached</body></html>".into();
        page.etag = Some("\"v1\"".into());
        page.head_fingerprint = 42;
        cache.store(&page).await;
        let hit = cache.lookup("https://example.com/a").await.unwrap();
        assert_eq!(hit.etag.as_deref(), Some("\"v1\""));
        assert!(hit.result.html.contains("cached"));
        cache.remove("https://example.com/a").await;
        assert!(cache.lookup("https://example.com/a").await.is_none());
        assert!(!cache.body_path("https://example.com/a").exists());
        page.policy.as_mut().unwrap().saving_mode = crawl4rs_core::SavingMode::Immediate;
        cache.store(&page).await;
        assert!(cache.lookup("https://example.com/a").await.is_none());
        let _ = std::fs::remove_dir_all(&dir);
    }
}
