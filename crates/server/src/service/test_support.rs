//! Shared storage doubles for service tests.

use async_trait::async_trait;
use crawl4rs_control::{BlobStore, ControlError};
use std::collections::HashMap;
use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

#[derive(Default)]
pub(crate) struct DelayedBlobs {
    pub(super) objects: Mutex<HashMap<String, Vec<u8>>>,
    pub(super) completed: AtomicUsize,
    pub(super) reads: AtomicUsize,
    pub(super) deletes: AtomicUsize,
    pub(super) fail_first_read: bool,
    pub(super) fail_first_delete: bool,
    pub(super) fail: bool,
}

#[async_trait]
impl BlobStore for DelayedBlobs {
    async fn put(&self, key: &str, bytes: &[u8]) -> Result<(), ControlError> {
        tokio::time::sleep(Duration::from_millis(100)).await;
        self.completed.fetch_add(1, Ordering::Relaxed);
        if self.fail && bytes == b"fail" {
            return Err(ControlError::msg("injected object failure"));
        }
        self.objects
            .lock()
            .unwrap()
            .insert(key.into(), bytes.to_vec());
        Ok(())
    }

    async fn get(&self, key: &str) -> Result<Option<Vec<u8>>, ControlError> {
        let previous = self.reads.fetch_add(1, Ordering::Relaxed);
        tokio::time::sleep(Duration::from_millis(100)).await;
        if self.fail_first_read && previous == 0 {
            return Err(ControlError::msg("injected retryable object read failure"));
        }
        Ok(self.objects.lock().unwrap().get(key).cloned())
    }

    async fn delete(&self, key: &str) -> Result<(), ControlError> {
        if self.fail_first_delete && self.deletes.fetch_add(1, Ordering::Relaxed) == 0 {
            return Err(ControlError::msg("injected object deletion failure"));
        }
        self.objects.lock().unwrap().remove(key);
        Ok(())
    }
}
