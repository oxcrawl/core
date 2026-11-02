//! Overlapped page fetches. The caller keeps per-flight metadata in a parallel vec.

use std::future::Future;
use std::pin::Pin;
use std::task::Poll;
use tokio::task::JoinHandle;

/// Wait until one handle finishes. The handle is removed; the returned index is
/// the slot the caller should `swap_remove` in any parallel metadata vec.
pub async fn wait_first<T: Send + 'static>(
    handles: &mut Vec<JoinHandle<T>>,
) -> (usize, Result<T, tokio::task::JoinError>) {
    std::future::poll_fn(|cx| {
        let mut index = 0;
        while index < handles.len() {
            match Pin::new(&mut handles[index]).poll(cx) {
                Poll::Ready(result) => {
                    handles.swap_remove(index);
                    return Poll::Ready((index, result));
                }
                Poll::Pending => index += 1,
            }
        }
        Poll::Pending
    })
    .await
}
