//! Compare scalar scans, SIMD scans, gzip, and localhost fetch engines.
//! `CRAWL4RS_SQPOLL=1` turns on the submission-queue poller for a second uring run.
//!
//! The runs live in the harness module. This file only starts them.

mod harness;
mod tokio_baseline;

#[compio::main]
async fn main() {
    harness::run().await;
}
