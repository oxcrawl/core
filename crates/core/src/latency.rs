//! Cancellation-aware phase timings; the worker's tracing span supplies page identity.
use std::time::Instant;

pub(crate) struct Phase {
    stage: &'static str,
    started: Instant,
    span: tracing::Span,
    outcome: &'static str,
}

impl Phase {
    pub(crate) fn start(stage: &'static str) -> Self {
        Self {
            stage,
            started: Instant::now(),
            span: tracing::Span::current(),
            outcome: "unfinished",
        }
    }

    pub(crate) fn complete(mut self, success: bool) {
        self.outcome = if success { "succeeded" } else { "failed" };
    }
}

impl Drop for Phase {
    fn drop(&mut self) {
        self.span.in_scope(|| {
            tracing::info!(
                stage = self.stage,
                elapsed_us = self.started.elapsed().as_micros() as u64,
                outcome = self.outcome,
                "page phase latency"
            )
        });
    }
}
