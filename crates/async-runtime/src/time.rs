//! Timers for the process orchestration runtime.
//!
//! Compio's native timers are `!Send`. Orchestration code crosses `async_trait`
//! boundaries that require `Send`, so the default (compio) feature path creates
//! Tokio timer futures while the excluded-client island handle is entered. The
//! resulting futures stay `Send` and can be polled from the process runtime.

use std::{
    future::Future,
    time::{Duration, Instant as StdInstant},
};

pub use std::time::Instant;
pub use tokio::time::error::Elapsed;

/// Interval miss behavior matching the previous Tokio usage.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MissedTickBehavior {
    Burst,
    Delay,
    Skip,
}

pub struct Interval {
    period: Duration,
    next: StdInstant,
    missed: MissedTickBehavior,
}

impl Interval {
    pub fn set_missed_tick_behavior(&mut self, behavior: MissedTickBehavior) {
        self.missed = behavior;
    }

    pub async fn tick(&mut self) -> StdInstant {
        let now = StdInstant::now();
        if now < self.next {
            sleep_until(self.next).await;
        } else {
            match self.missed {
                MissedTickBehavior::Burst => {}
                MissedTickBehavior::Delay => {
                    self.next = now;
                }
                MissedTickBehavior::Skip => {
                    let period_ns = self.period.as_nanos().max(1);
                    let periods = u32::try_from((now - self.next).as_nanos() / period_ns)
                        .unwrap_or(u32::MAX)
                        + 1;
                    self.next += self.period.saturating_mul(periods);
                    if self.next > now {
                        sleep_until(self.next).await;
                    }
                    let fired = self.next;
                    self.next += self.period;
                    return fired;
                }
            }
        }
        let fired = StdInstant::now();
        self.next = fired + self.period;
        fired
    }
}

pub fn interval(period: Duration) -> Interval {
    interval_at(StdInstant::now(), period)
}

pub fn interval_at(start: StdInstant, period: Duration) -> Interval {
    Interval {
        period,
        next: start,
        missed: MissedTickBehavior::Burst,
    }
}

#[cfg(feature = "compio-runtime")]
fn enter_sleep(duration: Duration) -> tokio::time::Sleep {
    // Always create timers on the island so they stay aligned with wall-clock
    // `Instant` used across orchestration. Do not bind to a paused test runtime.
    crate::island::with_entered(|| tokio::time::sleep(duration))
}

#[cfg(feature = "compio-runtime")]
fn enter_sleep_until(deadline: StdInstant) -> tokio::time::Sleep {
    crate::island::with_entered(|| {
        tokio::time::sleep_until(tokio::time::Instant::from_std(deadline))
    })
}

#[cfg(feature = "compio-runtime")]
pub async fn sleep(duration: Duration) {
    enter_sleep(duration).await;
}

#[cfg(all(not(feature = "compio-runtime"), feature = "tokio-runtime"))]
pub async fn sleep(duration: Duration) {
    tokio::time::sleep(duration).await;
}

#[cfg(feature = "compio-runtime")]
pub async fn sleep_until(deadline: StdInstant) {
    enter_sleep_until(deadline).await;
}

#[cfg(all(not(feature = "compio-runtime"), feature = "tokio-runtime"))]
pub async fn sleep_until(deadline: StdInstant) {
    tokio::time::sleep_until(tokio::time::Instant::from_std(deadline)).await;
}

#[cfg(feature = "compio-runtime")]
pub async fn timeout<F: Future>(duration: Duration, future: F) -> Result<F::Output, Elapsed> {
    let timed = crate::island::with_entered(|| tokio::time::timeout(duration, future));
    timed.await
}

#[cfg(all(not(feature = "compio-runtime"), feature = "tokio-runtime"))]
pub async fn timeout<F: Future>(duration: Duration, future: F) -> Result<F::Output, Elapsed> {
    tokio::time::timeout(duration, future).await
}

#[cfg(feature = "compio-runtime")]
pub async fn timeout_at<F: Future>(deadline: StdInstant, future: F) -> Result<F::Output, Elapsed> {
    let timed = crate::island::with_entered(|| {
        tokio::time::timeout_at(tokio::time::Instant::from_std(deadline), future)
    });
    timed.await
}

#[cfg(all(not(feature = "compio-runtime"), feature = "tokio-runtime"))]
pub async fn timeout_at<F: Future>(deadline: StdInstant, future: F) -> Result<F::Output, Elapsed> {
    tokio::time::timeout_at(tokio::time::Instant::from_std(deadline), future).await
}
