//! The one way asynchronous parts read the time and wait.

use std::future::Future;
use std::pin::pin;
use std::task::Poll;
use std::time::Duration;

/// Tells the time and waits. The engine never reads a clock by itself.
pub trait Clock: Send + Sync {
    /// Milliseconds since 1970. It may jump, also backwards.
    fn now_ms(&self) -> u64;

    /// Ends after `wait`.
    fn sleep(&self, wait: Duration) -> impl Future<Output = ()> + Send;
}

/// Which of two futures ended first.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum First<A, B> {
    Left(A),
    Right(B),
}

/// Runs both until one ends, and drops the other. When both are ready it is the
/// left one.
pub(crate) async fn first<A, B>(
    left: impl Future<Output = A>,
    right: impl Future<Output = B>,
) -> First<A, B> {
    let (mut left, mut right) = (pin!(left), pin!(right));
    std::future::poll_fn(|context| {
        if let Poll::Ready(done) = left.as_mut().poll(context) {
            return Poll::Ready(First::Left(done));
        }
        right.as_mut().poll(context).map(First::Right)
    })
    .await
}

/// Runs `work` for at most `lasts`.
pub(crate) async fn within<T>(
    clock: &impl Clock,
    lasts: Duration,
    work: impl Future<Output = T>,
) -> Option<T> {
    match first(work, clock.sleep(lasts)).await {
        First::Left(done) => Some(done),
        First::Right(()) => None,
    }
}
