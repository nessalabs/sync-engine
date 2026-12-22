//! How long to wait after failures.

use std::time::Duration;

/// The wait after the first failure.
pub const FIRST_WAIT: Duration = Duration::from_secs(2);
/// No wait is longer, unless the shelf asked for one.
pub const LONGEST_WAIT: Duration = Duration::from_secs(5 * 60);

/// Counts failures in a row.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct Waits {
    failed: u32,
}

impl Waits {
    /// Counts a failure and returns the wait after it.
    pub fn failed(&mut self) -> Duration {
        let wait = wait_after(self.failed);
        self.failed = self.failed.saturating_add(1);
        wait
    }

    /// Starts over.
    pub fn went_well(&mut self) {
        self.failed = 0;
    }
}

/// The wait after `failed` earlier failures: doubled each time, up to the longest.
pub fn wait_after(failed: u32) -> Duration {
    let doubled = 1u32.checked_shl(failed).unwrap_or(u32::MAX);
    FIRST_WAIT.saturating_mul(doubled).min(LONGEST_WAIT)
}
