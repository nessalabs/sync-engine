//! Why a round stopped, and what that means for the next one.

use super::changes::Why;
use super::ports::{PackingProblem, ShelfProblem, SourceUnavailable, StoreProblem};
use std::time::Duration;

const LONGEST_SLOW_DOWN: Duration = Duration::from_secs(60 * 60);

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum Halt {
    /// Turned off, or another sign-in. A new round begins at once.
    Interrupted,
    /// A sign-out. Nothing is done until the next sign-in.
    Leaving,
    /// Something here was saved meanwhile. A new round reads it.
    Moved,
    /// Another run is open, or none.
    AnotherRun,
    /// Reading again helps.
    Again,
    Full,
    /// This item alone can't be done.
    Item(&'static str),
    /// This failed. When it may be one item's fault, the others are still tried.
    Failed(Why),
    /// Nothing can be done for at least this long.
    Wait {
        why: Why,
        at_least: Duration,
    },
}

impl Halt {
    pub(super) fn wait(why: Why) -> Self {
        Self::Wait {
            why,
            at_least: Duration::ZERO,
        }
    }

    fn slow_down(wait: Duration) -> Self {
        Self::Wait {
            why: Why::Shelf,
            at_least: wait.min(LONGEST_SLOW_DOWN),
        }
    }

    pub(super) fn why(self) -> Why {
        match self {
            Self::Leaving => Why::SignIn,
            Self::Interrupted | Self::Moved | Self::AnotherRun | Self::Again => Why::Changed,
            Self::Full => Why::Full,
            Self::Item(why) => Why::Item(why),
            Self::Failed(why) | Self::Wait { why, .. } => why,
        }
    }

    /// For a call that isn't about one item, where these answers make no sense.
    pub(super) fn not_one_item(self) -> Self {
        match self {
            Self::Item(_) | Self::Full => Self::Failed(Why::Shelf),
            other => other,
        }
    }
}

impl From<ShelfProblem> for Halt {
    fn from(problem: ShelfProblem) -> Self {
        match problem {
            ShelfProblem::Unreachable | ShelfProblem::Malformed => Self::Failed(Why::Shelf),
            ShelfProblem::SlowDown(wait) => Self::slow_down(wait),
            ShelfProblem::SignedOut => Self::wait(Why::SignIn),
            ShelfProblem::AnotherRun => Self::AnotherRun,
            ShelfProblem::Changed => Self::Again,
            ShelfProblem::Full => Self::Full,
            ShelfProblem::NotThere => Self::Item("not_there"),
            ShelfProblem::Refused(why) => Self::Item(why),
        }
    }
}

impl From<PackingProblem> for Halt {
    fn from(problem: PackingProblem) -> Self {
        match problem {
            PackingProblem::NotNow(why) => Self::wait(Why::Host(why)),
            PackingProblem::Unavailable(why) => Self::Failed(Why::Host(why)),
            PackingProblem::SlowDown(wait) => Self::slow_down(wait),
            PackingProblem::SignedOut => Self::wait(Why::SignIn),
            PackingProblem::Changed => Self::Again,
            PackingProblem::Refused(why) => Self::Item(why),
        }
    }
}

impl From<StoreProblem> for Halt {
    fn from(problem: StoreProblem) -> Self {
        match problem {
            StoreProblem::Moved => Self::Moved,
            StoreProblem::RequestReused => Self::Failed(Why::RequestReused),
            StoreProblem::Unavailable => Self::Failed(Why::Storage),
        }
    }
}

impl From<SourceUnavailable> for Halt {
    fn from(_: SourceUnavailable) -> Self {
        Self::Failed(Why::Storage)
    }
}

impl From<Halt> for Why {
    fn from(halt: Halt) -> Self {
        halt.why()
    }
}
