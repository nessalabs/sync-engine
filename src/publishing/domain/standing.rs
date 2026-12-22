//! Whether this device publishes for an account. Pure decisions, followed by
//! `docs/state/tla/PublishingRun.tla`.

use crate::replication::domain::Id;
use std::time::Duration;

/// Where an account's publishing is.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Phase {
    /// Nothing is published.
    Off,
    /// Turned on; the run isn't known yet.
    Starting,
    /// Publishing.
    On,
    /// The run has to be stopped. Saved work, done only for its own account.
    Stopping,
}

/// The newest request to open a run.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum LastStart {
    /// None is of use any more.
    None,
    /// Sent, or about to be. Its run may be open without our knowing it.
    Unanswered {
        /// Saved before it is sent, so that the same start can be asked again.
        request: Id,
        /// When it was made.
        asked_at_ms: u64,
    },
    /// The shelf named the run.
    Answered {
        /// The run.
        run: u64,
    },
}

/// One account's publishing.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Standing<Owner> {
    /// The account.
    pub account: Id,
    /// The version this was read at, 0 when nothing is kept.
    pub version: u64,
    /// Whose items are published, given when it was turned on.
    pub owner: Option<Owner>,
    /// Where it is.
    pub phase: Phase,
    /// The newest start.
    pub start: LastStart,
}

/// What to do next for an account.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum StandingStep {
    /// Nothing.
    Rest,
    /// Write down that the run is to be stopped once this account is back.
    BecomeOwed,
    /// Ask for a run, or ask the same start again.
    Start,
    /// See which run is open: the start is too old to be asked again.
    Learn,
    /// Stop the run.
    Stop,
    /// Publish under this run.
    Follow {
        /// The run.
        run: u64,
    },
}

impl<Owner> Standing<Owner> {
    /// An account that never published here.
    pub fn off(account: Id) -> Self {
        Self {
            account,
            version: 0,
            owner: None,
            phase: Phase::Off,
            start: LastStart::None,
        }
    }

    /// Decides from saved facts alone. `remembered` is how long the shelf surely
    /// knows a request it was sent.
    pub fn next(&self, signed_in: bool, now_ms: u64, remembered: Duration) -> StandingStep {
        match (self.phase, signed_in, &self.start) {
            (Phase::Off, ..) | (Phase::Stopping, false, _) => StandingStep::Rest,
            (Phase::Starting | Phase::On, false, _) => StandingStep::BecomeOwed,
            (_, true, LastStart::Unanswered { .. }) if self.is_too_old(now_ms, remembered) => {
                StandingStep::Learn
            }
            (_, true, LastStart::Unanswered { .. }) => StandingStep::Start,
            (Phase::Stopping, true, _) => StandingStep::Stop,
            (_, true, LastStart::Answered { run }) => StandingStep::Follow { run: *run },
            (_, true, LastStart::None) => StandingStep::Learn,
        }
    }

    /// Whether its start has no answer and the shelf may have forgotten it by now.
    fn is_too_old(&self, now_ms: u64, remembered: Duration) -> bool {
        match &self.start {
            LastStart::Unanswered { asked_at_ms, .. } => {
                let age = u128::from(now_ms.saturating_sub(*asked_at_ms));
                age >= remembered.as_millis()
            }
            LastStart::None | LastStart::Answered { .. } => false,
        }
    }

    /// The request of a start that has no answer yet.
    pub fn start_request(&self) -> Option<&Id> {
        match &self.start {
            LastStart::Unanswered { request, .. } => Some(request),
            LastStart::None | LastStart::Answered { .. } => None,
        }
    }

    /// The run the shelf named for the newest start.
    pub fn run(&self) -> Option<u64> {
        match self.start {
            LastStart::Answered { run } => Some(run),
            LastStart::None | LastStart::Unanswered { .. } => None,
        }
    }

    /// Turned on for `owner`, or nothing when that is under way or done. A start that is
    /// too old to be asked again is made anew: what is learned instead of asking it could
    /// turn publishing off, after somebody just turned it on.
    #[must_use]
    pub fn turned_on(
        self,
        owner: Owner,
        request: Id,
        now_ms: u64,
        remembered: Duration,
    ) -> Option<Self> {
        let starts = match self.phase {
            Phase::Off => true,
            Phase::Starting => self.is_too_old(now_ms, remembered),
            Phase::On | Phase::Stopping => false,
        };
        starts.then(|| Self {
            owner: Some(owner),
            ..self.asking(request, now_ms)
        })
    }

    fn asking(self, request: Id, now_ms: u64) -> Self {
        Self {
            phase: Phase::Starting,
            start: LastStart::Unanswered {
                request,
                asked_at_ms: now_ms,
            },
            ..self
        }
    }

    /// Turned off, or nothing when there is nothing to stop.
    #[must_use]
    pub fn turned_off(self) -> Option<Self> {
        matches!(self.phase, Phase::Starting | Phase::On).then_some(Self {
            phase: Phase::Stopping,
            ..self
        })
    }

    /// The shelf named the run. A stop that came meanwhile stays.
    #[must_use]
    pub fn started(self, run: u64) -> Self {
        let phase = match self.phase {
            Phase::Starting => Phase::On,
            other => other,
        };
        Self {
            phase,
            start: LastStart::Answered { run },
            ..self
        }
    }

    /// The list of open runs was read instead of asking the start again. None
    /// open may mean another device stopped it, so publishing is off.
    #[must_use]
    pub fn learned(self, open_run: Option<u64>) -> Self {
        match open_run {
            Some(run) => self.started(run),
            None => self.stopped(),
        }
    }

    /// The shelf refused this run. `request` is for a new start if another is open.
    #[must_use]
    pub fn refused(self, open_run: Option<u64>, request: Id, now_ms: u64) -> Self {
        match (self.phase, &self.start, open_run) {
            (Phase::On, LastStart::Answered { run }, Some(open)) if *run == open => self,
            (Phase::On, _, Some(_)) => self.asking(request, now_ms),
            (Phase::On, _, None) => self.stopped(),
            _ => self,
        }
    }

    /// The run was seen closed.
    #[must_use]
    pub fn stopped(self) -> Self {
        Self {
            phase: Phase::Off,
            start: LastStart::None,
            ..self
        }
    }
}
