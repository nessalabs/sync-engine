//! The publisher and its rounds.

use super::changes::{Cause, Why};
use super::door::Door;
use super::halt::Halt;
use super::ports::{Accounts, Host, Ports, PublisherStore, Requests, Session, WhoIsIn};
use crate::clock::{first, Clock};
use crate::publishing::domain::{Id, Standing, StandingStep, Waits};
use std::sync::{Mutex, MutexGuard, PoisonError};
use std::time::Duration;
use tokio::sync::Notify;

const MOST_STANDING_STEPS: usize = 8;

/// How often things are done. The defaults suit a shelf reached over the internet.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Settings {
    /// How long after a finished round the next begins without a hint.
    pub look_again: Duration,
    /// How long after a comparison with the whole shelf the next one is due.
    pub compare_again: Duration,
    /// How long the shelf surely answers a repeated start with its first answer.
    pub request_remembered: Duration,
    /// How long signing out may wait for the shelf in all.
    pub leaving: Duration,
    /// How long one of its tries may take.
    pub leaving_try: Duration,
    /// How many tries it makes.
    pub leaving_tries: u32,
    /// The pause between two of them.
    pub leaving_pause: Duration,
}

impl Default for Settings {
    fn default() -> Self {
        Self {
            look_again: Duration::from_secs(10 * 60),
            compare_again: Duration::from_secs(6 * 60 * 60),
            request_remembered: Duration::from_secs(6 * 24 * 60 * 60),
            leaving: Duration::from_secs(10),
            leaving_try: Duration::from_millis(2_500),
            leaving_tries: 3,
            leaving_pause: Duration::from_millis(500),
        }
    }
}

/// What a round ended with: when to begin the next.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Turn {
    /// All is done. Look again after this long, or at a hint.
    Rest(Duration),
    /// Some items are left. Look again after this long, or at a hint.
    Later(Duration),
    /// Nothing could be done. Wait this long, also when there is a hint.
    Wait(Duration),
}

pub(super) struct Compared {
    pub(super) account: Id,
    pub(super) run: u64,
    pub(super) at_ms: u64,
}

pub(super) struct SignedOut<By> {
    pub(super) account: Id,
    pub(super) by: Option<By>,
    pub(super) at_ms: u64,
}

/// What a restart may forget.
pub(super) struct Memory<H: Host> {
    waiting: Option<Why>,
    waits: Waits,
    pub(super) compared: Option<Compared>,
    pub(super) start_after: Option<Id>,
    pub(super) step_failed: Option<(Id, u64)>,
    pub(super) signed_out: Vec<SignedOut<H::By>>,
}

/// Whether a round left anything for the next.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum Round {
    Done,
    SomeLeft,
}

/// Keeps the shelf's entries saying what the source says.
///
/// All of its work stops when the future that does it is dropped, and is taken up
/// again from what was saved.
pub struct Publisher<H: Host> {
    pub(super) ports: Ports<H>,
    pub(super) settings: Settings,
    pub(super) door: Door,
    hint: Notify,
    wake: Notify,
    memory: Mutex<Memory<H>>,
}

impl<H: Host> Publisher<H> {
    /// A publisher that does nothing until it is asked.
    pub fn new(ports: Ports<H>, settings: Settings) -> Self {
        Self {
            ports,
            settings,
            door: Door::new(),
            hint: Notify::new(),
            wake: Notify::new(),
            memory: Mutex::new(Memory {
                waiting: None,
                waits: Waits::default(),
                compared: None,
                start_after: None,
                step_failed: None,
                signed_out: Vec::new(),
            }),
        }
    }

    /// Works for ever. The host runs this on a task of its own.
    pub async fn run(&self) {
        let clock = &self.ports.clock;
        loop {
            match self.work().await {
                Turn::Rest(rest) | Turn::Later(rest) => {
                    let asked = first(self.hint.notified(), self.wake.notified());
                    first(asked, clock.sleep(rest)).await;
                }
                Turn::Wait(wait) => {
                    first(self.wake.notified(), clock.sleep(wait)).await;
                }
            }
        }
    }

    /// Says that the source changed. It only makes [`run`](Self::run) look sooner,
    /// and never cuts a wait short.
    pub fn source_changed(&self) {
        self.hint.notify_one();
    }

    /// Makes [`run`](Self::run) look now, also when it waits. For when a person asks,
    /// or when what it waited for is known to be over.
    pub fn look_now(&self) {
        self.wake.notify_one();
    }

    /// The host calls this after each sign-in and each sign-out, also one that
    /// failed. Work in hand is dropped, and work may begin again.
    pub fn sign_in_changed(&self) {
        self.door.open();
        self.look_now();
    }

    /// What the last round waited for, if it did.
    pub fn waiting(&self) -> Option<Why> {
        self.memory().waiting
    }

    pub(super) fn memory(&self) -> MutexGuard<'_, Memory<H>> {
        self.memory.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub(super) fn now_ms(&self) -> u64 {
        self.ports.clock.now_ms()
    }

    pub(super) fn request_id(&self) -> Result<Id, Halt> {
        let id = self.ports.requests.new_id();
        id.ok_or(Halt::Failed(Why::Storage))
    }

    /// Does what can be done now, and says when to come back.
    pub async fn work(&self) -> Turn {
        let done = self.door.until_interrupted(self.round()).await;
        let mut memory = self.memory();
        memory.waiting = match done {
            Err(Halt::Interrupted | Halt::Moved) => memory.waiting,
            Err(Halt::Failed(why) | Halt::Wait { why, .. }) => Some(why),
            _ => None,
        };
        match done {
            Ok(Round::Done) => {
                memory.waits.went_well();
                Turn::Rest(self.settings.look_again)
            }
            Ok(Round::SomeLeft) => Turn::Later(memory.waits.failed()),
            Err(Halt::Leaving) => Turn::Rest(self.settings.look_again),
            Err(Halt::Interrupted | Halt::Moved) => Turn::Rest(Duration::ZERO),
            Err(Halt::Wait { at_least, .. }) => Turn::Wait(memory.waits.failed().max(at_least)),
            Err(Halt::Failed(_) | Halt::Again | Halt::Full | Halt::AnotherRun | Halt::Item(_)) => {
                Turn::Wait(memory.waits.failed())
            }
        }
    }

    pub(super) async fn signed_in(&self) -> Result<Option<H::Session>, Halt> {
        match self.ports.accounts.current().await {
            WhoIsIn::SignedIn(session) => Ok(Some(session)),
            WhoIsIn::Nobody => Ok(None),
            WhoIsIn::CantTell(why) => Err(Halt::wait(why)),
        }
    }

    async fn round(&self) -> Result<Round, Halt> {
        self.write_sign_outs().await?;
        let session = self.signed_in().await?;
        let mine = session.as_ref().map(Session::account);
        for standing in self.ports.store.standings().await? {
            if mine != Some(&standing.account) {
                let cause = if mine.is_some() {
                    Cause::OtherAccount
                } else {
                    Cause::NobodySignedIn
                };
                self.stop_later(standing, cause).await?;
            }
        }
        let Some(session) = session else {
            return Ok(Round::Done);
        };
        for _ in 0..MOST_STANDING_STEPS {
            let standing = self.standing_of(session.account()).await?;
            match self.next(&standing) {
                StandingStep::Rest => return Ok(Round::Done),
                StandingStep::Follow { run } => match self.follow(&session, &standing, run).await {
                    Err(Halt::AnotherRun) => self.run_was_refused(&session, standing).await?,
                    done => return done,
                },
                step => {
                    let working = self.door.working().await;
                    self.stand(&working, &session, standing, step).await?;
                }
            }
        }
        Err(Halt::Again)
    }

    pub(super) fn next(&self, standing: &Standing<H::Owner>) -> StandingStep {
        standing.next(true, self.now_ms(), self.settings.request_remembered)
    }
}
