//! Signing out: the run is stopped, now or once the account is back.

use super::ask::MOST_RACES;
use super::changes::{Cause, Facts, Record, Why};
use super::halt::Halt;
use super::ports::{Host, Session};
use super::publisher::{Publisher, SignedOut};
use crate::clock::{within, Clock};
use crate::publishing::domain::{Id, Phase};

const MOST_STOP_STEPS: usize = 4;

/// How a sign-out left the shelf.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Left {
    /// Nothing of this device is there any more.
    Stopped,
    /// It couldn't be stopped now, for this reason. It is once the account is back.
    Owed(Why),
}

impl<H: Host> Publisher<H> {
    /// Stops this session's publishing because its account signs out. All other work
    /// ends at once. It returns within [`Settings::leaving`], whatever happens. The
    /// host ends the session after it, and then calls
    /// [`sign_in_changed`](Self::sign_in_changed).
    ///
    /// `by` is who signed out, if a person did.
    ///
    /// [`Settings::leaving`]: super::Settings::leaving
    pub async fn leave(&self, session: &H::Session, by: Option<&H::By>) -> Left {
        let _departure = self.door.shut();
        let signed_out = SignedOut {
            account: session.account().clone(),
            by: by.cloned(),
            at_ms: self.now_ms(),
        };
        self.memory().signed_out.push(signed_out);
        let clock = &*self.ports.clock;
        match within(clock, self.settings.leaving, self.stop_in_tries(session)).await {
            Some(Ok(())) => Left::Stopped,
            Some(Err(halt)) => Left::Owed(halt.why()),
            None => Left::Owed(Why::Shelf),
        }
    }

    async fn stop_in_tries(&self, session: &H::Session) -> Result<(), Halt> {
        self.door.last_decision().await;
        let clock = &*self.ports.clock;
        let mut halt = Halt::Again;
        for tried in 1..=self.settings.leaving_tries {
            let stop = async {
                self.write_sign_outs().await?;
                self.stop_now(session).await
            };
            match within(clock, self.settings.leaving_try, stop).await {
                Some(Ok(())) => return Ok(()),
                Some(Err(failed)) => halt = failed,
                None => halt = Halt::Failed(Why::Shelf),
            }
            if tried < self.settings.leaving_tries {
                clock.sleep(self.settings.leaving_pause).await;
            }
        }
        let standing = self.standing_of(session.account()).await?;
        self.step_failed(&standing, halt.why()).await?;
        Err(halt)
    }

    pub(super) async fn stop_now(&self, session: &H::Session) -> Result<(), Halt> {
        for _ in 0..MOST_STOP_STEPS {
            let standing = self.standing_of(session.account()).await?;
            if standing.phase != Phase::Stopping {
                return Ok(());
            }
            let step = self.next(&standing);
            let working = self.door.working().await;
            match self.stand(&working, session, standing, step).await {
                Ok(()) | Err(Halt::Moved) => {}
                Err(halt) => return Err(halt),
            }
        }
        Err(Halt::Again)
    }

    /// Saves the sign-outs that couldn't be saved when they happened. It comes before
    /// any other work or request.
    pub(super) async fn write_sign_outs(&self) -> Result<(), Halt> {
        loop {
            let first = self
                .memory()
                .signed_out
                .first()
                .map(|one| (one.account.clone(), one.by.clone(), one.at_ms));
            let Some((account, by, at_ms)) = first else {
                return Ok(());
            };
            self.write_sign_out(&account, by, at_ms).await?;
            self.memory()
                .signed_out
                .retain(|one| one.account != account || one.at_ms != at_ms);
        }
    }

    /// What is off is written too, and leaves no record. A turning on that was given up
    /// on doesn't fit the new version, so it can't land in the next sign-in.
    async fn write_sign_out(
        &self,
        account: &Id,
        by: Option<H::By>,
        at_ms: u64,
    ) -> Result<(), Halt> {
        for _ in 0..MOST_RACES {
            let from = self.standing_of(account).await?;
            let owed = from.clone().turned_off();
            let record = owed.is_some().then(|| Record {
                cause: Cause::SignedOut,
                by: by.clone(),
                asked: None,
            });
            let to = match owed {
                Some(owed) => owed,
                None if from.phase == Phase::Off => from,
                None => return Ok(()),
            };
            match self.change(to, Facts::Keep, record, at_ms).await {
                Err(Halt::Moved) => {}
                done => return done,
            }
        }
        Err(Halt::Moved)
    }
}
