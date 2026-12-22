//! Opening and stopping the run, and noticing that somebody else did.

use super::changes::{Cause, Changed, Facts, Record, Refused, Why};
use super::door::Working;
use super::halt::Halt;
use super::ports::{Host, PublisherStore, Session, Shelf, ShelfProblem};
use super::publisher::Publisher;
use crate::publishing::domain::{Id, Phase, Standing, StandingStep};

impl<H: Host> Publisher<H> {
    /// An account's publishing as it is saved.
    ///
    /// # Errors
    /// When the store can't be read.
    pub async fn standing(&self, account: &Id) -> Result<Standing<H::Owner>, Why> {
        Ok(self.standing_of(account).await?)
    }

    pub(super) async fn standing_of(&self, account: &Id) -> Result<Standing<H::Owner>, Halt> {
        let standings = self.ports.store.standings().await?;
        let mine = standings.into_iter().find(|one| one.account == *account);
        Ok(mine.unwrap_or_else(|| Standing::off(account.clone())))
    }

    pub(super) async fn change(
        &self,
        to: Standing<H::Owner>,
        facts: Facts,
        record: Option<Record<H::By>>,
        at_ms: u64,
    ) -> Result<(), Halt> {
        let change = Changed {
            before: to.version,
            to,
            record,
            at_ms,
        };
        self.ports.store.change_standing(change, facts).await?;
        Ok(())
    }

    async fn changed_by_itself(
        &self,
        to: Standing<H::Owner>,
        facts: Facts,
        cause: Cause,
    ) -> Result<(), Halt> {
        let record = Record {
            cause,
            by: None,
            asked: None,
        };
        self.change(to, facts, Some(record), self.now_ms()).await
    }

    /// Turns what another account has on into a stop that waits for it.
    pub(super) async fn stop_later(
        &self,
        standing: Standing<H::Owner>,
        cause: Cause,
    ) -> Result<(), Halt> {
        let remembered = self.settings.request_remembered;
        if standing.next(false, self.now_ms(), remembered) != StandingStep::BecomeOwed {
            return Ok(());
        }
        match standing.turned_off() {
            Some(owed) => self.changed_by_itself(owed, Facts::Keep, cause).await,
            None => Ok(()),
        }
    }

    /// Does one step towards on or off.
    pub(super) async fn stand(
        &self,
        _working: &Working<'_>,
        session: &H::Session,
        from: Standing<H::Owner>,
        step: StandingStep,
    ) -> Result<(), Halt> {
        if self.standing_of(&from.account).await?.version != from.version {
            return Err(Halt::Moved);
        }
        let asked = match step {
            StandingStep::Rest | StandingStep::BecomeOwed | StandingStep::Follow { .. } => {
                return Ok(())
            }
            StandingStep::Start => self.start(session, &from).await,
            StandingStep::Learn => self.open_run(session, session.device()).await,
            StandingStep::Stop => self.stop(session).await.map(|()| None),
        };
        let run = match asked {
            Ok(run) => run,
            Err(halt) => {
                self.step_failed(&from, halt.why()).await?;
                return Err(halt);
            }
        };
        let to = match step {
            StandingStep::Stop => from.stopped(),
            _ => from.learned(run),
        };
        let facts = match to.phase {
            Phase::Off => Facts::ForgetEntries,
            Phase::On => Facts::ForgetWhatTheySay,
            Phase::Starting | Phase::Stopping => Facts::Keep,
        };
        let cause = if step == StandingStep::Learn && to.phase == Phase::Off {
            Cause::StoppedElsewhere
        } else {
            Cause::ShelfAnswered
        };
        self.changed_by_itself(to, facts, cause).await
    }

    async fn start(
        &self,
        session: &H::Session,
        from: &Standing<H::Owner>,
    ) -> Result<Option<u64>, Halt> {
        let Some(request) = from.start_request() else {
            return Err(Halt::Moved);
        };
        let started = self.ports.shelf.start(session, request).await;
        let run = started.map_err(|problem| Halt::from(problem).not_one_item())?;
        Ok(Some(run))
    }

    /// Stops whichever run is open: a start that was given up on may have opened it.
    async fn stop(&self, session: &H::Session) -> Result<(), Halt> {
        let Some(run) = self.open_run(session, session.device()).await? else {
            return Ok(());
        };
        let request = self.request_id()?;
        match self.ports.shelf.stop(session, run, &request).await {
            Ok(()) | Err(ShelfProblem::NotThere) => Ok(()),
            Err(problem) => Err(Halt::from(problem).not_one_item()),
        }
    }

    /// Records a failed step once, until the standing changes.
    pub(super) async fn step_failed(
        &self,
        standing: &Standing<H::Owner>,
        why: Why,
    ) -> Result<(), Halt> {
        let failed = (standing.account.clone(), standing.version);
        if self.memory().step_failed.as_ref() == Some(&failed) {
            return Ok(());
        }
        let refused = Refused {
            account: Some(standing.account.clone()),
            asked: None,
            why,
            at_ms: self.now_ms(),
        };
        self.ports.store.refused(refused).await?;
        self.memory().step_failed = Some(failed);
        Ok(())
    }

    /// The shelf didn't take our run. A person who stopped it elsewhere meant it.
    pub(super) async fn run_was_refused(
        &self,
        session: &H::Session,
        from: Standing<H::Owner>,
    ) -> Result<(), Halt> {
        let _working = self.door.working().await;
        let open = self.open_run(session, session.device()).await?;
        let to = from
            .clone()
            .refused(open, self.request_id()?, self.now_ms());
        if to == from {
            return Err(Halt::Again);
        }
        let (facts, cause) = if to.phase == Phase::Off {
            (Facts::ForgetEntries, Cause::StoppedElsewhere)
        } else {
            (Facts::Keep, Cause::StartedElsewhere)
        };
        self.changed_by_itself(to, facts, cause).await
    }
}
