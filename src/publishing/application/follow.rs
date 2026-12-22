//! Following the source under an open run, one item at a time.

use super::changes::{Cause, Changed, Record, Why};
use super::halt::Halt;
use super::pages::{Pages, MOST_ENTRY_PAGES};
use super::ports::{Host, ItemSource, Place, PublisherStore, Session, Shelf};
use super::publisher::{Compared, Publisher, Round};
use super::sides::PAGE;
use crate::publishing::domain::{Fact, Id, Item, ItemStep, Standing, There, Trouble};
use std::collections::HashMap;

const MOST_FAILED_IN_A_ROW: u32 = 3;

#[derive(Default)]
struct Tally {
    some_left: bool,
    went_well: bool,
    failed_in_a_row: u32,
    failed: Option<Halt>,
}

impl Tally {
    /// Counts one item, and answers an error when the others needn't be tried.
    fn count(&mut self, done: Result<(), Halt>) -> Result<(), Halt> {
        match done {
            Ok(()) => {
                self.went_well = true;
                self.failed_in_a_row = 0;
            }
            Err(Halt::Again) => self.some_left = true,
            Err(halt @ Halt::Failed(_)) => {
                self.failed = Some(halt);
                self.failed_in_a_row += 1;
                if self.failed_in_a_row == MOST_FAILED_IN_A_ROW {
                    return Err(halt);
                }
            }
            Err(halt) => return Err(halt),
        }
        Ok(())
    }

    fn round(self) -> Result<Round, Halt> {
        match self.failed {
            Some(halt) if !self.went_well => Err(halt),
            None if !self.some_left => Ok(Round::Done),
            _ => Ok(Round::SomeLeft),
        }
    }
}

/// What every step for an item needs.
pub(super) struct Following<'a, H: Host> {
    pub(super) session: &'a H::Session,
    pub(super) owner: &'a H::Owner,
    pub(super) run: u64,
}

impl<H: Host> Clone for Following<'_, H> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<H: Host> Copy for Following<'_, H> {}

impl<H: Host> Following<'_, H> {
    pub(super) fn place(&self, item: &Id) -> Place {
        Place {
            account: self.session.account().clone(),
            device: self.session.device().clone(),
            item: item.clone(),
        }
    }
}

impl<H: Host> Publisher<H> {
    pub(super) async fn follow(
        &self,
        session: &H::Session,
        standing: &Standing<H::Owner>,
        run: u64,
    ) -> Result<Round, Halt> {
        let Some(owner) = &standing.owner else {
            return Err(Halt::Failed(Why::Storage));
        };
        let at = Following {
            session,
            owner,
            run,
        };
        if self.should_compare(&standing.account, run) {
            let _working = self.door.working().await;
            self.compare(at).await?;
            self.memory().compared = Some(Compared {
                account: standing.account.clone(),
                run,
                at_ms: self.now_ms(),
            });
        }
        let mut tally = Tally::default();
        // After the item that ended the last round, and then from the beginning up
        // to it, so that one item never keeps those behind it waiting.
        let begin = self.memory().start_after.clone();
        self.catch_up(at, standing, (begin.as_ref(), None), &mut tally)
            .await?;
        if begin.is_some() {
            self.catch_up(at, standing, (None, begin.as_ref()), &mut tally)
                .await?;
        }
        self.memory().start_after = None;
        tally.round()
    }

    async fn catch_up(
        &self,
        at: Following<'_, H>,
        standing: &Standing<H::Owner>,
        (after, last): (Option<&Id>, Option<&Id>),
        tally: &mut Tally,
    ) -> Result<(), Halt> {
        let mut after = after.cloned();
        loop {
            let page = self.sides_until(standing, after.as_ref(), last).await?;
            for side in page.sides {
                if side.item.next(side.change) == ItemStep::Rest {
                    continue;
                }
                let done = self.one(at, &side.item.id).await;
                if let Err(halt) = tally.count(done) {
                    self.memory().start_after = Some(side.item.id);
                    return Err(halt);
                }
            }
            if page.next.is_none() {
                return Ok(());
            }
            after = page.next;
        }
    }

    /// Decides again from what is saved now, does it, and writes down a failure that
    /// is about this item.
    async fn one(&self, at: Following<'_, H>, id: &Id) -> Result<(), Halt> {
        let _working = self.door.working().await;
        let account = at.session.account();
        let change = self.ports.source.change_of(account, at.owner, id).await?;
        let item = self.ports.store.item(account, id).await?;
        let done = match item.next(change) {
            ItemStep::Rest => return Ok(()),
            ItemStep::Remove => self.remove(at, item).await,
            ItemStep::Send { trust_shelf } => self.send(at, item, trust_shelf).await,
        };
        let Err(halt) = done else {
            return Ok(());
        };
        match (halt, change) {
            (Halt::Item(_), Some(change)) => {
                self.troubled(at, id, Trouble::Failed { change }, halt)
                    .await
            }
            (Halt::Full, Some(change)) => {
                self.troubled(at, id, Trouble::Full { change }, halt).await
            }
            (Halt::Item(_) | Halt::Full, None) => {
                self.not_removed(at, id, halt).await;
                Err(Halt::Again)
            }
            (Halt::Failed(_) | Halt::Wait { .. }, None) => {
                self.not_removed(at, id, halt).await;
                Err(halt)
            }
            _ => Err(halt),
        }
    }

    /// A failed removal is tried again whether or not this could be saved, so what
    /// went wrong first is what the round ends with.
    async fn not_removed(&self, at: Following<'_, H>, id: &Id, halt: Halt) {
        let _ = self.troubled(at, id, Trouble::NotRemoved, halt).await;
    }

    pub(super) async fn troubled(
        &self,
        at: Following<'_, H>,
        id: &Id,
        trouble: Trouble,
        halt: Halt,
    ) -> Result<(), Halt> {
        let account = at.session.account();
        let item = self.ports.store.item(account, id).await?;
        if trouble == Trouble::NotRemoved && item.next(None) == ItemStep::Rest {
            // It was removed after all, and only the answer to that write was lost.
            return Ok(());
        }
        let is_new = item.fact.trouble != Some(trouble);
        let record = is_new.then(|| Record {
            cause: Cause::Refused(halt.why()),
            by: None,
            asked: None,
        });
        let fact = item.fact.troubled(trouble);
        self.write(at, Item { fact, ..item }, record).await?;
        Ok(())
    }

    /// Saves an item over the version it was read at.
    pub(super) async fn write(
        &self,
        at: Following<'_, H>,
        item: Item<H::Held>,
        record: Option<Record<H::By>>,
    ) -> Result<Item<H::Held>, Halt> {
        let change = Changed {
            before: item.version,
            to: item.clone(),
            record,
            at_ms: self.now_ms(),
        };
        let account = at.session.account();
        let version = self.ports.store.write_item(account, at.run, change).await?;
        Ok(Item { version, ..item })
    }

    fn should_compare(&self, account: &Id, run: u64) -> bool {
        let now = self.now_ms();
        let lasts = self.settings.compare_again.as_millis();
        !self.memory().compared.as_ref().is_some_and(|last| {
            last.account == *account
                && last.run == run
                && now
                    .checked_sub(last.at_ms)
                    .is_some_and(|age| u128::from(age) < lasts)
        })
    }

    /// Reads the shelf's whole list, and corrects what is known here: entries that
    /// are missing or older than one seen before, and entries nobody here knows of.
    async fn compare(&self, at: Following<'_, H>) -> Result<(), Halt> {
        let (account, device) = (at.session.account(), at.session.device());
        if self.open_run(at.session, device).await? != Some(at.run) {
            return Err(Halt::AnotherRun);
        }
        let mut there: HashMap<Id, u64> = self
            .listed(at.session, Some(device))
            .await?
            .into_iter()
            .filter(|one| one.place.device == *device)
            .map(|one| (one.place.item, one.revision))
            .collect();
        let store = &self.ports.store;
        let mut after: Option<Id> = None;
        loop {
            let items = store.items(account, after.as_ref(), PAGE).await?;
            after = items
                .last()
                .filter(|_| items.len() >= PAGE)
                .map(|last| last.id.clone());
            let ids: Vec<Id> = items.iter().map(|item| item.id.clone()).collect();
            let seen = store.seen(account, device, &ids).await?;
            let seen: HashMap<Id, u64> = seen.into_iter().collect();
            for item in items {
                let newest = seen.get(&item.id).copied().unwrap_or_default();
                let is_there = there
                    .remove(&item.id)
                    .is_some_and(|revision| revision >= newest);
                let fact = item.fact.compared(is_there);
                if fact != item.fact {
                    self.write(at, Item { fact, ..item }, None).await?;
                }
            }
            if after.is_none() {
                break;
            }
        }
        for id in there.into_keys() {
            let fact = Fact {
                there: There::Maybe,
                ..Fact::default()
            };
            let item = store.item(account, &id).await?;
            self.write(at, Item { fact, ..item }, None).await?;
        }
        Ok(())
    }

    /// The shelf's whole list.
    pub(super) async fn listed(
        &self,
        session: &H::Session,
        device: Option<&Id>,
    ) -> Result<Vec<super::ports::Listed<H::Summary>>, Halt> {
        let whole = |problem| Halt::from(problem).not_one_item();
        let mut found = Vec::new();
        let mut pages = Pages::at_most(MOST_ENTRY_PAGES);
        loop {
            let page = self
                .ports
                .shelf
                .entries(session, device, pages.after())
                .await
                .map_err(whole)?;
            found.extend(page.items);
            if !pages.has_more(page.next).map_err(whole)? {
                return Ok(found);
            }
        }
    }
}
