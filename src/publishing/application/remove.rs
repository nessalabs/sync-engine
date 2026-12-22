//! Taking one item off the shelf.

use super::changes::{Cause, Record};
use super::follow::Following;
use super::halt::Halt;
use super::ports::{Host, Packing, Shelf, ShelfProblem};
use super::publisher::Publisher;
use crate::publishing::domain::{Fact, Item};

impl<H: Host> Publisher<H> {
    /// A new attempt comes first: it ends every save still on its way, which could
    /// otherwise make the entry again after it was removed.
    pub(super) async fn remove(
        &self,
        at: Following<'_, H>,
        item: Item<H::Held>,
    ) -> Result<(), Halt> {
        let shelf = &self.ports.shelf;
        let place = at.place(&item.id);
        let fact = item.fact.before_removing();
        let leaving = self.write(at, Item { fact, ..item }, None).await?;
        shelf
            .begin(at.session, &place, at.run, &self.request_id()?)
            .await?;
        if let Some(entry) = shelf.entry(at.session, &place).await? {
            let request = self.request_id()?;
            let removed = shelf.remove(at.session, &place, entry.revision, &request);
            match removed.await {
                Ok(()) | Err(ShelfProblem::NotThere) => {}
                Err(problem) => return Err(problem.into()),
            }
        }
        if let Some(held) = &leaving.held {
            self.ports.packing.release(held).await?;
        }
        let gone = Item {
            held: None,
            fact: Fact::default(),
            ..leaving
        };
        let record = Record {
            cause: Cause::NotWanted,
            by: None,
            asked: None,
        };
        self.write(at, gone, Some(record)).await?;
        Ok(())
    }
}
