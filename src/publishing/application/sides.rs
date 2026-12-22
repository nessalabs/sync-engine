//! Walking the source and what is kept here together, one page of each.

use super::halt::Halt;
use super::ports::{Host, ItemSource, PublisherStore};
use super::publisher::Publisher;
use super::Why;
use crate::publishing::domain::{Id, Item, Standing};

pub(super) const PAGE: usize = 200;

/// An item as the source and the publisher see it.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Side<Held> {
    /// Its change number, or nothing when it isn't wanted.
    pub change: Option<u64>,
    /// What is known of its entry, [`Item::unknown`] when nothing is, which has
    /// no version to write over.
    pub item: Item<Held>,
}

/// A page of both sides, in the order of [`Id`].
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Sides<Held> {
    /// The items.
    pub sides: Vec<Side<Held>>,
    /// Where the next page begins, or nothing after the last.
    pub next: Option<Id>,
}

fn last_of_full<T>(page: &[T], id: impl Fn(&T) -> &Id) -> Option<Id> {
    page.last()
        .filter(|_| page.len() >= PAGE)
        .map(|last| id(last).clone())
}

impl<H: Host> Publisher<H> {
    /// Both sides of an account, for a host that shows or counts them.
    ///
    /// # Errors
    /// When the source or the store can't be read.
    pub async fn sides(
        &self,
        standing: &Standing<H::Owner>,
        after: Option<&Id>,
    ) -> Result<Sides<H::Held>, Why> {
        Ok(self.sides_until(standing, after, None).await?)
    }

    pub(super) async fn sides_until(
        &self,
        standing: &Standing<H::Owner>,
        after: Option<&Id>,
        last: Option<&Id>,
    ) -> Result<Sides<H::Held>, Halt> {
        let store = &self.ports.store;
        let wanted = match &standing.owner {
            Some(owner) => {
                let source = &self.ports.source;
                source.list(&standing.account, owner, after, PAGE).await?
            }
            None => Vec::new(),
        };
        let kept = store.items(&standing.account, after, PAGE).await?;
        let through = [
            last_of_full(&wanted, |one| &one.0),
            last_of_full(&kept, |one| &one.id),
        ]
        .into_iter()
        .flatten()
        .min();
        let is_on_page = |id: &Id| {
            through.as_ref().is_none_or(|through| id <= through)
                && last.is_none_or(|last| id <= last)
        };
        let mut sides = Vec::new();
        let mut wanted = wanted.into_iter().peekable();
        for item in kept {
            while let Some((id, change)) = wanted.next_if(|one| one.0 < item.id) {
                sides.push(Side {
                    change: Some(change),
                    item: Item::unknown(id),
                });
            }
            let change = wanted.next_if(|one| one.0 == item.id).map(|one| one.1);
            sides.push(Side { change, item });
        }
        sides.extend(wanted.map(|(id, change)| Side {
            change: Some(change),
            item: Item::unknown(id),
        }));
        sides.retain(|side| is_on_page(&side.item.id));
        let next = through.filter(|through| last.is_none_or(|last| through < last));
        Ok(Sides { sides, next })
    }
}
