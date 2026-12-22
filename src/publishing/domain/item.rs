//! One item and its entry on the shelf. Pure decisions, followed by
//! `docs/state/tla/PublishedItem.tla`.

use crate::replication::domain::Id;

/// Whether an entry for an item can be on the shelf.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum There {
    /// Nothing was sent that could still be there.
    #[default]
    No,
    /// An entry is there, or a request that makes one may have arrived.
    Maybe,
    /// A removal was begun and may still arrive.
    Leaving,
}

/// Why an item rests although its entry isn't right.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Trouble {
    /// This change can't be published.
    Failed {
        /// The change that was tried.
        change: u64,
    },
    /// The shelf has no room for this change.
    Full {
        /// The change that was tried.
        change: u64,
    },
    /// A removal failed. It is tried again.
    NotRemoved,
}

/// What this device knows of an item's entry.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct Fact {
    /// Whether an entry can be there.
    pub there: There,
    /// The change the entry is known to say.
    pub says: Option<u64>,
    /// The last failure, until something changes.
    pub trouble: Option<Trouble>,
    /// A comparison ran since the failure, so the same change is tried again.
    pub again: bool,
}

/// What to do next for an item.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ItemStep {
    /// Nothing.
    Rest,
    /// Send it.
    Send {
        /// An entry that already says the change counts as sent. False while a
        /// removal may still arrive and take that entry away.
        trust_shelf: bool,
    },
    /// Take it off the shelf, and let go of what is held for it.
    Remove,
}

impl Fact {
    /// Decides from saved facts alone. `wanted` is the change the entry should say.
    pub fn next(&self, wanted: Option<u64>) -> ItemStep {
        match wanted {
            None if self.there == There::No => ItemStep::Rest,
            None => ItemStep::Remove,
            Some(change) if self.says == Some(change) || self.rests_at(change) => ItemStep::Rest,
            Some(_) => ItemStep::Send {
                trust_shelf: self.there != There::Leaving,
            },
        }
    }

    fn rests_at(&self, change: u64) -> bool {
        let tried = match self.trouble {
            Some(Trouble::Failed { change } | Trouble::Full { change }) => Some(change),
            Some(Trouble::NotRemoved) | None => None,
        };
        !self.again && tried == Some(change)
    }

    /// Written before the first request that can make an entry.
    #[must_use]
    pub fn before_sending(self) -> Self {
        let there = match self.there {
            There::Leaving => There::Leaving,
            There::No | There::Maybe => There::Maybe,
        };
        Self { there, ..self }
    }

    /// Written before the first request of a removal.
    #[must_use]
    pub fn before_removing(self) -> Self {
        Self {
            there: There::Leaving,
            says: None,
            trouble: self.trouble.filter(|one| *one == Trouble::NotRemoved),
            again: false,
        }
    }

    /// The shelf answered that the entry says `change`, the change that was read.
    #[must_use]
    pub fn sent(self, change: u64) -> Self {
        Self {
            there: There::Maybe,
            says: Some(change),
            trouble: None,
            again: false,
        }
    }

    /// The item can't be sent or removed for now.
    #[must_use]
    pub fn troubled(self, trouble: Trouble) -> Self {
        Self {
            trouble: Some(trouble),
            again: false,
            ..self
        }
    }

    /// After a complete list of the shelf. `is_there` is false for an entry that
    /// is missing, or older than one seen before.
    #[must_use]
    pub fn compared(self, is_there: bool) -> Self {
        let there = match (self.there, is_there) {
            (There::No, true) => There::Maybe,
            (there, _) => there,
        };
        Self {
            there,
            says: self.says.filter(|_| is_there),
            trouble: self.trouble,
            again: self.trouble.is_some(),
        }
    }
}

/// An item as this device keeps it.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Item<Held> {
    /// Which item.
    pub id: Id,
    /// The version this was read at, 0 when nothing is kept. Every write names
    /// the version it was made from. Numbers never repeat, also after the item
    /// was forgotten.
    pub version: u64,
    /// What the host holds for it, such as a key's name. Outlives the entry.
    pub held: Option<Held>,
    /// What is known of its entry.
    pub fact: Fact,
}

impl<Held> Item<Held> {
    /// An item nothing is known of.
    pub fn unknown(id: Id) -> Self {
        Self {
            id,
            version: 0,
            held: None,
            fact: Fact::default(),
        }
    }

    /// As [`Fact::next`]. Something held for an unwanted item is work too.
    pub fn next(&self, wanted: Option<u64>) -> ItemStep {
        match self.fact.next(wanted) {
            ItemStep::Rest if wanted.is_none() && self.held.is_some() => ItemStep::Remove,
            step => step,
        }
    }

    /// Whether there is anything left to keep.
    pub fn is_empty(&self) -> bool {
        self.held.is_none() && self.fact == Fact::default()
    }
}
