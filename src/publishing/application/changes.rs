//! What a store is given: a change with its record, or a refusal.

use crate::publishing::domain::Id;

/// Why something waits, failed or was refused.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Why {
    /// The shelf can't be reached, or answers nonsense, or asked for a pause.
    Shelf,
    /// Nobody is signed in, or the sign-in just changed.
    SignIn,
    /// Something kept on this device can't be read or written.
    Storage,
    /// The host's own reason to wait, such as a locked vault.
    Host(&'static str),
    /// The host's or shelf's own reason against this item.
    Item(&'static str),
    /// The shelf has no room.
    Full,
    /// Something changed meanwhile. Trying again helps.
    Changed,
    /// The request id was used for something else.
    RequestReused,
    /// The place belongs to another account.
    OtherAccount,
    /// The entry isn't what this account made, or older than one seen before.
    Untrusted,
}

/// Why a change was made.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Cause {
    /// A person asked.
    Asked,
    /// The account signed out.
    SignedOut,
    /// Another account is signed in.
    OtherAccount,
    /// Nobody is signed in.
    NobodySignedIn,
    /// The source doesn't want the item published any more.
    NotWanted,
    /// The shelf answered.
    ShelfAnswered,
    /// The run was stopped from another device.
    StoppedElsewhere,
    /// A new run was started from elsewhere.
    StartedElsewhere,
    /// It couldn't be done.
    Refused(Why),
}

/// What a person can ask for.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Ask {
    /// Publish from now on.
    TurnOn,
    /// Stop, and take everything off the shelf.
    TurnOff,
}

/// A person's request. The same id gets the same answer.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Asked<By> {
    /// Who asked.
    pub by: By,
    /// Their id for it.
    pub request: Id,
    /// For which account.
    pub account: Id,
    /// What they asked.
    pub what: Ask,
}

/// What goes on record with a change.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Record<By> {
    /// Why.
    pub cause: Cause,
    /// Who, when a person caused it.
    pub by: Option<By>,
    /// The request it answers, which is saved with it.
    pub asked: Option<Asked<By>>,
}

/// A new state, made from the one saved as version `before`.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Changed<T, By> {
    /// The version it was made from, 0 when nothing was saved.
    pub before: u64,
    /// The new state. Its own version is given by the store.
    pub to: T,
    /// What goes on record. Bookkeeping has none.
    pub record: Option<Record<By>>,
    /// When it was made.
    pub at_ms: u64,
}

/// What a new standing means for the account's items. The same transaction does
/// it, and every item it touches gets a new version.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Facts {
    /// Nothing.
    Keep,
    /// A new run: what entries say and what failed isn't known any more. What may
    /// be there stays.
    ForgetWhatTheySay,
    /// Nothing is on the shelf any more. What is held stays.
    ForgetEntries,
}

/// Something that didn't happen, for the record.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Refused<By> {
    /// The account, when it was known.
    pub account: Option<Id>,
    /// Who asked for what, or nothing for a step of the engine's own.
    pub asked: Option<(By, Ask)>,
    /// Why it didn't happen.
    pub why: Why,
    /// When.
    pub at_ms: u64,
}
