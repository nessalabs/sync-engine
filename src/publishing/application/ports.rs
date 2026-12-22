//! What the publisher needs from its host. Each port is async and named for its
//! role; [`Host`] collects them with the host's own types, which the engine
//! carries and can't read.

use super::changes::{Asked, Changed, Facts, Refused, Why};
pub use crate::carried::Carried;
use crate::clock::Clock;
use crate::publishing::domain::{Id, Item, Standing};
use std::fmt::Debug;
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

/// A host: its own types, and its adapters.
pub trait Host: Send + Sync + Sized + 'static {
    /// Who is signed in, with what the shelf needs to accept a call.
    type Session: Session;
    /// Whose items are published.
    type Owner: Carried + PartialEq;
    /// Who asked for a change.
    type By: Carried + PartialEq;
    /// What is kept for an item so that its entries can be opened, such as the
    /// name of a key. Never the key itself.
    type Held: Carried + PartialEq;
    /// An opened key. It isn't kept and has no `Debug`, so it stays out of logs.
    type Key: Send + Sync + 'static;
    /// One snapshot of an item, or what an entry was found to hold.
    type Contents: Send + Sync + 'static;
    /// One stretch of an item, to be sealed as one part.
    type Piece: Send + Sync + 'static;
    /// The name of a sealed part, as an entry lists it.
    type Part: Carried + PartialEq;
    /// An entry as the shelf keeps it.
    type Entry: Send + Sync + 'static;
    /// What the shelf's list says of an entry.
    type Summary: Carried;

    /// See [`Accounts`].
    type Accounts: Accounts<Self>;
    /// See [`ItemSource`].
    type Source: ItemSource<Self>;
    /// See [`Shelf`].
    type Shelf: Shelf<Self>;
    /// See [`Packing`].
    type Packing: Packing<Self>;
    /// See [`PublisherStore`].
    type Store: PublisherStore<Self>;
    /// See [`Requests`].
    type Requests: Requests;
    /// See [`Clock`].
    type Clock: Clock + 'static;
}

/// A host's adapters.
pub struct Ports<H: Host> {
    /// Who is signed in.
    pub accounts: Arc<H::Accounts>,
    /// The items.
    pub source: Arc<H::Source>,
    /// The remote shelf.
    pub shelf: Arc<H::Shelf>,
    /// Sealing and opening.
    pub packing: Arc<H::Packing>,
    /// What is kept here.
    pub store: Arc<H::Store>,
    /// Ids for requests.
    pub requests: Arc<H::Requests>,
    /// The time.
    pub clock: Arc<H::Clock>,
}

impl<H: Host> Clone for Ports<H> {
    fn clone(&self) -> Self {
        Self {
            accounts: self.accounts.clone(),
            source: self.source.clone(),
            shelf: self.shelf.clone(),
            packing: self.packing.clone(),
            store: self.store.clone(),
            requests: self.requests.clone(),
            clock: self.clock.clone(),
        }
    }
}

/// Who is signed in on this device.
pub trait Session: Clone + Send + Sync + 'static {
    /// The account.
    fn account(&self) -> &Id;
    /// This device, as the shelf knows it.
    fn device(&self) -> &Id;
}

/// The answer to who is signed in.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum WhoIsIn<S> {
    /// This one.
    SignedIn(S),
    /// Nobody. What was published for an account is stopped once it is back.
    Nobody,
    /// It can't be told now, for example because a vault is locked. Nothing is
    /// stopped or forgotten because of it.
    CantTell(Why),
}

/// Who is signed in. The host also calls the publisher's `sign_in_changed` after
/// each sign-in and each sign-out, also one that failed.
pub trait Accounts<H: Host>: Send + Sync {
    /// Who it is now.
    fn current(&self) -> impl Future<Output = WhoIsIn<H::Session>> + Send;
}

/// Why the source couldn't answer. The adapter logs the details.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct SourceUnavailable;

/// The items of this device. The host decides which are wanted, and may decide it apart
/// for each account.
pub trait ItemSource<H: Host>: Send + Sync {
    /// The item's change number, or nothing when it isn't there, isn't this
    /// owner's or isn't to be published. A number never comes back for other
    /// contents.
    fn change_of(
        &self,
        account: &Id,
        owner: &H::Owner,
        item: &Id,
    ) -> impl Future<Output = Result<Option<u64>, SourceUnavailable>> + Send;

    /// The wanted items after `after`, in the order of [`Id`], at most `most`.
    /// Fewer than `most` means that there are no more.
    fn list(
        &self,
        account: &Id,
        owner: &H::Owner,
        after: Option<&Id>,
        most: usize,
    ) -> impl Future<Output = Result<Vec<(Id, u64)>, SourceUnavailable>> + Send;
}

/// Where an entry is: whose, which device's, and for which item.
#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub struct Place {
    /// The account it belongs to.
    pub account: Id,
    /// The device that publishes it.
    pub device: Id,
    /// The item.
    pub item: Id,
}

/// One page of a list, and where the next begins.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Page<T> {
    /// What is on it.
    pub items: Vec<T>,
    /// What to ask for the next page, or nothing after the last.
    pub next: Option<String>,
}

/// A device's open run.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct OpenRun {
    /// The device.
    pub device: Id,
    /// The run.
    pub run: u64,
    /// How many entries it has.
    pub entries: u64,
}

/// What every write of an item names.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Attempt {
    /// The run it belongs to.
    pub run: u64,
    /// The newest try at this item.
    pub attempt: u64,
}

/// The answer to a new attempt.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Begun {
    /// Its number.
    pub attempt: u64,
    /// The newest revision this place ever had. A removal counts as one.
    pub revision: Option<u64>,
}

/// An entry with its revision.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct OnShelf<Entry> {
    /// Counts saves and removals at this place.
    pub revision: u64,
    /// The entry.
    pub entry: Entry,
}

/// An entry in a list.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Listed<Summary> {
    /// Where it is.
    pub place: Place,
    /// Its revision.
    pub revision: u64,
    /// What else the list says.
    pub summary: Summary,
}

/// Why the shelf refused or didn't answer.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ShelfProblem {
    /// It wasn't reached, or its answer was lost. The call may have been done.
    Unreachable,
    /// It answered something that makes no sense, also when what it says it saved
    /// isn't what was sent.
    Malformed,
    /// It asks to be left alone for a while.
    SlowDown(Duration),
    /// It doesn't accept the session.
    SignedOut,
    /// Another run is open for this device, or none.
    AnotherRun,
    /// Something the call named is no longer the newest, such as the attempt, the
    /// revision, a key or a place in a list. Reading again helps.
    Changed,
    /// There is no room.
    Full,
    /// What the call is about isn't there.
    NotThere,
    /// It won't take this item, for the reason named.
    Refused(&'static str),
}

/// A shelf elsewhere that keeps one entry for each item of each device.
///
/// What a shelf must keep to, because the publisher rests on it:
/// - Starting raises the run and opens it. Stopping closes it and removes the
///   device's entries, only when it names the open run.
/// - Beginning raises the attempt. A part or a save counts only with the open run
///   and the newest attempt, and a save also only with the newest revision.
/// - Beginning and saving drop the item's parts that its entry doesn't use, so what
///   was put there in vain takes no room from other items.
/// - Saving and removing raise the revision by one. Revisions never start over.
/// - A removal ends the attempt. Stopping a run ends every attempt in it.
/// - The same request id gets the first answer again for as long as the host's
///   settings say.
/// - A shelf that was put back from a backup gives each open run, and each run it opens
///   later for any device, a number above every one it gave out, also after the backup.
///   It can't know those, so whoever puts it back adds far more than there can have
///   been to every device's count. Revisions count on from older ones then, and don't
///   tell an old entry from a new one. A new run makes the publisher look into all of
///   its entries.
pub trait Shelf<H: Host>: Send + Sync {
    /// Opens a run for the session's device.
    fn start(
        &self,
        session: &H::Session,
        request: &Id,
    ) -> impl Future<Output = Result<u64, ShelfProblem>> + Send;

    /// Closes that run and removes the device's entries.
    fn stop(
        &self,
        session: &H::Session,
        run: u64,
        request: &Id,
    ) -> impl Future<Output = Result<(), ShelfProblem>> + Send;

    /// The open runs of the account's devices.
    fn runs(
        &self,
        session: &H::Session,
        after: Option<&str>,
    ) -> impl Future<Output = Result<Page<OpenRun>, ShelfProblem>> + Send;

    /// Begins an attempt at an item, which ends the one before.
    fn begin(
        &self,
        session: &H::Session,
        place: &Place,
        run: u64,
        request: &Id,
    ) -> impl Future<Output = Result<Begun, ShelfProblem>> + Send;

    /// The entry, or nothing.
    #[allow(clippy::type_complexity)]
    fn entry(
        &self,
        session: &H::Session,
        place: &Place,
    ) -> impl Future<Output = Result<Option<OnShelf<H::Entry>>, ShelfProblem>> + Send;

    /// The account's entries, of one device or of all.
    #[allow(clippy::type_complexity)]
    fn entries(
        &self,
        session: &H::Session,
        device: Option<&Id>,
        after: Option<&str>,
    ) -> impl Future<Output = Result<Page<Listed<H::Summary>>, ShelfProblem>> + Send;

    /// Puts a sealed part there. Putting the same one twice is fine.
    fn put_part(
        &self,
        session: &H::Session,
        place: &Place,
        at: Attempt,
        part: &H::Part,
        sealed: &[u8],
    ) -> impl Future<Output = Result<(), ShelfProblem>> + Send;

    /// Reads a sealed part.
    fn part(
        &self,
        session: &H::Session,
        place: &Place,
        part: &H::Part,
    ) -> impl Future<Output = Result<Vec<u8>, ShelfProblem>> + Send;

    /// Saves the entry over revision `after`, drops parts it doesn't use, and answers
    /// the new revision.
    #[allow(clippy::too_many_arguments)]
    fn save(
        &self,
        session: &H::Session,
        place: &Place,
        at: Attempt,
        after: Option<u64>,
        request: &Id,
        entry: &H::Entry,
    ) -> impl Future<Output = Result<u64, ShelfProblem>> + Send;

    /// Removes the entry when it is still at `revision`.
    fn remove(
        &self,
        session: &H::Session,
        place: &Place,
        revision: u64,
        request: &Id,
    ) -> impl Future<Output = Result<(), ShelfProblem>> + Send;
}

/// Why packing didn't work.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PackingProblem {
    /// Not now, for any item, for example because a vault is locked.
    NotNow(&'static str),
    /// It couldn't be done now. Another item may still work.
    Unavailable(&'static str),
    /// A service behind it asks to be left alone for a while.
    SlowDown(Duration),
    /// Nobody is signed in where it is needed.
    SignedOut,
    /// The item changed or went while it was read. Reading again helps.
    Changed,
    /// This item can't be packed, for the reason named.
    Refused(&'static str),
}

/// An item as it was read, once.
pub struct Plan<H: Host> {
    /// Its change number at that moment.
    pub change: u64,
    /// The snapshot that everything else is made from.
    pub contents: H::Contents,
    /// What to send, most important first. When the shelf is full, later groups
    /// are left out. The first one has to fit.
    pub groups: Vec<Vec<H::Piece>>,
}

/// What an entry was found to say.
pub struct Says<H: Host> {
    /// The change it was made from.
    pub change: u64,
    /// What it holds.
    pub contents: H::Contents,
    /// Its parts, in the entry's order.
    pub parts: Vec<H::Part>,
}

/// Turns an item into sealed parts and a signed entry, and back.
pub trait Packing<H: Host>: Send + Sync {
    /// Whether entries can be sealed at all. Asked before publishing is turned on.
    fn ready(&self) -> impl Future<Output = Result<(), PackingProblem>> + Send;

    /// Chooses what will be held for an item, such as a name for its key. Nothing
    /// is made yet: the engine saves the choice first, so that nothing that was
    /// made is ever forgotten.
    fn hold(
        &self,
        owner: &H::Owner,
        item: &Id,
    ) -> impl Future<Output = Result<H::Held, PackingProblem>> + Send;

    /// Opens what is held, and makes it when it wasn't made yet. Nothing when it
    /// was released or lost; then something new is held.
    fn open(
        &self,
        held: &H::Held,
    ) -> impl Future<Output = Result<Option<H::Key>, PackingProblem>> + Send;

    /// Lets go of what is held. Doing it twice is fine.
    fn release(&self, held: &H::Held) -> impl Future<Output = Result<(), PackingProblem>> + Send;

    /// Whether `key` is what is held.
    fn is_held(&self, held: &H::Held, key: &H::Key) -> bool;

    /// Reads an item once and decides what to send.
    fn plan(
        &self,
        owner: &H::Owner,
        item: &Id,
    ) -> impl Future<Output = Result<Plan<H>, PackingProblem>> + Send;

    /// The bytes of one piece of that snapshot.
    fn read(
        &self,
        contents: &H::Contents,
        piece: &H::Piece,
    ) -> impl Future<Output = Result<Vec<u8>, PackingProblem>> + Send;

    /// The part of an entry sealed with the same key that already holds this piece.
    fn already_there(&self, earlier: &Says<H>, piece: &H::Piece) -> Option<H::Part>;

    /// Seals one piece.
    ///
    /// # Errors
    /// When it can't be sealed.
    fn seal_part(
        &self,
        key: &H::Key,
        place: &Place,
        plain: &[u8],
    ) -> Result<(H::Part, Vec<u8>), PackingProblem>;

    /// Opens one part.
    ///
    /// # Errors
    /// When it isn't what the entry says.
    fn open_part(
        &self,
        key: &H::Key,
        place: &Place,
        part: &H::Part,
        sealed: &[u8],
    ) -> Result<Vec<u8>, PackingProblem>;

    /// The snapshot cut down to the groups that were sent, with their parts in the
    /// order the entry lists them. `sent` has the parts of the first groups of the
    /// plan, in the plan's order.
    fn cut(&self, contents: &H::Contents, sent: &[Vec<H::Part>]) -> (H::Contents, Vec<H::Part>);

    /// Seals and signs the entry for the revision it will have.
    fn seal_entry(
        &self,
        key: &H::Key,
        place: &Place,
        revision: u64,
        contents: &H::Contents,
        parts: &[H::Part],
    ) -> impl Future<Output = Result<H::Entry, PackingProblem>> + Send;

    /// Whether the entry says that it was sealed with exactly this key.
    fn is_sealed_with(&self, entry: &H::Entry, key: &H::Key) -> bool;

    /// Checks who made the entry, for this place and this revision, and only then
    /// opens it. Nothing when it can't be trusted or opened.
    fn check(
        &self,
        place: &Place,
        entry: &OnShelf<H::Entry>,
        key: &H::Key,
    ) -> impl Future<Output = Result<Option<Says<H>>, PackingProblem>> + Send;
}

/// Ids for requests, from the host's randomness.
pub trait Requests: Send + Sync {
    /// A new one, or nothing when there is no randomness now.
    fn new_id(&self) -> Option<Id>;
}

/// Why the store didn't do it. The adapter logs the details.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum StoreProblem {
    /// What is saved isn't what the change was made from.
    Moved,
    /// The request id was used for something else.
    RequestReused,
    /// It couldn't be read or written. A write may have been done.
    Unavailable,
}

/// What the publisher keeps, in the host's own database. [`check_store`] checks an
/// adapter against all of this.
///
/// [`check_store`]: crate::publishing::infrastructure::check_store
pub trait PublisherStore<H: Host>: Send + Sync {
    /// Every account that ever published here.
    #[allow(clippy::type_complexity)]
    fn standings(
        &self,
    ) -> impl Future<Output = Result<Vec<Standing<H::Owner>>, StoreProblem>> + Send;

    /// Saves a standing, what it means for the account's items, the record and the
    /// request in one transaction, and answers the version it got. Refused with
    /// [`StoreProblem::Moved`] unless `before` is the saved version, 0 for none.
    /// `to.version` means nothing here.
    #[allow(clippy::type_complexity)]
    fn change_standing(
        &self,
        change: Changed<Standing<H::Owner>, H::By>,
        facts: Facts,
    ) -> impl Future<Output = Result<u64, StoreProblem>> + Send;

    /// Whether this request was already done. An id that was used for something
    /// else is refused with [`StoreProblem::RequestReused`].
    fn was_asked(
        &self,
        asked: &Asked<H::By>,
    ) -> impl Future<Output = Result<bool, StoreProblem>> + Send;

    /// An item, or [`Item::unknown`] with the version it had when it was last
    /// forgotten. A store that keeps nothing of forgotten items can answer the last
    /// version at which the account forgot any, 0 for never: a write that is late from
    /// before then may not fit.
    fn item(
        &self,
        account: &Id,
        item: &Id,
    ) -> impl Future<Output = Result<Item<H::Held>, StoreProblem>> + Send;

    /// The kept items after `after`, in the order of [`Id`], at most `most`.
    #[allow(clippy::type_complexity)]
    fn items(
        &self,
        account: &Id,
        after: Option<&Id>,
        most: usize,
    ) -> impl Future<Output = Result<Vec<Item<H::Held>>, StoreProblem>> + Send;

    /// Saves an item with its record and answers the version it got. Refused with
    /// [`StoreProblem::Moved`] unless `before` is the version that [`item`](Self::item)
    /// answers now and the account's publishing is on under `run`. Versions come
    /// from one counter for the account that never starts over. An item that
    /// [is empty](Item::is_empty) needn't be kept.
    #[allow(clippy::type_complexity)]
    fn write_item(
        &self,
        account: &Id,
        run: u64,
        change: Changed<Item<H::Held>, H::By>,
    ) -> impl Future<Output = Result<u64, StoreProblem>> + Send;

    /// Records something that didn't happen.
    fn refused(
        &self,
        refused: Refused<H::By>,
    ) -> impl Future<Output = Result<(), StoreProblem>> + Send;

    /// Remembers that this revision was seen, unless a newer one was, and answers
    /// whether it is the newest. It outlives standings and items.
    fn saw(
        &self,
        place: &Place,
        revision: u64,
    ) -> impl Future<Output = Result<bool, StoreProblem>> + Send;

    /// The newest revision seen of each of these places of one device, in any order.
    fn seen(
        &self,
        account: &Id,
        device: &Id,
        items: &[Id],
    ) -> impl Future<Output = Result<Vec<(Id, u64)>, StoreProblem>> + Send;
}
