//! What a session needs from its host. [`Host`] collects the ports with the host's
//! own types, which the engine carries and can't read.

use crate::carried::Carried;
use crate::shared_log::domain::{Growth, Id, SessionNumber, WriterId};
use std::future::Future;
use std::sync::Arc;

/// A host: its own types, and its adapters.
pub trait Host: Send + Sync + Sized + 'static {
    /// Whose access is asked for.
    type Caller: Carried;
    /// Who holds a writer number. One person may come from several places.
    type Person: Carried + Eq;
    /// Who made a change, as it is saved and shown.
    type Author: Carried + PartialEq;
    /// What the host saves with a write, such as that a version is owed there.
    type Fact: Send + Sync + 'static;
    /// What the host reads back when a log is opened.
    type State: Send;

    /// See [`LogStore`].
    type Store: LogStore<Self>;
    /// See [`Access`].
    type Access: Access<Self>;
    /// See [`Merge`].
    type Merge: Merge;
}

/// A host's adapters.
pub struct Ports<H: Host> {
    /// Where logs are saved.
    pub store: Arc<H::Store>,
    /// Who may do what.
    pub access: Arc<H::Access>,
    /// How changes come together.
    pub merge: Arc<H::Merge>,
}

impl<H: Host> Clone for Ports<H> {
    fn clone(&self) -> Self {
        Self {
            store: self.store.clone(),
            access: self.access.clone(),
            merge: self.merge.clone(),
        }
    }
}

/// Why the store didn't do something.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum StoreProblem {
    /// The log was removed, for good.
    Removed,
    /// A newer session claimed the log.
    Superseded,
    /// What was asked or what is saved doesn't add up.
    Corrupt,
    /// It couldn't be reached, or its answer was lost.
    Unavailable,
}

/// A change as it is saved.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Change<Author> {
    /// Its place in the log. The first is 1.
    pub place: u64,
    /// Its bytes, for the merge.
    pub bytes: Vec<u8>,
    /// Who made it. `None` when nobody did, such as for the first text.
    pub author: Option<Author>,
}

/// The merged state up to a place, saved instead of the changes before it.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Copy {
    /// The last place it holds.
    pub through: u64,
    /// The state, for the merge.
    pub bytes: Vec<u8>,
}

/// A log as a new session finds it.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Claimed<Author, State> {
    /// The new session. Writes of all earlier ones are refused from now on.
    pub session: SessionNumber,
    /// A new number the session itself writes under. Nobody holds it.
    pub writer: WriterId,
    /// The last saved copy.
    pub copy: Option<Copy>,
    /// Every change after it, in order.
    pub changes: Vec<Change<Author>>,
    /// What the host saved for itself.
    pub state: State,
}

/// That a request was done.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Receipt {
    /// Where it was saved.
    pub place: u64,
    /// A digest of what was asked.
    pub asked: [u8; 32],
}

/// One write. All of it is saved, or nothing.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Entry<Person, Author, Fact> {
    /// The end of the log after this write: one further when there is a change.
    pub place: u64,
    /// The change, for the merge.
    pub change: Option<Vec<u8>>,
    /// Who made it.
    pub author: Option<Author>,
    /// Which request of whom it answers. Its receipt outlives the change.
    pub answers: Option<(Person, Id, Receipt)>,
    /// What the host adds.
    pub fact: Fact,
}

/// Keeps logs. Every call that takes a session is refused when a newer one claimed the
/// log, also when the call arrives late. A removed log stays removed.
///
/// No session outlives a store that was put back to an earlier moment: a session number
/// goes back with it and could be given out again. A host that puts a store back only
/// while nothing runs on it has this already. Otherwise every session from before must be
/// refused.
///
/// [`check_store`](crate::shared_log::infrastructure::check_store) runs a store
/// through this.
pub trait LogStore<H: Host>: Send + Sync + 'static {
    /// Gives the log to a new session and reads it, in one step. A log that never was
    /// is empty.
    fn claim(
        &self,
        log: &Id,
    ) -> impl Future<Output = Result<Claimed<H::Author, H::State>, StoreProblem>> + Send;

    /// Saves one write. Refuses one that isn't at the end of the log.
    fn write(
        &self,
        log: &Id,
        session: SessionNumber,
        entry: Entry<H::Person, H::Author, H::Fact>,
    ) -> impl Future<Output = Result<(), StoreProblem>> + Send;

    /// Saves a copy with the host's fact, and drops the changes it holds. Refuses one
    /// that wasn't taken at the end of the log. Receipts and writers stay. The changes
    /// take their authors with them, so the host puts in `fact` what it still needs.
    fn save_copy(
        &self,
        log: &Id,
        session: SessionNumber,
        copy: Copy,
        fact: H::Fact,
    ) -> impl Future<Output = Result<(), StoreProblem>> + Send;

    /// The receipt of this person's request.
    fn receipt(
        &self,
        log: &Id,
        person: &H::Person,
        request: &Id,
    ) -> impl Future<Output = Result<Option<Receipt>, StoreProblem>> + Send;

    /// A number for this person that nobody ever had, below
    /// [`FIRST_OUTSIDE_WRITER`](crate::shared_log::domain::FIRST_OUTSIDE_WRITER). This and
    /// the number of a claim stay new when the store was put back to an earlier moment,
    /// from a backup or by a power cut. A counter goes back with it, so draw them at
    /// random and check them against the ones that are known. Two texts under one number
    /// can never be brought together again.
    fn new_writer(
        &self,
        log: &Id,
        session: SessionNumber,
        person: &H::Person,
    ) -> impl Future<Output = Result<WriterId, StoreProblem>> + Send;

    /// Gives an outside number to this person unless somebody holds it. Returns who
    /// holds it now.
    fn hold_writer(
        &self,
        log: &Id,
        session: SessionNumber,
        writer: WriterId,
        person: &H::Person,
    ) -> impl Future<Output = Result<H::Person, StoreProblem>> + Send;

    /// Who holds a number.
    fn holder(
        &self,
        log: &Id,
        writer: WriterId,
    ) -> impl Future<Output = Result<Option<H::Person>, StoreProblem>> + Send;

    /// Removes a log for good, also one that never was. A later claim is refused.
    fn remove(&self, log: &Id) -> impl Future<Output = Result<(), StoreProblem>> + Send;
}

/// What somebody wants to do.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub enum Ask {
    /// See the document.
    Read,
    /// Change it.
    Write,
}

/// What access says.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Answer {
    /// They may.
    Yes,
    /// They may not.
    No,
    /// Nobody may any more: the log is gone for good. The session ends for everybody.
    Removed,
    /// It can't be told now.
    Unknown,
}

/// Decides who may do what. The engine asks each time and keeps no answer.
pub trait Access<H: Host>: Send + Sync + 'static {
    /// Whether this caller may do it now.
    fn may(&self, log: &Id, caller: &H::Caller, ask: Ask) -> impl Future<Output = Answer> + Send;
}

/// Why a merge didn't take something. The document is as it was, except when it is
/// broken.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum MergeProblem {
    /// It can't be read.
    Malformed,
    /// It rests on changes that aren't here.
    MissingChanges,
    /// It holds something this document may not have.
    OtherContent,
    /// The document can't be used any more.
    Broken,
}

/// What a change would bring that isn't here yet.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct Inspected {
    /// Whose new parts are in it.
    pub writers: Vec<WriterId>,
    /// The most it adds.
    pub adds: Growth,
}

/// Makes documents whose changes can be merged in any order.
pub trait Merge: Send + Sync + 'static {
    /// The document.
    type Doc: Merged;

    /// An empty document. Edits made in it are made under `writer`.
    ///
    /// # Errors
    /// When none can be made.
    fn open(&self, writer: WriterId) -> Result<Self::Doc, MergeProblem>;
}

/// A document that changes are merged into. Whoever merged the same changes has the
/// same content, in whatever order they came.
pub trait Merged: Sized + Send + Sync + 'static {
    /// One edit of the content.
    type Edit: Send + Sync;

    /// How many bytes the content has.
    fn content_bytes(&self) -> usize;

    /// What is merged here, for [`lacking`](Self::lacking) of another document.
    fn state(&self) -> Vec<u8>;

    /// What somebody with the state `have` lacks. Everything, without one.
    ///
    /// # Errors
    /// When `have` can't be read.
    fn lacking(&self, have: Option<&[u8]>) -> Result<Vec<u8>, MergeProblem>;

    /// What is here and not in `other`, or `None`. Unlike [`lacking`](Self::lacking) it
    /// leaves out every deletion that `other` has, so its size doesn't grow with all that
    /// was ever deleted.
    ///
    /// # Errors
    /// When one of the documents can't be read.
    fn missing_in(&self, other: &Self) -> Result<Option<Vec<u8>>, MergeProblem>;

    /// Looks at a change and takes nothing.
    ///
    /// # Errors
    /// When it couldn't be merged.
    fn inspect(&self, change: &[u8]) -> Result<Inspected, MergeProblem>;

    /// Takes a change. Returns what of it was new.
    ///
    /// # Errors
    /// When it isn't taken.
    fn merge(&mut self, change: &[u8]) -> Result<Option<Vec<u8>>, MergeProblem>;

    /// Does edits in order. Returns the change they make, if they make one.
    ///
    /// # Errors
    /// When one of them doesn't fit the content. None of them is done then.
    fn edit(&mut self, edits: &[Self::Edit]) -> Result<Option<Vec<u8>>, MergeProblem>;

    /// The most that edits add.
    fn size_of(edits: &[Self::Edit]) -> Growth;

    /// Whether both show the same.
    fn same_content(&self, other: &Self) -> bool;
}
