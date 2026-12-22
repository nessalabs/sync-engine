//! What a host adds so that a [`ShelfReader`](super::ShelfReader) can show what the
//! account's other devices published.

use super::changes::Why;
use super::ports::{Host, Listed, OnShelf, PackingProblem, Place, Says};
use std::future::Future;
use std::ops::Range;
use std::sync::Arc;

/// Something that was opened, and the key that opened it.
pub struct Opened<H: Host, T> {
    /// The key the entry names. The reader holds it for the next entry that names it.
    pub key: Arc<H::Key>,
    /// What it holds.
    pub what: T,
}

/// Where one file is in an entry.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct FileInEntry {
    /// Which of the entry's parts hold it, in order.
    pub parts: Range<usize>,
    /// Its size.
    pub bytes: u64,
    /// The size of each of its parts. Only the last one may be smaller.
    pub part_bytes: u64,
}

/// Opens what another device published.
pub trait Opening<H: Host>: Send + Sync + 'static {
    /// Names a key, as an entry does.
    type KeyName: PartialEq + Send + Sync + 'static;
    /// What a list shows of an entry.
    type Row: Send;
    /// Names one file in an entry.
    type File: Sync;

    /// Whether what was asked for in the session `before` may still be shown in `now`,
    /// and what is held from then may be used. Both are of the same account. It may not
    /// after another sign-in, or when what locks the keys was locked meanwhile.
    ///
    /// # Errors
    /// Why it may not.
    fn may_go_on(&self, before: &H::Session, now: &H::Session) -> Result<(), Why>;

    /// The key that an entry in a list names.
    fn key_of_listed(&self, summary: &H::Summary) -> Self::KeyName;

    /// The key that an entry names.
    fn key_of(&self, entry: &H::Entry) -> Self::KeyName;

    /// Checks who made the entry, for its place and its revision. Only then finds its
    /// key, which is `known` when that is given, and opens what the list says. Nothing
    /// when it can't be trusted or opened.
    #[allow(clippy::type_complexity)]
    fn open_listed(
        &self,
        listed: &Listed<H::Summary>,
        known: Option<Arc<H::Key>>,
    ) -> impl Future<Output = Result<Option<Opened<H, Self::Row>>, PackingProblem>> + Send;

    /// The same for a whole entry. What it says has to fit its parts.
    #[allow(clippy::type_complexity)]
    fn open_entry(
        &self,
        place: &Place,
        entry: &OnShelf<H::Entry>,
        known: Option<Arc<H::Key>>,
    ) -> impl Future<Output = Result<Option<Opened<H, Says<H>>>, PackingProblem>> + Send;

    /// Where a file is, or nothing when the entry doesn't have it.
    fn find(&self, says: &Says<H>, file: &Self::File) -> Option<FileInEntry>;
}
