//! What a session is, how it opens, saves and ends.

use super::append::Reader;
use super::connection::{Connection, Event};
use super::document::{Document, NoRoom};
use super::ports::{
    Access, Answer, Ask, Claimed, Copy, Entry, Host, LogStore, Merge, MergeProblem, Merged, Ports,
    Receipt, StoreProblem,
};
use crate::shared_log::domain::{
    Ended, Growth, Id, Limits, NotReady, PieceProblem, Progress, SessionNumber, WriterId,
};
use std::collections::{BTreeMap, HashMap, HashSet};

/// Why something wasn't done. Nothing was saved, except after [`Ended`](Self::Ended),
/// where a write may have been.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Refusal {
    /// They may not even see it.
    NoAccess,
    /// They may not change it.
    ReadOnly,
    /// The bytes can't be a change here, or are under somebody else's number.
    Invalid,
    /// It rests on changes that aren't here. Joining again brings them together.
    MissingChanges,
    /// It is over a limit.
    TooLarge,
    /// No more connections fit.
    Full,
    /// The session or this connection is over. Join again.
    Ended,
    /// The log is gone for good.
    Removed,
    /// The document changed since the edits were made for it.
    Moved,
    /// The request's id was used for something else.
    RequestReused,
    /// Access or the store couldn't be asked. The session goes on.
    Unavailable,
}

/// Why a log wasn't opened.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum OpenProblem {
    /// The store didn't give it.
    Store(StoreProblem),
    /// What it holds can't be merged.
    Merge(MergeProblem),
}

/// The document as it was at one place, while a log is read.
pub struct At<'a, H: Host> {
    /// The place.
    pub place: u64,
    /// The document there.
    pub doc: &'a <H::Merge as Merge>::Doc,
    /// Who made the change at this place. `None` for a saved copy too.
    pub author: Option<&'a H::Author>,
    /// What the host saved for itself.
    pub state: &'a H::State,
}

/// How much was saved since the last copy.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct SinceCopy {
    /// Changes.
    pub changes: u64,
    /// Their bytes.
    pub bytes: u64,
}

impl SinceCopy {
    fn count(&mut self, bytes: usize) {
        self.changes = self.changes.saturating_add(1);
        self.bytes = self.bytes.saturating_add(bytes as u64);
    }
}

/// The one writer of a log. The host holds it, one caller at a time.
///
/// What is merged here may be ahead of the log when a write isn't confirmed, or when a
/// caller stops waiting for one. The session is over then, everybody joins again, and
/// the next session reads what was saved.
pub struct LogSession<H: Host> {
    pub(super) ports: Ports<H>,
    pub(super) log: Id,
    pub(super) limits: Limits,
    pub(super) number: SessionNumber,
    pub(super) reader: Reader,
    pub(super) progress: Progress,
    pub(super) document: Document<H::Merge>,
    pub(super) holders: HashMap<WriterId, H::Person>,
    /// The numbers the log gave out in this session, its own too.
    pub(super) given: HashSet<WriterId>,
    pub(super) connections: BTreeMap<WriterId, Connection<H>>,
    since_copy: SinceCopy,
}

impl<H: Host> std::fmt::Debug for LogSession<H> {
    fn fmt(&self, out: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        out.debug_struct("LogSession")
            .field("log", &self.log)
            .field("number", &self.number)
            .field("progress", &self.progress)
            .finish_non_exhaustive()
    }
}

/// What goes with a write.
pub(super) struct Save<H: Host> {
    pub(super) change: Option<Vec<u8>>,
    pub(super) author: Option<H::Author>,
    pub(super) answers: Option<(H::Person, Id, [u8; 32])>,
    pub(super) fact: H::Fact,
}

impl<H: Host> LogSession<H> {
    /// Claims a log and reads it. `see` is shown the document at the saved copy, or empty
    /// at place 0 when there is none, and at each place after it, because the text there
    /// can't be had later. Returns what the host saved for itself too.
    ///
    /// Ask first whether whoever wants it may see it: a claim ends the session before.
    ///
    /// # Errors
    /// When it can't be read. Nothing is open then.
    pub async fn open(
        ports: Ports<H>,
        log: Id,
        limits: Limits,
        mut see: impl FnMut(At<'_, H>),
    ) -> Result<(Self, H::State), OpenProblem> {
        let claimed = ports.store.claim(&log).await.map_err(OpenProblem::Store)?;
        let Claimed {
            session: number,
            writer,
            copy,
            changes,
            state,
        } = claimed;
        let open = Document::open(ports.merge.clone(), writer);
        let mut document = open.map_err(OpenProblem::Merge)?;
        let copied = copy.as_ref().map_or(0, |copy| copy.through);
        let mut progress = Progress::from_copy(copied);
        if let Some(copy) = copy {
            let merged = document.doc_mut().merge(&copy.bytes);
            merged.map_err(OpenProblem::Merge)?;
        }
        see(At {
            place: copied,
            doc: document.doc(),
            author: None,
            state: &state,
        });
        let mut since_copy = SinceCopy::default();
        for change in &changes {
            if !progress.reads(change.place) {
                return Err(OpenProblem::Store(StoreProblem::Corrupt));
            }
            let merged = document.doc_mut().merge(&change.bytes);
            merged.map_err(OpenProblem::Merge)?;
            since_copy.count(change.bytes.len());
            see(At {
                place: change.place,
                doc: document.doc(),
                author: change.author.as_ref(),
                state: &state,
            });
        }
        document.measure().map_err(OpenProblem::Merge)?;
        let session = Self {
            ports,
            log,
            limits,
            number,
            reader: Reader::new(),
            progress,
            document,
            holders: HashMap::new(),
            given: HashSet::from([writer]),
            connections: BTreeMap::new(),
            since_copy,
        };
        Ok((session, state))
    }

    /// Which session this is. The next one has another number.
    pub fn number(&self) -> SessionNumber {
        self.number
    }

    /// The end of the log.
    pub fn place(&self) -> u64 {
        self.progress.place()
    }

    /// Why the session is over, if it is.
    pub fn ended(&self) -> Option<Ended> {
        self.progress.ended()
    }

    /// Whether it still takes anything. A session whose last write was given up on
    /// ends here.
    ///
    /// # Errors
    /// [`Refusal::Ended`], or [`Refusal::Removed`] when the log is gone.
    pub fn ready(&mut self) -> Result<(), Refusal> {
        match self.progress.ready() {
            Ok(()) => Ok(()),
            Err(NotReady::Unconfirmed) => {
                self.end(Ended::Reload);
                Err(Refusal::Ended)
            }
            Err(NotReady::Ended(Ended::Removed)) => Err(Refusal::Removed),
            Err(NotReady::Ended(_)) => Err(Refusal::Ended),
        }
    }

    /// Ends the session and tells everybody. The first reason stays.
    pub fn end(&mut self, why: Ended) {
        let why = self.progress.end(why);
        self.disconnect_all(why);
    }

    /// What a document with the state `have` lacks.
    ///
    /// # Errors
    /// When `have` can't be read, or the session is over.
    pub fn lacking(&mut self, have: &[u8]) -> Result<Vec<u8>, Refusal> {
        self.ready()?;
        let lacking = self.document.doc().lacking(Some(have));
        lacking.map_err(|problem| self.refuse(problem))
    }

    /// How much a new session would have to read again.
    pub fn since_copy(&self) -> SinceCopy {
        self.since_copy
    }

    /// Saves the merged state in place of the changes, with the host's fact. The text
    /// at earlier places can't be had after it, so ask for it only when nothing is owed
    /// there. Returns false when there was nothing to copy.
    ///
    /// # Errors
    /// When it wasn't confirmed. The session is over then.
    pub async fn save_copy(&mut self, fact: H::Fact) -> Result<bool, Refusal> {
        self.ready()?;
        if !self.progress.has_uncopied() {
            return Ok(false);
        }
        let state = self.document.doc().lacking(None);
        let copy = Copy {
            through: self.progress.place(),
            bytes: state.map_err(|problem| self.refuse(problem))?,
        };
        self.progress.saves();
        let store = &self.ports.store;
        let saved = store.save_copy(&self.log, self.number, copy, fact).await;
        saved.map_err(|problem| self.fail(problem))?;
        self.progress.copied();
        self.since_copy = SinceCopy::default();
        Ok(true)
    }

    pub(super) async fn save(&mut self, save: Save<H>) -> Result<u64, Refusal> {
        let place = if save.change.is_some() {
            self.next_place()?
        } else {
            self.progress.place()
        };
        let bytes = save.change.as_ref().map(Vec::len);
        let answers = save.answers.map(|(person, request, asked)| {
            let receipt = Receipt { place, asked };
            (person, request, receipt)
        });
        let entry = Entry {
            place,
            change: save.change,
            author: save.author,
            answers,
            fact: save.fact,
        };
        self.progress.saves();
        let store = &self.ports.store;
        let saved = store.write(&self.log, self.number, entry).await;
        saved.map_err(|problem| self.fail(problem))?;
        self.progress.saved(place);
        if let Some(bytes) = bytes {
            self.since_copy.count(bytes);
        }
        Ok(place)
    }

    pub(super) fn next_place(&self) -> Result<u64, Refusal> {
        self.progress.next_place().ok_or(Refusal::TooLarge)
    }

    pub(super) fn make_room(
        &mut self,
        adds: Growth,
        step: impl FnOnce(&mut <H::Merge as Merge>::Doc) -> Result<Option<Vec<u8>>, MergeProblem>,
    ) -> Result<(), Refusal> {
        let room = self.document.make_room(&self.limits, adds, step);
        room.map_err(|refused| match refused {
            NoRoom::TooLarge => Refusal::TooLarge,
            NoRoom::Problem(problem) => self.refuse(problem),
        })
    }

    pub(super) async fn may(&mut self, caller: &H::Caller, ask: Ask) -> Result<bool, Refusal> {
        match self.ports.access.may(&self.log, caller, ask).await {
            Answer::Yes => Ok(true),
            Answer::No => Ok(false),
            Answer::Removed => {
                self.end(Ended::Removed);
                Err(Refusal::Removed)
            }
            Answer::Unknown => Err(Refusal::Unavailable),
        }
    }

    pub(super) fn fail(&mut self, problem: StoreProblem) -> Refusal {
        if problem == StoreProblem::Removed {
            self.end(Ended::Removed);
            return Refusal::Removed;
        }
        self.end(Ended::Reload);
        Refusal::Ended
    }

    pub(super) fn refuse(&mut self, problem: MergeProblem) -> Refusal {
        match problem {
            MergeProblem::Malformed | MergeProblem::OtherContent => Refusal::Invalid,
            MergeProblem::MissingChanges => Refusal::MissingChanges,
            MergeProblem::Broken => {
                self.end(Ended::Reload);
                Refusal::Ended
            }
        }
    }

    pub(super) fn show(
        &mut self,
        place: u64,
        change: Vec<u8>,
        by: Option<H::Author>,
        from: Option<WriterId>,
    ) {
        let change = change.into();
        self.tell(&Event::Changed { place, change, by }, from);
    }

    pub(super) fn tell(&mut self, event: &Event<H::Author>, from: Option<WriterId>) {
        let others = self.connections.iter_mut();
        let others = others.filter(|(id, _)| Some(**id) != from);
        let behind = others.filter_map(|(id, one)| (!one.out.send(event.clone())).then_some(*id));
        let behind: Vec<WriterId> = behind.collect();
        for id in behind {
            self.disconnect(id, Ended::Behind);
        }
    }

    pub(super) fn show_presence(&mut self, from: WriterId, event: &Event<H::Author>) {
        let others = self.connections.iter_mut();
        let others = others.filter(|(id, _)| **id != from);
        for (_, other) in others {
            other.out.show(event.clone());
        }
    }
}

impl From<PieceProblem> for Refusal {
    fn from(problem: PieceProblem) -> Self {
        match problem {
            PieceProblem::Gap => Self::Invalid,
            PieceProblem::TooLarge => Self::TooLarge,
        }
    }
}
