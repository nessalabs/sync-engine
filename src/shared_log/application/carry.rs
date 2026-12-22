//! Keeping a log and a room elsewhere the same, for people who can reach only the room.

use super::ports::{Copy, Merge, MergeProblem, Merged};
use crate::shared_log::domain::{
    Contradiction, Id, Next, Numbers, RoomPlace, Start, Welcome, WhyReplace, WriterId,
};
use std::sync::Arc;

const NOBODY: WriterId = WriterId::new(0);

/// Why the carrier can't go on.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CarryProblem {
    /// What the room said, or what was done here, doesn't add up. Begin with a new
    /// carrier.
    Contradiction,
    /// A document can't be opened or read.
    Merge(MergeProblem),
}

impl From<Contradiction> for CarryProblem {
    fn from(_: Contradiction) -> Self {
        Self::Contradiction
    }
}

impl From<MergeProblem> for CarryProblem {
    fn from(problem: MergeProblem) -> Self {
        Self::Merge(problem)
    }
}

/// What a change from the room turned out to be.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Content<'a> {
    /// The log took it, or had it already.
    Taken(&'a [u8]),
    /// It has a number but changes nothing in the document.
    Nothing,
    /// It can't be opened, or the log refused it for good.
    Unfit,
}

/// Why the room didn't take our change.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum TurnedDown {
    /// Not now. The same change goes out again.
    Later,
    /// It is too large, so the room's whole content is replaced.
    TooLarge,
}

/// What came of comparing the log with the room.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Made {
    /// Something is still to be read or answered first.
    NotNow,
    /// Both sides are the same.
    Same,
    /// There is a change to [`send`](Carry::send).
    Change,
    /// No change can bring them together. See [`replacement`](Carry::replacement).
    MustReplace,
}

/// The log's content, for the room to take in place of everything it holds.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Replacement {
    /// Where the room was when it was read. The room may take the content only while it
    /// is still exactly there, or it would lose what came since.
    pub at: RoomPlace,
    /// Why.
    pub why: WhyReplace,
    /// The content.
    pub content: Vec<u8>,
}

struct Ours {
    request: Id,
    change: Vec<u8>,
}

/// Carries a log's changes to a room elsewhere and back. The room numbers its changes
/// and may be unable to read them.
///
/// It says what to do and does no I/O. It holds the mirror, which is the document as the
/// room has it, and at most one change of ours that has no number yet. All of it is
/// memory: a new carrier begins from the room again and gets to the same end.
pub struct Carry<M: Merge> {
    merge: Arc<M>,
    numbers: Numbers,
    mirror: M::Doc,
    ours: Option<Ours>,
}

impl<M: Merge> std::fmt::Debug for Carry<M> {
    fn fmt(&self, out: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        out.debug_struct("Carry")
            .field("numbers", &self.numbers)
            .finish_non_exhaustive()
    }
}

impl<M: Merge> Carry<M> {
    /// A carrier that knows nothing of its room yet.
    ///
    /// # Errors
    /// When no document can be opened.
    pub fn new(merge: Arc<M>) -> Result<Self, CarryProblem> {
        Ok(Self {
            mirror: merge.open(NOBODY)?,
            merge,
            numbers: Numbers::new(),
            ours: None,
        })
    }

    /// Up to where the room was read, to tell it when joining. `None` before the first
    /// time.
    pub fn place(&self) -> Option<RoomPlace> {
        self.numbers.place()
    }

    /// The state of the document as the room has it. The host joins the log with it, and
    /// so hears of everything the room lacks.
    pub fn state(&self) -> Vec<u8> {
        self.mirror.state()
    }

    /// The room let us in. When it started over, nothing from before counts.
    ///
    /// # Errors
    /// When it left something out, or a connection before this one was never
    /// [left](Self::left).
    pub fn joined(&mut self, welcome: Welcome) -> Result<Start, CarryProblem> {
        let fresh = self.merge.open(NOBODY)?;
        let (start, still_counts) = self.numbers.joined(welcome)?;
        if !still_counts {
            self.ours = None;
            self.mirror = fresh;
        }
        Ok(start)
    }

    /// The room's saved copy was read. Give its content once the log took it, and `None`
    /// when it can't be opened or the log refused it for good.
    ///
    /// # Errors
    /// When no copy was to be loaded.
    pub fn loaded(&mut self, copy: Option<&[u8]>) -> Result<(), CarryProblem> {
        if !self.numbers.is_loading() {
            return Err(CarryProblem::Contradiction);
        }
        self.mirror = self.merge.open(NOBODY)?;
        let fits = copy.is_some_and(|copy| self.reflect(copy));
        self.numbers.loaded(fits);
        Ok(())
    }

    /// What to do with the change that has this number.
    pub fn next(&self, order: u64) -> Next {
        self.numbers.next(order)
    }

    /// The change with this number was dealt with. Give it to the log first: what is
    /// taken here is never read again. Returns whether it fits. If not, the rest is read
    /// on, and then the room's content is replaced.
    ///
    /// # Errors
    /// When it isn't [the next one](Next::Take).
    pub fn took(&mut self, order: u64, content: Content<'_>) -> Result<bool, CarryProblem> {
        if self.next(order) != Next::Take {
            return Err(CarryProblem::Contradiction);
        }
        let fits = match content {
            Content::Taken(change) => self.reflect(change),
            Content::Nothing => true,
            Content::Unfit => false,
        };
        self.numbers.took(order, fits);
        Ok(fits)
    }

    fn reflect(&mut self, change: &[u8]) -> bool {
        self.mirror.merge(change).is_ok()
    }

    /// Whether this is the request of our change that has no number yet. Check who sent
    /// it too: anybody in the room can use the same id.
    pub fn is_ours(&self, request: &Id) -> bool {
        self.ours
            .as_ref()
            .is_some_and(|ours| ours.request == *request)
    }

    /// Our change got this number, as the answer or as a change that came back. On a
    /// [`Next::Gap`] join again. It still waits then.
    pub fn placed(&mut self, order: u64, request: &Id) -> Next {
        if !self.is_ours(request) {
            return Next::Gap;
        }
        let next = self.next(order);
        if next == Next::Gap {
            return next;
        }
        if let Some(ours) = self.ours.take() {
            if next == Next::Take {
                let fits = self.reflect(&ours.change);
                self.numbers.took(order, fits);
            }
        }
        self.numbers.answered();
        next
    }

    /// The room didn't take our change. Another request's refusal does nothing.
    pub fn turned_down(&mut self, request: &Id, why: TurnedDown) {
        if !self.is_ours(request) {
            return;
        }
        match why {
            TurnedDown::Later => self.numbers.not_placed(),
            TurnedDown::TooLarge => {
                self.ours = None;
                self.numbers.answered();
                self.numbers.must_replace(WhyReplace::TooLarge);
            }
        }
    }

    /// Whether everything the room had was read, nothing of ours waits, and nothing has
    /// to be replaced. Both sides are the same then once [`make`](Self::make) says so.
    pub fn is_even(&self) -> bool {
        self.numbers.may_make()
    }

    /// Whether everything the room had was read.
    pub fn is_at_the_end(&self) -> bool {
        self.numbers.is_at_the_end()
    }

    /// Compares the log with the room, and makes one change of all that the room lacks.
    /// `request` names it for good, and `most_bytes` is the largest the room takes.
    ///
    /// # Errors
    /// When the log's document can't be read.
    pub fn make(
        &mut self,
        log: &M::Doc,
        request: Id,
        most_bytes: usize,
    ) -> Result<Made, CarryProblem> {
        if !self.numbers.may_make() {
            return Ok(Made::NotNow);
        }
        let Some(change) = log.missing_in(&self.mirror)? else {
            if self.mirror.same_content(log) {
                return Ok(Made::Same);
            }
            self.numbers.must_replace(WhyReplace::Differs);
            return Ok(Made::MustReplace);
        };
        if change.len() > most_bytes {
            self.numbers.must_replace(WhyReplace::TooLarge);
            return Ok(Made::MustReplace);
        }
        self.ours = Some(Ours { request, change });
        self.numbers.made();
        Ok(Made::Change)
    }

    /// Our change, when it is to go out now. It keeps its request each time, so the room
    /// takes it once.
    pub fn send(&mut self) -> Option<(&Id, &[u8])> {
        let ours = self.ours.as_ref()?;
        self.numbers
            .sends()
            .then_some((&ours.request, &ours.change))
    }

    /// The room's content as a saved copy for it, made from the mirror. Never from the
    /// log, which can have more than the room. `None` when what the room has isn't known.
    ///
    /// # Errors
    /// When the mirror can't be read.
    pub fn copy(&self) -> Result<Option<Copy>, CarryProblem> {
        let Some(through) = self.numbers.copies() else {
            return Ok(None);
        };
        let bytes = self.mirror.lacking(None)?;
        Ok(Some(Copy { through, bytes }))
    }

    /// Why the room's content has to be replaced, once everything in it was read.
    pub fn must_replace(&self) -> Option<WhyReplace> {
        self.numbers.replaces()
    }

    /// The log's whole content for the room, when it has to be replaced. Whether the room
    /// took it or not, [leave](Self::left) and join again. The room is somewhere else
    /// then, or this is asked for again.
    ///
    /// # Errors
    /// When the log's document can't be read.
    pub fn replacement(&self, log: &M::Doc) -> Result<Option<Replacement>, CarryProblem> {
        let (Some(why), Some(at)) = (self.must_replace(), self.place()) else {
            return Ok(None);
        };
        let content = log.lacking(None)?;
        Ok(Some(Replacement { at, why, content }))
    }

    /// The connection is over. Our change stays and goes out again.
    pub fn left(&mut self) {
        self.numbers.left();
    }
}
