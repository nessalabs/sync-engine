//! What the host itself writes: edits of its own, and facts about a place.

use super::ports::{Ask, Host, LogStore, Merge, Merged};
use super::session::{LogSession, Refusal, Save};
use crate::shared_log::domain::Id;
use sha2::{Digest, Sha256};
use std::sync::atomic::{AtomicU64, Ordering};

/// Tells sessions apart here, also those of different logs, whose own numbers can be
/// the same.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) struct Reader(u64);

impl Reader {
    pub(super) fn new() -> Self {
        static LAST: AtomicU64 = AtomicU64::new(0);
        Self(LAST.fetch_add(1, Ordering::Relaxed))
    }
}

/// The document at one place in one session. What was worked out from it is refused
/// once the document moved on, and by any other session.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Seen {
    reader: Reader,
    place: u64,
}

impl Seen {
    /// The place.
    pub fn place(&self) -> u64 {
        self.place
    }
}

/// A request that may be asked again after its answer was lost.
#[derive(Clone, Copy, Debug)]
pub struct Asked<'a, Person> {
    /// Who asks. Ids of two people don't meet.
    pub person: &'a Person,
    /// The request's id, the same each time.
    pub request: &'a Id,
    /// What is asked, in any stable form. The engine keeps a digest of it.
    pub what: &'a [u8],
}

impl<Person> Asked<'_, Person> {
    /// What a [`Receipt`](super::ports::Receipt) keeps of it, for a host that compares
    /// one itself.
    pub fn digest(&self) -> [u8; 32] {
        Sha256::digest(self.what).into()
    }
}

/// Why the host may write.
#[derive(Clone, Copy, Debug)]
pub enum Permission<'a, Caller> {
    /// Access is asked for this caller.
    Ask(&'a Caller),
    /// The host holds it itself for as long as the call runs.
    Held,
}

/// Edits the host makes to the document itself.
pub struct Written<H: Host> {
    /// The document they were made for.
    pub seen: Seen,
    /// The edits, in order.
    pub edits: Vec<<<H::Merge as Merge>::Doc as Merged>::Edit>,
    /// Who made them, if anybody did.
    pub author: Option<H::Author>,
    /// What is saved with them.
    pub fact: H::Fact,
}

/// Where a write is.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Appended {
    /// Its place in the log. Edits that change nothing keep the place before.
    pub place: u64,
    /// It was saved by an earlier try, and nothing was written now.
    pub was_there: bool,
}

impl<H: Host> LogSession<H> {
    /// The document, and what names it as it is now.
    ///
    /// # Errors
    /// When the session is over. What is merged here may not be saved then.
    pub fn read(&mut self) -> Result<(Seen, &<H::Merge as Merge>::Doc), Refusal> {
        self.ready()?;
        Ok((self.seen(), self.document.doc()))
    }

    fn seen(&self) -> Seen {
        Seen {
            reader: self.reader,
            place: self.progress.place(),
        }
    }

    fn is_still(&self, seen: Seen) -> Result<(), Refusal> {
        if seen != self.seen() {
            return Err(Refusal::Moved);
        }
        Ok(())
    }

    /// Where this request was saved, if it was. Ask it before working out edits.
    ///
    /// # Errors
    /// When they may not write, or the id was used for something else.
    pub async fn answered(
        &mut self,
        permission: Permission<'_, H::Caller>,
        asked: &Asked<'_, H::Person>,
    ) -> Result<Option<u64>, Refusal> {
        self.ready()?;
        self.permit(permission).await?;
        self.receipt(asked).await
    }

    async fn permit(&mut self, permission: Permission<'_, H::Caller>) -> Result<(), Refusal> {
        match permission {
            Permission::Ask(caller) if !self.may(caller, Ask::Write).await? => {
                Err(Refusal::ReadOnly)
            }
            Permission::Ask(_) | Permission::Held => Ok(()),
        }
    }

    async fn receipt(&self, asked: &Asked<'_, H::Person>) -> Result<Option<u64>, Refusal> {
        let store = &self.ports.store;
        let receipt = store.receipt(&self.log, asked.person, asked.request).await;
        match receipt.map_err(|_| Refusal::Unavailable)? {
            None => Ok(None),
            Some(receipt) if receipt.asked == asked.digest() => Ok(Some(receipt.place)),
            Some(_) => Err(Refusal::RequestReused),
        }
    }

    /// Does the host's edits, saves them with its fact, and shows them to everybody. The
    /// same request is done once and gets its first place again. Edits that change
    /// nothing save the fact and the receipt alone.
    ///
    /// # Errors
    /// When nothing is written. After [`Refusal::Ended`] it may have been saved, and the
    /// same request tells.
    pub async fn append(
        &mut self,
        asked: Option<Asked<'_, H::Person>>,
        permission: Permission<'_, H::Caller>,
        written: Written<H>,
    ) -> Result<Appended, Refusal> {
        self.ready()?;
        self.permit(permission).await?;
        if let Some(asked) = &asked {
            if let Some(place) = self.receipt(asked).await? {
                return Ok(Appended {
                    place,
                    was_there: true,
                });
            }
        }
        let Written {
            seen,
            edits,
            author,
            fact,
        } = written;
        self.is_still(seen)?;
        self.next_place()?;
        let adds = <H::Merge as Merge>::Doc::size_of(&edits);
        self.make_room(adds, |trial| trial.edit(&edits))?;
        let change = self.document.doc_mut().edit(&edits);
        let change = change.map_err(|problem| self.refuse(problem))?;
        let save = Save {
            change: change.clone(),
            author: author.clone(),
            answers: asked.map(|one| (one.person.clone(), one.request.clone(), one.digest())),
            fact,
        };
        let place = self.save(save).await?;
        if let Some(change) = change {
            self.show(place, change, author, None);
        }
        Ok(Appended {
            place,
            was_there: false,
        })
    }

    /// Saves a fact of the host's about the document as it saw it, such as that a
    /// version is owed there.
    ///
    /// # Errors
    /// [`Refusal::Moved`] when the document moved on. When it wasn't confirmed the
    /// session is over.
    pub async fn settle(&mut self, seen: Seen, fact: H::Fact) -> Result<(), Refusal> {
        self.ready()?;
        self.is_still(seen)?;
        let save = Save {
            change: None,
            author: None,
            answers: None,
            fact,
        };
        self.save(save).await.map(|_| ())
    }
}
