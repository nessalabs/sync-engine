//! A [`LogStore`] in memory: the reference for a host's own, and the one the engine's
//! tests break.

use crate::broken::Broken;
use crate::shared_log::application::{
    Change, Claimed, Copy, Entry, Host, LogStore, Receipt, StoreProblem,
};
use crate::shared_log::domain::{Id, SessionNumber, WriterId};
use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

/// A fact of the host's, and the end of the log when it was saved.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Noted<Fact> {
    /// The place.
    pub place: u64,
    /// The fact.
    pub fact: Fact,
}

struct Log<H: Host> {
    is_removed: bool,
    session: u64,
    place: u64,
    copy: Option<Copy>,
    changes: Vec<Change<H::Author>>,
    facts: Vec<Noted<H::Fact>>,
    given: Vec<Option<H::Person>>,
    outside: BTreeMap<WriterId, H::Person>,
    receipts: BTreeMap<Id, Vec<(H::Person, Receipt)>>,
}

impl<H: Host> Default for Log<H> {
    fn default() -> Self {
        Self {
            is_removed: false,
            session: 0,
            place: 0,
            copy: None,
            changes: Vec::new(),
            facts: Vec::new(),
            given: Vec::new(),
            outside: BTreeMap::new(),
            receipts: BTreeMap::new(),
        }
    }
}

impl<H: Host> Log<H> {
    fn give(&mut self, person: Option<H::Person>) -> Result<WriterId, StoreProblem> {
        self.given.push(person);
        let number = u32::try_from(self.given.len()).ok().map(WriterId::new);
        let number = number.filter(|writer| !writer.is_outside());
        number.ok_or(StoreProblem::Corrupt)
    }

    fn receipt(&self, person: &H::Person, request: &Id) -> Option<Receipt> {
        let mut receipts = self.receipts.get(request)?.iter();
        receipts.find(|one| one.0 == *person).map(|one| one.1)
    }

    fn write(&mut self, entry: Entry<H::Person, H::Author, H::Fact>) -> Result<(), StoreProblem> {
        let end = self.place + u64::from(entry.change.is_some());
        if entry.place != end {
            return Err(StoreProblem::Corrupt);
        }
        if let Some((person, request, receipt)) = entry.answers {
            if self.receipt(&person, &request).is_some() {
                return Err(StoreProblem::Corrupt);
            }
            let receipts = self.receipts.entry(request).or_default();
            receipts.push((person, receipt));
        }
        self.place = end;
        if let Some(bytes) = entry.change {
            self.changes.push(Change {
                place: end,
                bytes,
                author: entry.author,
            });
        }
        self.facts.push(Noted {
            place: end,
            fact: entry.fact,
        });
        Ok(())
    }
}

type Logs<H> = HashMap<Id, Log<H>>;

/// Keeps logs in memory. [`Self::faults`] breaks its calls. The host reads back every
/// fact since the last copy, and the one saved with that copy.
pub struct MemoryStore<H: Host> {
    /// What goes wrong.
    pub faults: Broken,
    logs: Arc<Mutex<Logs<H>>>,
}

impl<H: Host> Default for MemoryStore<H> {
    fn default() -> Self {
        Self {
            faults: Broken::default(),
            logs: Arc::default(),
        }
    }
}

impl<H: Host> std::fmt::Debug for MemoryStore<H> {
    fn fmt(&self, out: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        out.debug_struct("MemoryStore").finish_non_exhaustive()
    }
}

fn locked<T>(what: &Mutex<T>) -> MutexGuard<'_, T> {
    what.lock().unwrap_or_else(PoisonError::into_inner)
}

fn held<'a, H: Host>(
    logs: &'a mut Logs<H>,
    log: &Id,
    session: SessionNumber,
) -> Result<&'a mut Log<H>, StoreProblem> {
    match logs.get_mut(log) {
        Some(log) if log.is_removed => Err(StoreProblem::Removed),
        Some(log) if log.session == session.get() => Ok(log),
        _ => Err(StoreProblem::Superseded),
    }
}

impl<H: Host> MemoryStore<H> {
    async fn call<T: Send + 'static>(
        &self,
        work: impl FnOnce(&mut Logs<H>) -> Result<T, StoreProblem> + Send + 'static,
    ) -> Result<T, StoreProblem> {
        let logs = self.logs.clone();
        let (unreachable, malformed) = (StoreProblem::Unavailable, StoreProblem::Corrupt);
        let done = self
            .faults
            .call(unreachable, malformed, move || work(&mut locked(&logs)));
        done.await
    }
}

impl<H> LogStore<H> for MemoryStore<H>
where
    H: Host<State = Vec<Noted<<H as Host>::Fact>>>,
    H::Fact: Clone,
{
    async fn claim(&self, log: &Id) -> Result<Claimed<H::Author, H::State>, StoreProblem> {
        let log = log.clone();
        self.call(move |logs| {
            let log = logs.entry(log).or_default();
            if log.is_removed {
                return Err(StoreProblem::Removed);
            }
            log.session += 1;
            Ok(Claimed {
                session: SessionNumber::new(log.session),
                writer: log.give(None)?,
                copy: log.copy.clone(),
                changes: log.changes.clone(),
                state: log.facts.clone(),
            })
        })
        .await
    }

    async fn write(
        &self,
        log: &Id,
        session: SessionNumber,
        entry: Entry<H::Person, H::Author, H::Fact>,
    ) -> Result<(), StoreProblem> {
        let log = log.clone();
        self.call(move |logs| held(logs, &log, session)?.write(entry))
            .await
    }

    async fn save_copy(
        &self,
        log: &Id,
        session: SessionNumber,
        copy: Copy,
        fact: H::Fact,
    ) -> Result<(), StoreProblem> {
        let log = log.clone();
        self.call(move |logs| {
            let log = held(logs, &log, session)?;
            if copy.through != log.place {
                return Err(StoreProblem::Corrupt);
            }
            log.changes.clear();
            log.facts = vec![Noted {
                place: copy.through,
                fact,
            }];
            log.copy = Some(copy);
            Ok(())
        })
        .await
    }

    async fn receipt(
        &self,
        log: &Id,
        person: &H::Person,
        request: &Id,
    ) -> Result<Option<Receipt>, StoreProblem> {
        let (log, person, request) = (log.clone(), person.clone(), request.clone());
        self.call(move |logs| {
            Ok(logs
                .get(&log)
                .and_then(|log| log.receipt(&person, &request)))
        })
        .await
    }

    async fn new_writer(
        &self,
        log: &Id,
        session: SessionNumber,
        person: &H::Person,
    ) -> Result<WriterId, StoreProblem> {
        let (log, person) = (log.clone(), person.clone());
        self.call(move |logs| held(logs, &log, session)?.give(Some(person)))
            .await
    }

    async fn hold_writer(
        &self,
        log: &Id,
        session: SessionNumber,
        writer: WriterId,
        person: &H::Person,
    ) -> Result<H::Person, StoreProblem> {
        let (log, person) = (log.clone(), person.clone());
        self.call(move |logs| {
            let log = held(logs, &log, session)?;
            Ok(log.outside.entry(writer).or_insert(person).clone())
        })
        .await
    }

    async fn holder(&self, log: &Id, writer: WriterId) -> Result<Option<H::Person>, StoreProblem> {
        let log = log.clone();
        self.call(move |logs| {
            let Some(log) = logs.get(&log) else {
                return Ok(None);
            };
            if writer.is_outside() {
                return Ok(log.outside.get(&writer).cloned());
            }
            let at = (writer.get() as usize).checked_sub(1);
            Ok(at.and_then(|at| log.given.get(at)).cloned().flatten())
        })
        .await
    }

    async fn remove(&self, log: &Id) -> Result<(), StoreProblem> {
        let log = log.clone();
        self.call(move |logs| {
            let removed = Log {
                is_removed: true,
                ..Log::default()
            };
            logs.insert(log, removed);
            Ok(())
        })
        .await
    }
}
