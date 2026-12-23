//! A [`LogStore`] in memory: the reference for a host's own, and the one the engine's
//! tests break.

use crate::broken::Broken;
use crate::shared_log::application::{
    Change, Claimed, Copy, Entry, Host, LogStore, Receipt, StoreProblem,
};
use crate::shared_log::domain::{Id, SessionNumber, WriterId};
use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};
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
    /// Who may write. Nobody, until the next claim.
    session: Option<SessionNumber>,
    place: u64,
    copy: Option<Copy>,
    changes: Vec<Change<H::Author>>,
    facts: Vec<Noted<H::Fact>>,
    writers: BTreeMap<WriterId, Option<H::Person>>,
    receipts: BTreeMap<Id, Vec<(H::Person, Receipt)>>,
}

impl<H: Host> Default for Log<H> {
    fn default() -> Self {
        Self {
            is_removed: false,
            session: None,
            place: 0,
            copy: None,
            changes: Vec::new(),
            facts: Vec::new(),
            writers: BTreeMap::new(),
            receipts: BTreeMap::new(),
        }
    }
}

impl<H: Host<Fact: Clone>> Clone for Log<H> {
    fn clone(&self) -> Self {
        Self {
            is_removed: self.is_removed,
            session: self.session,
            place: self.place,
            copy: self.copy.clone(),
            changes: self.changes.clone(),
            facts: self.facts.clone(),
            writers: self.writers.clone(),
            receipts: self.receipts.clone(),
        }
    }
}

impl<H: Host> Log<H> {
    fn give(&mut self, writer: WriterId, person: Option<H::Person>) -> Result<(), StoreProblem> {
        if writer.is_outside() {
            return Err(StoreProblem::Corrupt);
        }
        self.writers.insert(writer, person);
        Ok(())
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

/// The last numbers that were given out. They never go back, whatever happens to the
/// logs, and a store that takes over a backup counts on with the store it came from.
#[derive(Debug, Default)]
struct Numbers {
    writers: AtomicU32,
    sessions: AtomicU64,
}

impl Numbers {
    fn writer(&self) -> WriterId {
        WriterId::new(self.writers.fetch_add(1, Ordering::Relaxed) + 1)
    }

    fn session(&self) -> SessionNumber {
        SessionNumber::new(self.sessions.fetch_add(1, Ordering::Relaxed) + 1)
    }

    fn pass(&self, other: &Self) {
        let writers = other.writers.load(Ordering::Relaxed);
        let sessions = other.sessions.load(Ordering::Relaxed);
        self.writers.fetch_max(writers, Ordering::Relaxed);
        self.sessions.fetch_max(sessions, Ordering::Relaxed);
    }
}

struct Kept<H: Host> {
    logs: Logs<H>,
    numbers: Arc<Numbers>,
}

impl<H: Host> Default for Kept<H> {
    fn default() -> Self {
        Self {
            logs: Logs::default(),
            numbers: Arc::default(),
        }
    }
}

/// Keeps logs in memory. [`Self::faults`] breaks its calls. The host reads back every
/// fact since the last copy, and the one saved with that copy.
pub struct MemoryStore<H: Host> {
    /// What goes wrong.
    pub faults: Broken,
    kept: Arc<Mutex<Kept<H>>>,
}

/// All logs as they were at one moment.
pub struct Backup<H: Host>(Kept<H>);

impl<H: Host> std::fmt::Debug for Backup<H> {
    fn fmt(&self, out: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        out.debug_struct("Backup").finish_non_exhaustive()
    }
}

impl<H: Host> Default for MemoryStore<H> {
    fn default() -> Self {
        Self {
            faults: Broken::default(),
            kept: Arc::default(),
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
        Some(log) if log.session == Some(session) => Ok(log),
        _ => Err(StoreProblem::Superseded),
    }
}

impl<H: Host<Fact: Clone>> MemoryStore<H> {
    /// Everything as it is now.
    pub fn backup(&self) -> Backup<H> {
        let kept = locked(&self.kept);
        Backup(Kept {
            logs: kept.logs.clone(),
            numbers: kept.numbers.clone(),
        })
    }

    /// Puts everything back, here or in another store. What was saved since is gone and
    /// every session has to claim its log again, but no number is given out twice.
    pub fn restore(&self, backup: Backup<H>) {
        let mut before = backup.0;
        let mut kept = locked(&self.kept);
        before.numbers.pass(&kept.numbers);
        for log in before.logs.values_mut() {
            log.session = None;
        }
        *kept = before;
    }
}

impl<H: Host> MemoryStore<H> {
    async fn call<T: Send + 'static>(
        &self,
        work: impl FnOnce(&mut Kept<H>) -> Result<T, StoreProblem> + Send + 'static,
    ) -> Result<T, StoreProblem> {
        let kept = self.kept.clone();
        let (unreachable, malformed) = (StoreProblem::Unavailable, StoreProblem::Corrupt);
        let done = self
            .faults
            .call(unreachable, malformed, move || work(&mut locked(&kept)));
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
        self.call(move |kept| {
            let (writer, session) = (kept.numbers.writer(), kept.numbers.session());
            let log = kept.logs.entry(log).or_default();
            if log.is_removed {
                return Err(StoreProblem::Removed);
            }
            log.session = Some(session);
            log.give(writer, None)?;
            Ok(Claimed {
                session,
                writer,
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
        self.call(move |kept| held(&mut kept.logs, &log, session)?.write(entry))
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
        self.call(move |kept| {
            let log = held(&mut kept.logs, &log, session)?;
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
        self.call(move |kept| {
            Ok(kept
                .logs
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
        self.call(move |kept| {
            let writer = kept.numbers.writer();
            held(&mut kept.logs, &log, session)?.give(writer, Some(person))?;
            Ok(writer)
        })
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
        self.call(move |kept| {
            let log = held(&mut kept.logs, &log, session)?;
            let holder = log.writers.entry(writer).or_insert(Some(person));
            holder.clone().ok_or(StoreProblem::Corrupt)
        })
        .await
    }

    async fn holder(&self, log: &Id, writer: WriterId) -> Result<Option<H::Person>, StoreProblem> {
        let log = log.clone();
        self.call(move |kept| {
            let holder = kept.logs.get(&log).and_then(|log| log.writers.get(&writer));
            Ok(holder.cloned().flatten())
        })
        .await
    }

    async fn remove(&self, log: &Id) -> Result<(), StoreProblem> {
        let log = log.clone();
        self.call(move |kept| {
            let removed = Log {
                is_removed: true,
                ..Log::default()
            };
            kept.logs.insert(log, removed);
            Ok(())
        })
        .await
    }
}
