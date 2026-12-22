//! Reading what the account's other devices published. Nothing goes to disk.

use super::changes::Why;
use super::halt::Halt;
use super::opening::{FileInEntry, Opened, Opening};
use super::pages::{Pages, MOST_RUN_PAGES};
use super::ports::{
    Accounts, Host, Listed, OpenRun, Packing, PackingProblem, Page, Place, Ports, PublisherStore,
    Says, Session, Shelf, ShelfProblem, StoreProblem, WhoIsIn,
};
use crate::clock::Clock;
use crate::publishing::domain::Id;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;
use zeroize::Zeroizing;

/// Why something can't be shown.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ReadProblem {
    /// The account has no such device that publishes.
    NoDevice,
    /// The device has no entry for the item.
    NoEntry,
    /// The entry doesn't have the file.
    NoFile,
    /// The file ends before that.
    PastTheEnd,
    /// The place in the list isn't good any more. Begin it again.
    ListMoved,
    /// The entry can't be trusted or opened, or is older than one seen before.
    Unreadable,
    /// It can't be done now, or may not be shown any more.
    Not(Why),
}

/// What a reader holds and gives at most.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ReadSettings {
    /// The most bytes that one [`read`](ShelfReader::read) gives.
    pub most_bytes: usize,
    /// For how long the entry that was read last is used again without asking the shelf.
    pub entry_lasts: Duration,
    /// How many opened keys are held.
    pub most_keys: usize,
}

impl Default for ReadSettings {
    fn default() -> Self {
        Self {
            most_bytes: 32 * 1024,
            entry_lasts: Duration::from_secs(10),
            most_keys: 256,
        }
    }
}

/// One page of a device's entries.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Rows<Summary, Row> {
    /// What the list says of each entry, and what was found in it.
    pub rows: Vec<(Listed<Summary>, Row)>,
    /// The items on this page whose entries can't be read.
    pub unreadable: Vec<Id>,
    /// What to ask for the next page, or nothing after the last.
    pub next: Option<String>,
}

/// Trying once more with what the shelf has now may help, or it won't.
enum Miss {
    Stale(ReadProblem),
    Final(ReadProblem),
}

impl Miss {
    fn problem(self) -> ReadProblem {
        match self {
            Self::Stale(problem) | Self::Final(problem) => problem,
        }
    }
}

impl From<ShelfProblem> for Miss {
    fn from(problem: ShelfProblem) -> Self {
        match problem {
            ShelfProblem::NotThere => Self::Stale(ReadProblem::NoEntry),
            ShelfProblem::Changed => Self::Stale(ReadProblem::Not(Why::Changed)),
            other => Self::Final(of_the_shelf(other)),
        }
    }
}

impl From<PackingProblem> for Miss {
    fn from(problem: PackingProblem) -> Self {
        match problem {
            PackingProblem::Refused(_) => Self::Final(ReadProblem::Unreadable),
            PackingProblem::Changed => Self::Stale(ReadProblem::Not(Why::Changed)),
            other => Self::Final(ReadProblem::Not(Halt::from(other).why())),
        }
    }
}

impl From<StoreProblem> for Miss {
    fn from(problem: StoreProblem) -> Self {
        Self::Final(ReadProblem::Not(Halt::from(problem).why()))
    }
}

/// For a call that isn't about one item, or an answer that isn't about it.
fn of_the_shelf(problem: ShelfProblem) -> ReadProblem {
    match problem {
        ShelfProblem::SignedOut => ReadProblem::Not(Why::SignIn),
        ShelfProblem::Changed => ReadProblem::ListMoved,
        _ => ReadProblem::Not(Why::Shelf),
    }
}

struct Whole<H: Host> {
    at_ms: u64,
    place: Place,
    says: Says<H>,
    key: Arc<H::Key>,
}

type Plain = Arc<Zeroizing<Vec<u8>>>;

/// All of it is from one session. A read that begins in another drops it, so that a read
/// still under way in the earlier one puts nothing back either.
struct Held<H: Host, Name> {
    session: Option<H::Session>,
    keys: Vec<(Name, Arc<H::Key>)>,
    whole: Option<Arc<Whole<H>>>,
    part: Option<(Place, H::Part, Plain)>,
}

impl<H: Host, Name> Default for Held<H, Name> {
    fn default() -> Self {
        Self {
            session: None,
            keys: Vec::new(),
            whole: None,
            part: None,
        }
    }
}

struct Memory<H: Host, Name> {
    forgotten: u64,
    held: Held<H, Name>,
}

impl<H: Host, Name> Memory<H, Name> {
    fn forget(&mut self) {
        self.forgotten += 1;
        self.held = Held::default();
    }
}

struct Reading<H: Host> {
    session: H::Session,
    forgotten: u64,
}

/// Shows what the account's other devices published, from the shelf and memory alone.
///
/// Each call remembers the session it began in and compares it at the end. What was
/// asked for before a sign-out is never shown after it, also when the same account is
/// back.
pub struct ShelfReader<H: Host, O: Opening<H>> {
    ports: Ports<H>,
    opening: Arc<O>,
    settings: ReadSettings,
    memory: Mutex<Memory<H, O::KeyName>>,
}

impl<H: Host, O: Opening<H>> ShelfReader<H, O> {
    /// A reader that holds nothing yet.
    pub fn new(ports: Ports<H>, opening: Arc<O>, settings: ReadSettings) -> Self {
        Self {
            ports,
            opening,
            settings,
            memory: Mutex::new(Memory {
                forgotten: 0,
                held: Held::default(),
            }),
        }
    }

    fn memory(&self) -> MutexGuard<'_, Memory<H, O::KeyName>> {
        self.memory.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Drops every key and text that is held. A read under way puts nothing back. The
    /// host calls this at a sign-out and when the keys are locked.
    pub fn forget(&self) {
        self.memory().forget();
    }

    async fn session(&self) -> Result<H::Session, ReadProblem> {
        match self.ports.accounts.current().await {
            WhoIsIn::SignedIn(session) => Ok(session),
            WhoIsIn::Nobody => Err(ReadProblem::Not(Why::SignIn)),
            WhoIsIn::CantTell(why) => Err(ReadProblem::Not(why)),
        }
    }

    fn may_go_on(&self, before: &H::Session, now: &H::Session) -> Result<(), ReadProblem> {
        if before.account() != now.account() || before.device() != now.device() {
            return Err(ReadProblem::Not(Why::SignIn));
        }
        let may = self.opening.may_go_on(before, now);
        may.map_err(ReadProblem::Not)
    }

    async fn begin(&self) -> Result<Reading<H>, ReadProblem> {
        let forgotten = self.memory().forgotten;
        let session = self.session().await?;
        let mut memory = self.memory();
        if memory.forgotten != forgotten {
            return Ok(Reading { session, forgotten });
        }
        let held_in = memory.held.session.as_ref();
        if held_in.is_some_and(|held_in| self.may_go_on(held_in, &session).is_err()) {
            memory.forget();
        }
        memory.held.session = Some(session.clone());
        let forgotten = memory.forgotten;
        Ok(Reading { session, forgotten })
    }

    async fn end<T>(&self, reading: &Reading<H>, shown: T) -> Result<T, ReadProblem> {
        let now = self.session().await?;
        self.may_go_on(&reading.session, &now)?;
        Ok(shown)
    }

    /// What is held, for a read that began since it was last forgotten.
    fn held<T>(
        &self,
        reading: &Reading<H>,
        look: impl FnOnce(&mut Held<H, O::KeyName>) -> Option<T>,
    ) -> Option<T> {
        let mut memory = self.memory();
        if memory.forgotten != reading.forgotten {
            return None;
        }
        look(&mut memory.held)
    }

    fn hold(&self, reading: &Reading<H>, add: impl FnOnce(&mut Held<H, O::KeyName>)) {
        self.held(reading, |held| {
            add(held);
            Some(())
        });
    }

    fn known_key(&self, reading: &Reading<H>, name: &O::KeyName) -> Option<Arc<H::Key>> {
        self.held(reading, |held| {
            let known = held.keys.iter().find(|one| one.0 == *name);
            known.map(|one| one.1.clone())
        })
    }

    /// The account's other devices that publish.
    ///
    /// # Errors
    /// When the shelf can't be read, or the session changed meanwhile.
    pub async fn devices(&self, after: Option<&str>) -> Result<Page<OpenRun>, ReadProblem> {
        let reading = self.begin().await?;
        let shelf = &self.ports.shelf;
        let page = shelf.runs(&reading.session, after).await;
        let mut page = page.map_err(of_the_shelf)?;
        page.items
            .retain(|one| one.device != *reading.session.device());
        self.end(&reading, page).await
    }

    /// One page of what a device published. An entry that can't be read is only named,
    /// and the others are shown.
    ///
    /// # Errors
    /// When there is no such device, the shelf can't be read, keys can't be opened now,
    /// or the session changed meanwhile.
    #[allow(clippy::type_complexity)]
    pub async fn list(
        &self,
        device: &Id,
        after: Option<&str>,
    ) -> Result<Rows<H::Summary, O::Row>, ReadProblem> {
        let reading = self.begin().await?;
        let (session, shelf) = (&reading.session, &self.ports.shelf);
        let page = shelf.entries(session, Some(device), after).await;
        let page = page.map_err(of_the_shelf)?;
        if page.items.is_empty() && page.next.is_none() && after.is_none() {
            self.expect_device(session, device).await?;
        }
        let mut found = Rows {
            rows: Vec::with_capacity(page.items.len()),
            unreadable: Vec::new(),
            next: page.next,
        };
        for listed in page.items {
            let place = &listed.place;
            if place.account != *session.account() || place.device != *device {
                return Err(ReadProblem::Not(Why::Shelf));
            }
            match self.row(&reading, &listed).await {
                Ok(row) => found.rows.push((listed, row)),
                Err(Miss::Stale(_) | Miss::Final(ReadProblem::Unreadable)) => {
                    found.unreadable.push(listed.place.item);
                }
                Err(Miss::Final(problem)) => return Err(problem),
            }
        }
        self.end(&reading, found).await
    }

    async fn expect_device(&self, session: &H::Session, device: &Id) -> Result<(), ReadProblem> {
        let mut pages = Pages::at_most(MOST_RUN_PAGES);
        loop {
            let page = self.ports.shelf.runs(session, pages.after()).await;
            let page = page.map_err(of_the_shelf)?;
            if page.items.iter().any(|one| one.device == *device) {
                return Ok(());
            }
            if !pages.has_more(page.next).map_err(of_the_shelf)? {
                return Err(ReadProblem::NoDevice);
            }
        }
    }

    async fn row(&self, reading: &Reading<H>, listed: &Listed<H::Summary>) -> Result<O::Row, Miss> {
        let name = self.opening.key_of_listed(&listed.summary);
        let known = self.known_key(reading, &name);
        let opened = self.opening.open_listed(listed, known).await?;
        let opened = self.trust(reading, &listed.place, listed.revision, name, opened);
        Ok(opened.await?.what)
    }

    /// Takes what was opened, unless a newer revision was seen before. The key is held.
    async fn trust<T>(
        &self,
        reading: &Reading<H>,
        place: &Place,
        revision: u64,
        name: O::KeyName,
        opened: Option<Opened<H, T>>,
    ) -> Result<Opened<H, T>, Miss> {
        let opened = opened.ok_or(Miss::Final(ReadProblem::Unreadable))?;
        if !self.ports.store.saw(place, revision).await? {
            return Err(Miss::Stale(ReadProblem::Unreadable));
        }
        let most = self.settings.most_keys;
        self.hold(reading, |held| {
            if held.keys.iter().all(|one| one.0 != name) {
                held.keys.push((name, opened.key.clone()));
                let over = held.keys.len().saturating_sub(most);
                held.keys.drain(..over);
            }
        });
        Ok(opened)
    }

    /// The bytes of a file from `offset` on: as many as one read gives, or up to its end.
    ///
    /// # Errors
    /// When it isn't there, can't be read, or the session changed meanwhile.
    pub async fn read(
        &self,
        device: &Id,
        item: &Id,
        file: &O::File,
        offset: u64,
    ) -> Result<Vec<u8>, ReadProblem> {
        let reading = self.begin().await?;
        let place = Place {
            account: reading.session.account().clone(),
            device: device.clone(),
            item: item.clone(),
        };
        let mut read = self.read_once(&reading, &place, file, offset).await;
        if let Err(Miss::Stale(_)) = read {
            self.held(&reading, |held| held.whole.take());
            read = self.read_once(&reading, &place, file, offset).await;
        }
        let bytes = read.map_err(Miss::problem)?;
        self.end(&reading, bytes).await
    }

    async fn whole(&self, reading: &Reading<H>, place: &Place) -> Result<Arc<Whole<H>>, Miss> {
        let now_ms = self.ports.clock.now_ms();
        let lasts = self.settings.entry_lasts.as_millis();
        let held = self.held(reading, |held| held.whole.clone());
        let is_good = |one: &Arc<Whole<H>>| {
            let age = now_ms.checked_sub(one.at_ms);
            one.place == *place && age.is_some_and(|age| u128::from(age) < lasts)
        };
        if let Some(whole) = held.filter(is_good) {
            return Ok(whole);
        }
        let entry = self.ports.shelf.entry(&reading.session, place).await?;
        let entry = entry.ok_or(Miss::Stale(ReadProblem::NoEntry))?;
        let name = self.opening.key_of(&entry.entry);
        let known = self.known_key(reading, &name);
        let opened = self.opening.open_entry(place, &entry, known).await?;
        let opened = self.trust(reading, place, entry.revision, name, opened);
        let opened = opened.await?;
        let whole = Arc::new(Whole {
            at_ms: now_ms,
            place: place.clone(),
            says: opened.what,
            key: opened.key,
        });
        self.hold(reading, |held| held.whole = Some(whole.clone()));
        Ok(whole)
    }

    async fn read_once(
        &self,
        reading: &Reading<H>,
        place: &Place,
        file: &O::File,
        offset: u64,
    ) -> Result<Vec<u8>, Miss> {
        let whole = self.whole(reading, place).await?;
        let found = self.opening.find(&whole.says, file);
        let file = found.ok_or(Miss::Stale(ReadProblem::NoFile))?;
        if offset > file.bytes {
            return Err(Miss::Final(ReadProblem::PastTheEnd));
        }
        let most = u64::try_from(self.settings.most_bytes).unwrap_or(u64::MAX);
        let end = file.bytes.min(offset.saturating_add(most));
        let mut bytes = Vec::new();
        let mut at = offset;
        while at < end {
            let stretch = stretch_of(&file, &whole.says.parts, at);
            let (part, begins, expected) = stretch.ok_or(Miss::Final(ReadProblem::Unreadable))?;
            let plain = self.part(reading, &whole, part).await?;
            let from = usize::try_from(at - begins).unwrap_or(usize::MAX);
            let to = usize::try_from(expected.min(end - begins)).unwrap_or(usize::MAX);
            let is_whole = plain.len() as u64 == expected;
            let piece = plain.get(from..to).filter(|_| is_whole);
            bytes.extend_from_slice(piece.ok_or(Miss::Final(ReadProblem::Unreadable))?);
            at = begins + to as u64;
        }
        Ok(bytes)
    }

    async fn part(
        &self,
        reading: &Reading<H>,
        whole: &Whole<H>,
        part: &H::Part,
    ) -> Result<Plain, Miss> {
        let place = &whole.place;
        let held = self.held(reading, |held| {
            let one = held.part.as_ref()?;
            (one.0 == *place && one.1 == *part).then(|| one.2.clone())
        });
        if let Some(plain) = held {
            return Ok(plain);
        }
        let sealed = self.ports.shelf.part(&reading.session, place, part).await?;
        let packing = &self.ports.packing;
        let plain = packing.open_part(&whole.key, place, part, &sealed)?;
        let plain: Plain = Arc::new(Zeroizing::new(plain));
        self.hold(reading, |held| {
            held.part = Some((place.clone(), part.clone(), plain.clone()));
        });
        Ok(plain)
    }
}

/// The part that holds the byte at `at`, where it begins in the file, and its size.
fn stretch_of<'a, P>(file: &FileInEntry, parts: &'a [P], at: u64) -> Option<(&'a P, u64, u64)> {
    let nth = at.checked_div(file.part_bytes)?;
    let begins = nth * file.part_bytes;
    let parts = parts.get(file.parts.clone())?;
    let part = parts.get(usize::try_from(nth).ok()?)?;
    Some((part, begins, file.part_bytes.min(file.bytes - begins)))
}
