use super::{Notes, SignedIn, Toy};
use nessa_sync::broken::Broken;
use nessa_sync::publishing::application::{
    FileInEntry, Listed, OnShelf, Opened, Opening, Packing, PackingProblem, Place, Plan, Says, Why,
};
use nessa_sync::publishing::domain::Id;
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};
use std::ops::Range;
use std::sync::{Arc, Mutex};

/// Small, so that tests send several parts of one version.
pub const PART_BYTES: usize = 4;
const TOO_LARGE: usize = 64;

/// The name of a lock and one of its versions. The version is all that sealing uses.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Key {
    pub name: String,
    pub version: u32,
}

/// All versions of an item: the number of each and its size.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Contents {
    pub item: Id,
    pub change: u64,
    pub versions: Vec<(usize, usize)>,
}

pub struct Piece {
    version: usize,
    range: Range<usize>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Part {
    pub digest: String,
    pub key: Key,
    pub bytes: usize,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Entry {
    pub key: Key,
    pub contents: Contents,
    pub parts: Vec<Part>,
    pub signed_by: u32,
    signature: String,
}

/// What the shelf's list says of an entry: all of it, since entries are small here.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Summary {
    pub entry: Entry,
}

impl Entry {
    /// The bytes of one version, as another device reads them.
    pub fn part_range(&self, version: usize) -> Range<usize> {
        range_of(&self.contents, version).unwrap()
    }
}

fn parts_of(bytes: usize) -> usize {
    bytes.div_ceil(PART_BYTES)
}

fn range_of(contents: &Contents, version: usize) -> Option<Range<usize>> {
    let mut begins = 0;
    for (number, bytes) in &contents.versions {
        let ends = begins + parts_of(*bytes);
        if *number == version {
            return Some(begins..ends);
        }
        begins = ends;
    }
    None
}

pub fn digest(bytes: &[u8]) -> String {
    let digest = Sha256::digest(bytes);
    digest.iter().map(|byte| format!("{byte:02x}")).collect()
}

fn signature(place: &Place, revision: u64, entry: &Entry) -> String {
    let Entry {
        key,
        contents,
        parts,
        signed_by,
        ..
    } = entry;
    digest(format!("{place:?} {revision} {key:?} {contents:?} {parts:?} {signed_by}").as_bytes())
}

/// The locks of the account, which all of its devices share.
#[derive(Default)]
pub struct Locks {
    versions: BTreeMap<String, u32>,
    released: BTreeSet<String>,
    account_key: u32,
    made: u32,
}

impl Locks {
    pub fn newest(&self, name: &str) -> Option<u32> {
        self.versions.get(name).copied()
    }

    pub fn accepts(&self, place: &Place, revision: u64, entry: &Entry) -> bool {
        entry.signature == signature(place, revision, entry)
    }

    pub fn account_key(&self) -> u32 {
        self.account_key
    }
}

pub struct ToyPacking {
    pub faults: Broken,
    notes: Arc<Notes>,
    locks: Arc<Mutex<Locks>>,
    problem: Mutex<Option<PackingProblem>>,
    change_while_read: Mutex<u32>,
}

type Answer<T> = Result<T, PackingProblem>;

impl ToyPacking {
    pub fn new(notes: Arc<Notes>) -> Self {
        Self {
            faults: Broken::default(),
            notes,
            locks: Arc::default(),
            problem: Mutex::default(),
            change_while_read: Mutex::default(),
        }
    }

    pub fn beside(&self, notes: Arc<Notes>) -> Self {
        Self {
            locks: self.locks.clone(),
            ..Self::new(notes)
        }
    }

    pub fn locks(&self) -> Arc<Mutex<Locks>> {
        self.locks.clone()
    }

    /// Opens an entry with the key it names, when the list or the shelf didn't change it.
    async fn open_named(
        &self,
        place: &Place,
        revision: u64,
        entry: Entry,
        known: Option<Arc<Key>>,
    ) -> Answer<Option<(Arc<Key>, Entry)>> {
        let place = place.clone();
        if !self.locks.lock().unwrap().accepts(&place, revision, &entry) {
            return Ok(None);
        }
        let key = match known {
            Some(key) => key,
            None => {
                let name = entry.key.clone();
                self.call(move |locks| {
                    let is_there = locks.versions.contains_key(&name.name);
                    is_there
                        .then(|| Arc::new(name))
                        .ok_or(PackingProblem::Unavailable("no_key"))
                })
                .await?
            }
        };
        Ok((*key == entry.key).then_some((key, entry)))
    }

    pub fn answer_with(&self, problem: Option<PackingProblem>) {
        *self.problem.lock().unwrap() = problem;
    }

    /// The next reads each find a newer version written right after them.
    pub fn change_while_read(&self, times: u32) {
        *self.change_while_read.lock().unwrap() = times;
    }

    pub fn keys_held(&self) -> usize {
        self.locks.lock().unwrap().versions.len()
    }

    pub fn new_version(&self, name: &str) -> Key {
        let mut locks = self.locks.lock().unwrap();
        let version = locks.versions.entry(name.to_owned()).or_default();
        *version += 1;
        Key {
            name: name.to_owned(),
            version: *version,
        }
    }

    pub fn lose(&self, name: &str) {
        let mut locks = self.locks.lock().unwrap();
        locks.versions.remove(name);
        locks.released.insert(name.to_owned());
    }

    pub fn replace_account_key(&self) {
        self.locks.lock().unwrap().account_key += 1;
    }

    async fn call<T: Send + 'static>(
        &self,
        work: impl FnOnce(&mut Locks) -> Answer<T> + Send + 'static,
    ) -> Answer<T> {
        let problem = *self.problem.lock().unwrap();
        let locks = self.locks.clone();
        let broken = PackingProblem::Unavailable("keys");
        self.faults
            .call(broken, broken, move || match problem {
                Some(problem) => Err(problem),
                None => work(&mut locks.lock().unwrap()),
            })
            .await
    }
}

fn mixed(key: &Key, plain: &[u8]) -> Vec<u8> {
    let mask = digest(format!("{key:?}").as_bytes());
    let mask = mask.as_bytes().iter().cycle();
    plain
        .iter()
        .zip(mask)
        .map(|(byte, mask)| byte ^ mask)
        .collect()
}

impl Packing<Toy> for ToyPacking {
    async fn ready(&self) -> Answer<()> {
        self.call(|_| Ok(())).await
    }

    async fn hold(&self, _: &String, _: &Id) -> Answer<String> {
        self.call(|locks| {
            locks.made += 1;
            Ok(format!("key-{}", locks.made))
        })
        .await
    }

    async fn open(&self, held: &String) -> Answer<Option<Key>> {
        let name = held.clone();
        self.call(move |locks| {
            if locks.released.contains(&name) {
                return Ok(None);
            }
            let version = *locks.versions.entry(name.clone()).or_insert(1);
            Ok(Some(Key { name, version }))
        })
        .await
    }

    async fn release(&self, held: &String) -> Answer<()> {
        let name = held.clone();
        self.call(move |locks| {
            locks.versions.remove(&name);
            locks.released.insert(name);
            Ok(())
        })
        .await
    }

    fn is_held(&self, held: &String, key: &Key) -> bool {
        *held == key.name
    }

    async fn plan(&self, owner: &String, item: &Id) -> Answer<Plan<Toy>> {
        let (kept, owner, item) = (self.notes.kept.clone(), owner.clone(), item.clone());
        self.call(move |_| {
            let kept = kept.lock().unwrap();
            let note = kept.get(&item).filter(|one| one.owner == owner);
            let note = note.ok_or(PackingProblem::Changed)?;
            let sizes: Vec<_> = note.versions.iter().map(Vec::len).enumerate().collect();
            let fits = |bytes: usize| (1..=TOO_LARGE).contains(&bytes);
            if !sizes.last().is_some_and(|newest| fits(newest.1)) {
                return Err(PackingProblem::Refused("too_large_or_empty"));
            }
            let versions: Vec<_> = sizes.into_iter().filter(|one| fits(one.1)).collect();
            let pieces = |&(version, bytes): &(usize, usize)| {
                (0..bytes)
                    .step_by(PART_BYTES)
                    .map(|begins| Piece {
                        version,
                        range: begins..bytes.min(begins + PART_BYTES),
                    })
                    .collect()
            };
            Ok(Plan {
                change: note.change,
                groups: versions.iter().rev().map(pieces).collect(),
                contents: Contents {
                    item: item.clone(),
                    change: note.change,
                    versions,
                },
            })
        })
        .await
    }

    async fn read(&self, contents: &Contents, piece: &Piece) -> Answer<Vec<u8>> {
        let kept = self.notes.kept.clone();
        let (item, version, range) = (contents.item.clone(), piece.version, piece.range.clone());
        let read = self
            .call(move |_| {
                let kept = kept.lock().unwrap();
                let note = kept.get(&item).ok_or(PackingProblem::Changed)?;
                if note.unreadable {
                    return Err(PackingProblem::Unavailable("unreadable"));
                }
                Ok(note.versions[version][range].to_vec())
            })
            .await;
        let mut left = self.change_while_read.lock().unwrap();
        if *left > 0 {
            *left -= 1;
            self.notes
                .write(super::PERSON, contents.item.as_str(), "later");
        }
        read
    }

    fn already_there(&self, earlier: &Says<Toy>, piece: &Piece) -> Option<Part> {
        let range = range_of(&earlier.contents, piece.version)?;
        let at = range.start + piece.range.start / PART_BYTES;
        earlier.parts.get(at).cloned()
    }

    fn seal_part(&self, key: &Key, _: &Place, plain: &[u8]) -> Answer<(Part, Vec<u8>)> {
        let sealed = mixed(key, plain);
        let part = Part {
            digest: digest(&sealed),
            key: key.clone(),
            bytes: sealed.len(),
        };
        Ok((part, sealed))
    }

    fn open_part(&self, key: &Key, _: &Place, part: &Part, sealed: &[u8]) -> Answer<Vec<u8>> {
        if part.digest != digest(sealed) || part.key != *key {
            return Err(PackingProblem::Refused("changed_part"));
        }
        Ok(mixed(key, sealed))
    }

    fn cut(&self, contents: &Contents, sent: &[Vec<Part>]) -> (Contents, Vec<Part>) {
        let first = contents.versions.len() - sent.len();
        let contents = Contents {
            versions: contents.versions[first..].to_vec(),
            ..contents.clone()
        };
        (contents, sent.iter().rev().flatten().cloned().collect())
    }

    async fn seal_entry(
        &self,
        key: &Key,
        place: &Place,
        revision: u64,
        contents: &Contents,
        parts: &[Part],
    ) -> Answer<Entry> {
        let mut entry = Entry {
            key: key.clone(),
            contents: contents.clone(),
            parts: parts.to_vec(),
            signed_by: 0,
            signature: String::new(),
        };
        let place = place.clone();
        self.call(move |locks| {
            entry.signed_by = locks.account_key;
            entry.signature = signature(&place, revision, &entry);
            Ok(entry)
        })
        .await
    }

    fn is_sealed_with(&self, entry: &Entry, key: &Key) -> bool {
        entry.key == *key
    }

    async fn check(
        &self,
        place: &Place,
        entry: &OnShelf<Entry>,
        _: &Key,
    ) -> Answer<Option<Says<Toy>>> {
        let (place, revision, entry) = (place.clone(), entry.revision, entry.entry.clone());
        self.call(move |locks| {
            let says = Says {
                change: entry.contents.change,
                contents: entry.contents.clone(),
                parts: entry.parts.clone(),
            };
            Ok(locks.accepts(&place, revision, &entry).then_some(says))
        })
        .await
    }
}

/// Opens entries of the account's other devices. Its lists hold whole entries.
impl Opening<Toy> for ToyPacking {
    type KeyName = Key;
    type Row = u64;
    type File = usize;

    fn may_go_on(&self, before: &SignedIn, now: &SignedIn) -> Result<(), Why> {
        if before.sign_in != now.sign_in {
            Err(Why::SignIn)
        } else if before.vault != now.vault {
            Err(Why::Host("vault_locked"))
        } else {
            Ok(())
        }
    }

    fn key_of_listed(&self, summary: &Summary) -> Key {
        summary.entry.key.clone()
    }

    fn key_of(&self, entry: &Entry) -> Key {
        entry.key.clone()
    }

    async fn open_listed(
        &self,
        listed: &Listed<Summary>,
        known: Option<Arc<Key>>,
    ) -> Answer<Option<Opened<Toy, u64>>> {
        let entry = listed.summary.entry.clone();
        let opened = self.open_named(&listed.place, listed.revision, entry, known);
        Ok(opened.await?.map(|(key, entry)| Opened {
            key,
            what: entry.contents.change,
        }))
    }

    async fn open_entry(
        &self,
        place: &Place,
        entry: &OnShelf<Entry>,
        known: Option<Arc<Key>>,
    ) -> Answer<Option<Opened<Toy, Says<Toy>>>> {
        let opened = self.open_named(place, entry.revision, entry.entry.clone(), known);
        Ok(opened.await?.map(|(key, entry)| Opened {
            key,
            what: Says {
                change: entry.contents.change,
                contents: entry.contents,
                parts: entry.parts,
            },
        }))
    }

    fn find(&self, says: &Says<Toy>, version: &usize) -> Option<FileInEntry> {
        let mut versions = says.contents.versions.iter();
        let bytes = versions.find(|one| one.0 == *version)?.1;
        Some(FileInEntry {
            parts: range_of(&says.contents, *version)?,
            bytes: bytes as u64,
            part_bytes: PART_BYTES as u64,
        })
    }
}
