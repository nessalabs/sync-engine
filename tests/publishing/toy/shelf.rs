use super::packing::{digest, Entry, Locks, Part, Summary};
use super::{id, SignedIn, Toy};
use nessa_sync::broken::Broken;
use nessa_sync::publishing::application::{
    Attempt, Begun, Listed, OnShelf, OpenRun, Page, Place, Shelf, ShelfProblem,
};
use nessa_sync::publishing::domain::Id;
use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex};

type Answer<T> = Result<T, ShelfProblem>;
type At = (Id, Id);

/// What the shelf keeps, which a test can back up and put back.
#[derive(Clone, Default)]
pub struct Kept {
    runs: BTreeMap<Id, (u64, bool)>,
    attempts: BTreeMap<At, u64>,
    revisions: BTreeMap<At, u64>,
    entries: BTreeMap<At, OnShelf<Entry>>,
    parts: BTreeMap<At, BTreeMap<String, Vec<u8>>>,
    answered: HashMap<Id, (String, Answered)>,
    allowed: Option<usize>,
    parts_sent: usize,
}

#[derive(Clone, Copy)]
enum Answered {
    Number(u64),
    Begun(Begun),
}

pub struct ToyShelf {
    pub faults: Broken,
    account: Id,
    locks: Arc<Mutex<Locks>>,
    kept: Arc<Mutex<Kept>>,
    listed_as: Mutex<Option<SignedIn>>,
    problem: Mutex<Option<ShelfProblem>>,
}

fn at(place: &Place) -> At {
    (place.device.clone(), place.item.clone())
}

fn page<T>(all: Vec<(String, T)>, after: Option<&str>) -> Page<T> {
    const PAGE: usize = 2;
    let mut rest = all
        .into_iter()
        .filter(|one| after.is_none_or(|after| one.0.as_str() > after));
    let mut items = Vec::new();
    let mut last = None;
    for (name, one) in rest.by_ref().take(PAGE) {
        last = Some(name);
        items.push(one);
    }
    let next = rest.next().and(last);
    Page { items, next }
}

impl Kept {
    fn once(
        &mut self,
        request: &Id,
        what: String,
        work: impl FnOnce(&mut Self) -> Answer<Answered>,
    ) -> Answer<Answered> {
        if let Some((asked, answer)) = self.answered.get(request) {
            assert_eq!(*asked, what, "a request id was used twice");
            return Ok(*answer);
        }
        let answer = work(self)?;
        self.answered.insert(request.clone(), (what, answer));
        Ok(answer)
    }

    fn check_run(&self, device: &Id, run: u64) -> Answer<()> {
        if self.runs.get(device) == Some(&(run, true)) {
            Ok(())
        } else {
            Err(ShelfProblem::AnotherRun)
        }
    }

    fn check(&self, at: &At, attempt: Attempt) -> Answer<()> {
        self.check_run(&at.0, attempt.run)?;
        if self.attempts.get(at) == Some(&attempt.attempt) {
            Ok(())
        } else {
            Err(ShelfProblem::Changed)
        }
    }

    /// Per place the larger of what its entry uses and what waits beside it.
    fn bytes(&self) -> usize {
        let of = |(at, parts): (&At, &BTreeMap<String, Vec<u8>>)| {
            let entry = self.entries.get(at);
            let is_used = |digest: &str| {
                entry.is_some_and(|one| one.entry.parts.iter().any(|part| part.digest == digest))
            };
            let (mut used, mut waiting) = (0, 0);
            for (digest, sealed) in parts {
                *(if is_used(digest) {
                    &mut used
                } else {
                    &mut waiting
                }) += sealed.len();
            }
            used.max(waiting)
        };
        self.parts.iter().map(of).sum()
    }

    fn fits(&self, before: usize) -> bool {
        self.allowed
            .is_none_or(|allowed| self.bytes() <= allowed.max(before))
    }

    fn drop_unused(&mut self, at: &At) {
        let entry = self.entries.get(at);
        if let Some(parts) = self.parts.get_mut(at) {
            parts.retain(|digest, _| {
                entry.is_some_and(|one| one.entry.parts.iter().any(|part| part.digest == *digest))
            });
        }
    }
}

impl ToyShelf {
    pub fn new(account: &str, locks: Arc<Mutex<Locks>>) -> Self {
        Self {
            faults: Broken::default(),
            account: id(account),
            locks,
            kept: Arc::default(),
            listed_as: Mutex::default(),
            problem: Mutex::default(),
        }
    }

    pub fn allow(&self, bytes: Option<usize>) {
        self.kept.lock().unwrap().allowed = bytes;
    }

    pub fn forget_requests(&self) {
        self.kept.lock().unwrap().answered.clear();
    }

    pub fn is_open(&self, device: &str) -> bool {
        let kept = self.kept.lock().unwrap();
        kept.runs.get(&id(device)).is_some_and(|run| run.1)
    }

    pub fn entry_at(&self, device: &str, item: &str) -> Option<OnShelf<Entry>> {
        let at = (id(device), id(item));
        self.kept.lock().unwrap().entries.get(&at).cloned()
    }

    pub fn held(&self) -> usize {
        self.kept.lock().unwrap().entries.len()
    }

    pub fn parts_sent(&self) -> usize {
        self.kept.lock().unwrap().parts_sent
    }

    pub fn put_back(&self, device: &str, item: &str, entry: OnShelf<Entry>) {
        let at = (id(device), id(item));
        self.kept.lock().unwrap().entries.insert(at, entry);
    }

    pub fn lose(&self, device: &str, item: &str) {
        let at = (id(device), id(item));
        self.kept.lock().unwrap().entries.remove(&at);
    }

    /// Answers every call with this problem.
    pub fn answer_with(&self, problem: Option<ShelfProblem>) {
        *self.problem.lock().unwrap() = problem;
    }

    /// Names another account or device in its lists than was asked for.
    pub fn list_as(&self, whose: Option<SignedIn>) {
        *self.listed_as.lock().unwrap() = whose;
    }

    /// Changes one sealed part of an entry.
    pub fn change_part(&self, device: &str, item: &str, nth: usize) {
        let part = self.entry_at(device, item).unwrap().entry.parts[nth]
            .digest
            .clone();
        let mut kept = self.kept.lock().unwrap();
        let parts = kept.parts.get_mut(&(id(device), id(item))).unwrap();
        parts.get_mut(&part).unwrap()[0] ^= 1;
    }

    pub fn backup(&self) -> Kept {
        self.kept.lock().unwrap().clone()
    }

    /// Puts the shelf back, with a new number for each open run.
    pub fn restore(&self, mut backup: Kept) {
        let mut kept = self.kept.lock().unwrap();
        for (device, (run, _)) in &mut backup.runs {
            *run = kept.runs.get(device).map_or(*run, |now| now.0.max(*run)) + 1;
        }
        *kept = backup;
    }

    /// The bytes of one version, or nothing when the entry doesn't have it.
    pub fn sealed_version(&self, device: &str, item: &str, version: usize) -> Vec<(Part, Vec<u8>)> {
        let entry = self.entry_at(device, item).unwrap().entry;
        let kept = self.kept.lock().unwrap();
        let parts = &kept.parts[&(id(device), id(item))];
        entry.parts[entry.part_range(version)]
            .iter()
            .map(|part| (part.clone(), parts[&part.digest].clone()))
            .collect()
    }

    async fn call<T: Send + 'static>(
        &self,
        session: &SignedIn,
        work: impl FnOnce(&mut Kept, &Locks) -> Answer<T> + Send + 'static,
    ) -> Answer<T> {
        if session.account != self.account {
            return Err(ShelfProblem::SignedOut);
        }
        let problem = *self.problem.lock().unwrap();
        let (kept, locks) = (self.kept.clone(), self.locks.clone());
        self.faults
            .call(
                ShelfProblem::Unreachable,
                ShelfProblem::Malformed,
                move || match problem {
                    Some(problem) => Err(problem),
                    None => work(&mut kept.lock().unwrap(), &locks.lock().unwrap()),
                },
            )
            .await
    }
}

impl Shelf<Toy> for ToyShelf {
    async fn start(&self, session: &SignedIn, request: &Id) -> Answer<u64> {
        let (device, request) = (session.device.clone(), request.clone());
        self.call(session, move |kept, _| {
            let answer = kept.once(&request, format!("start {device:?}"), |kept| {
                let run = kept.runs.entry(device).or_default();
                *run = (run.0 + 1, true);
                Ok(Answered::Number(run.0))
            })?;
            let Answered::Number(run) = answer else {
                unreachable!()
            };
            Ok(run)
        })
        .await
    }

    async fn stop(&self, session: &SignedIn, run: u64, request: &Id) -> Answer<()> {
        let (device, request) = (session.device.clone(), request.clone());
        self.call(session, move |kept, _| {
            kept.once(&request, format!("stop {device:?} {run}"), |kept| {
                kept.check_run(&device, run)
                    .map_err(|_| ShelfProblem::Changed)?;
                kept.runs.insert(device.clone(), (run, false));
                let mine: Vec<At> = kept
                    .entries
                    .keys()
                    .filter(|at| at.0 == device)
                    .cloned()
                    .collect();
                for at in mine {
                    kept.entries.remove(&at);
                    *kept.revisions.entry(at).or_default() += 1;
                }
                kept.parts.retain(|at, _| at.0 != device);
                Ok(Answered::Number(0))
            })?;
            Ok(())
        })
        .await
    }

    async fn runs(&self, session: &SignedIn, after: Option<&str>) -> Answer<Page<OpenRun>> {
        let after = after.map(str::to_owned);
        self.call(session, move |kept, _| {
            let open = kept.runs.iter().filter(|(_, run)| run.1);
            let open = open.map(|(device, run)| {
                let one = OpenRun {
                    device: device.clone(),
                    run: run.0,
                    entries: kept.entries.keys().filter(|at| at.0 == *device).count() as u64,
                };
                (device.as_str().to_owned(), one)
            });
            Ok(page(open.collect(), after.as_deref()))
        })
        .await
    }

    async fn begin(
        &self,
        session: &SignedIn,
        place: &Place,
        run: u64,
        request: &Id,
    ) -> Answer<Begun> {
        let (at, request) = (at(place), request.clone());
        self.call(session, move |kept, _| {
            let answer = kept.once(&request, format!("begin {at:?} {run}"), |kept| {
                kept.check_run(&at.0, run)?;
                kept.drop_unused(&at);
                let revision = kept.revisions.get(&at).copied();
                let attempt = kept.attempts.entry(at).or_default();
                *attempt += 1;
                Ok(Answered::Begun(Begun {
                    attempt: *attempt,
                    revision,
                }))
            })?;
            let Answered::Begun(begun) = answer else {
                unreachable!()
            };
            Ok(begun)
        })
        .await
    }

    async fn entry(&self, session: &SignedIn, place: &Place) -> Answer<Option<OnShelf<Entry>>> {
        let at = at(place);
        self.call(session, move |kept, _| Ok(kept.entries.get(&at).cloned()))
            .await
    }

    async fn entries(
        &self,
        session: &SignedIn,
        device: Option<&Id>,
        after: Option<&str>,
    ) -> Answer<Page<Listed<Summary>>> {
        let (account, device) = (self.account.clone(), device.cloned());
        let listed_as = self.listed_as.lock().unwrap().clone();
        let after = after.map(str::to_owned);
        self.call(session, move |kept, _| {
            let mine = kept
                .entries
                .iter()
                .filter(|(at, _)| device.as_ref().is_none_or(|device| at.0 == *device));
            let mine = mine.map(|(at, one)| {
                let listed = Listed {
                    place: Place {
                        account: account.clone(),
                        device: at.0.clone(),
                        item: at.1.clone(),
                    },
                    revision: one.revision,
                    summary: Summary {
                        entry: one.entry.clone(),
                    },
                };
                (format!("{}/{}", at.0.as_str(), at.1.as_str()), listed)
            });
            let mut found = page(mine.collect(), after.as_deref());
            if let Some(whose) = listed_as {
                for one in &mut found.items {
                    one.place.account = whose.account.clone();
                    one.place.device = whose.device.clone();
                }
            }
            Ok(found)
        })
        .await
    }

    async fn put_part(
        &self,
        session: &SignedIn,
        place: &Place,
        attempt: Attempt,
        part: &Part,
        sealed: &[u8],
    ) -> Answer<()> {
        let (at, part, sealed) = (at(place), part.clone(), sealed.to_vec());
        self.call(session, move |kept, _| {
            assert_eq!(digest(&sealed), part.digest);
            kept.check(&at, attempt)?;
            let before = kept.bytes();
            let parts = kept.parts.entry(at.clone()).or_default();
            if parts.insert(part.digest.clone(), sealed).is_some() {
                return Ok(());
            }
            if !kept.fits(before) {
                kept.parts.get_mut(&at).unwrap().remove(&part.digest);
                return Err(ShelfProblem::Full);
            }
            kept.parts_sent += 1;
            Ok(())
        })
        .await
    }

    async fn part(&self, session: &SignedIn, place: &Place, part: &Part) -> Answer<Vec<u8>> {
        let (at, digest) = (at(place), part.digest.clone());
        self.call(session, move |kept, _| {
            let sealed = kept.parts.get(&at).and_then(|parts| parts.get(&digest));
            sealed.cloned().ok_or(ShelfProblem::NotThere)
        })
        .await
    }

    async fn save(
        &self,
        session: &SignedIn,
        place: &Place,
        attempt: Attempt,
        after: Option<u64>,
        request: &Id,
        entry: &Entry,
    ) -> Answer<u64> {
        let (place, request, entry) = (place.clone(), request.clone(), entry.clone());
        self.call(session, move |kept, locks| {
            let at = at(&place);
            let what = format!("save {at:?} {attempt:?} {after:?} {entry:?}");
            let answer = kept.once(&request, what, |kept| {
                kept.check(&at, attempt)?;
                let parts = kept.parts.get(&at);
                let is_there = |part: &Part| {
                    part.key == entry.key
                        && parts.is_some_and(|parts| parts.contains_key(&part.digest))
                };
                if kept.revisions.get(&at).copied() != after
                    || locks.newest(&entry.key.name) != Some(entry.key.version)
                    || locks.account_key() != entry.signed_by
                    || !entry.parts.iter().all(is_there)
                {
                    return Err(ShelfProblem::Changed);
                }
                let revision = after.unwrap_or_default() + 1;
                if !locks.accepts(&place, revision, &entry) {
                    return Err(ShelfProblem::Refused("wrong_signature"));
                }
                let before = kept.clone();
                kept.entries.insert(at.clone(), OnShelf { revision, entry });
                kept.drop_unused(&at);
                if !kept.fits(before.bytes()) {
                    *kept = before;
                    return Err(ShelfProblem::Full);
                }
                kept.revisions.insert(at, revision);
                Ok(Answered::Number(revision))
            })?;
            let Answered::Number(revision) = answer else {
                unreachable!()
            };
            Ok(revision)
        })
        .await
    }

    async fn remove(
        &self,
        session: &SignedIn,
        place: &Place,
        revision: u64,
        request: &Id,
    ) -> Answer<()> {
        let (at, request) = (at(place), request.clone());
        self.call(session, move |kept, _| {
            kept.once(&request, format!("remove {at:?} {revision}"), |kept| {
                let entry = kept.entries.get(&at).ok_or(ShelfProblem::NotThere)?;
                if entry.revision != revision {
                    return Err(ShelfProblem::Changed);
                }
                kept.entries.remove(&at);
                kept.parts.remove(&at);
                *kept.attempts.entry(at.clone()).or_default() += 1;
                kept.revisions.insert(at, revision + 1);
                Ok(Answered::Number(0))
            })?;
            Ok(())
        })
        .await
    }
}
