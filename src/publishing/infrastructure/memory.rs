//! A [`PublisherStore`] in memory: the reference for a host's own, and the one the
//! engine's tests break.

use crate::broken::Broken;
use crate::publishing::application::{
    Ask, Asked, Cause, Changed, Facts, Host, Place, PublisherStore, Refused, StoreProblem,
};
use crate::publishing::domain::{Fact, Id, Item, Phase, Standing};
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

/// Something on record.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Event<By> {
    /// The account, when it was known.
    pub account: Option<Id>,
    /// The item, when it is about one.
    pub item: Option<Id>,
    /// Why.
    pub cause: Cause,
    /// Who asked, if a person did.
    pub by: Option<By>,
    /// What they asked, when it was refused.
    pub asked: Option<Ask>,
    /// When.
    pub at_ms: u64,
}

struct Kept<H: Host> {
    standings: BTreeMap<Id, Standing<H::Owner>>,
    items: BTreeMap<(Id, Id), Item<H::Held>>,
    versions: BTreeMap<Id, u64>,
    /// The version an account last forgot items at. It is the version of every item
    /// that isn't there, so a late write from before that never fits.
    forgotten: BTreeMap<Id, u64>,
    requests: BTreeMap<Id, Asked<H::By>>,
    seen: BTreeMap<(Id, Id, Id), u64>,
    events: Vec<Event<H::By>>,
}

impl<H: Host> Kept<H> {
    fn new_version(&mut self, account: &Id) -> u64 {
        let version = self.versions.entry(account.clone()).or_default();
        *version += 1;
        *version
    }

    fn item_version(&self, at: &(Id, Id)) -> u64 {
        let gone = || self.forgotten.get(&at.0).copied().unwrap_or(0);
        self.items.get(at).map_or_else(gone, |one| one.version)
    }

    fn was_asked(&self, asked: &Asked<H::By>) -> Result<bool, StoreProblem> {
        match self.requests.get(&asked.request) {
            None => Ok(false),
            Some(before) if before == asked => Ok(true),
            Some(_) => Err(StoreProblem::RequestReused),
        }
    }

    fn change_standing(
        &mut self,
        change: Changed<Standing<H::Owner>, H::By>,
        facts: Facts,
    ) -> Result<u64, StoreProblem> {
        let account = change.to.account.clone();
        let saved = self.standings.get(&account).map_or(0, |one| one.version);
        if saved != change.before {
            return Err(StoreProblem::Moved);
        }
        if let Some(record) = change.record {
            if let Some(asked) = record.asked {
                if self.was_asked(&asked)? {
                    return Err(StoreProblem::Moved);
                }
                self.requests.insert(asked.request.clone(), asked);
            }
            self.events.push(Event {
                account: Some(account.clone()),
                item: None,
                cause: record.cause,
                by: record.by,
                asked: None,
                at_ms: change.at_ms,
            });
        }
        if facts != Facts::Keep {
            self.forget(&account, facts);
        }
        let version = self.new_version(&account);
        let to = Standing {
            version,
            ..change.to
        };
        self.standings.insert(account, to);
        Ok(version)
    }

    fn forget(&mut self, account: &Id, facts: Facts) {
        let mine: Vec<_> = self
            .items
            .keys()
            .filter(|at| at.0 == *account)
            .cloned()
            .collect();
        for at in mine {
            let version = self.new_version(account);
            if let Some(item) = self.items.get_mut(&at) {
                item.version = version;
                item.fact = Fact {
                    there: match facts {
                        Facts::ForgetEntries => Fact::default().there,
                        Facts::Keep | Facts::ForgetWhatTheySay => item.fact.there,
                    },
                    ..Fact::default()
                };
            }
        }
        self.items.retain(|_, item| !item.is_empty());
        let version = self.new_version(account);
        self.forgotten.insert(account.clone(), version);
    }

    fn write_item(
        &mut self,
        account: &Id,
        run: u64,
        change: Changed<Item<H::Held>, H::By>,
    ) -> Result<u64, StoreProblem> {
        let is_on = self
            .standings
            .get(account)
            .is_some_and(|one| one.phase == Phase::On && one.run() == Some(run));
        let at = (account.clone(), change.to.id.clone());
        if !is_on || self.item_version(&at) != change.before {
            return Err(StoreProblem::Moved);
        }
        let version = self.new_version(account);
        if let Some(record) = change.record {
            self.events.push(Event {
                account: Some(account.clone()),
                item: Some(change.to.id.clone()),
                cause: record.cause,
                by: record.by,
                asked: None,
                at_ms: change.at_ms,
            });
        }
        let item = Item {
            version,
            ..change.to
        };
        if item.is_empty() {
            self.items.remove(&at);
            self.forgotten.insert(at.0, version);
        } else {
            self.items.insert(at, item);
        }
        Ok(version)
    }

    fn saw(&mut self, place: Place, revision: u64) -> bool {
        let at = (place.account, place.device, place.item);
        let newest = self.seen.entry(at).or_default();
        *newest = revision.max(*newest);
        *newest == revision
    }
}

/// Keeps everything in memory. [`faults`](Self::faults) breaks its calls.
pub struct MemoryStore<H: Host> {
    /// Which calls go wrong.
    pub faults: Broken,
    kept: Arc<Mutex<Kept<H>>>,
}

impl<H: Host> Default for MemoryStore<H> {
    fn default() -> Self {
        Self {
            faults: Broken::default(),
            kept: Arc::new(Mutex::new(Kept {
                standings: BTreeMap::new(),
                items: BTreeMap::new(),
                versions: BTreeMap::new(),
                forgotten: BTreeMap::new(),
                requests: BTreeMap::new(),
                seen: BTreeMap::new(),
                events: Vec::new(),
            })),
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

impl<H: Host> MemoryStore<H> {
    /// Everything on record, oldest first.
    pub fn events(&self) -> Vec<Event<H::By>> {
        locked(&self.kept).events.clone()
    }

    async fn call<T: Send + 'static>(
        &self,
        work: impl FnOnce(&mut Kept<H>) -> Result<T, StoreProblem> + Send + 'static,
    ) -> Result<T, StoreProblem> {
        let kept = self.kept.clone();
        let broken = StoreProblem::Unavailable;
        self.faults
            .call(broken, broken, move || work(&mut locked(&kept)))
            .await
    }
}

impl<H: Host> PublisherStore<H> for MemoryStore<H> {
    async fn standings(&self) -> Result<Vec<Standing<H::Owner>>, StoreProblem> {
        self.call(|kept| Ok(kept.standings.values().cloned().collect()))
            .await
    }

    async fn change_standing(
        &self,
        change: Changed<Standing<H::Owner>, H::By>,
        facts: Facts,
    ) -> Result<u64, StoreProblem> {
        self.call(move |kept| kept.change_standing(change, facts))
            .await
    }

    async fn was_asked(&self, asked: &Asked<H::By>) -> Result<bool, StoreProblem> {
        let asked = asked.clone();
        self.call(move |kept| kept.was_asked(&asked)).await
    }

    async fn item(&self, account: &Id, item: &Id) -> Result<Item<H::Held>, StoreProblem> {
        let at = (account.clone(), item.clone());
        self.call(move |kept| {
            let gone = Item {
                version: kept.item_version(&at),
                ..Item::unknown(at.1.clone())
            };
            Ok(kept.items.get(&at).cloned().unwrap_or(gone))
        })
        .await
    }

    async fn items(
        &self,
        account: &Id,
        after: Option<&Id>,
        most: usize,
    ) -> Result<Vec<Item<H::Held>>, StoreProblem> {
        let (account, after) = (account.clone(), after.cloned());
        self.call(move |kept| {
            let mine = kept.items.iter().filter(|(at, _)| at.0 == account);
            let mine = mine.filter(|(at, _)| after.as_ref().is_none_or(|after| at.1 > *after));
            Ok(mine.take(most).map(|one| one.1.clone()).collect())
        })
        .await
    }

    async fn write_item(
        &self,
        account: &Id,
        run: u64,
        change: Changed<Item<H::Held>, H::By>,
    ) -> Result<u64, StoreProblem> {
        let account = account.clone();
        self.call(move |kept| kept.write_item(&account, run, change))
            .await
    }

    async fn refused(&self, refused: Refused<H::By>) -> Result<(), StoreProblem> {
        self.call(move |kept| {
            let (by, asked) = refused.asked.unzip();
            kept.events.push(Event {
                account: refused.account,
                item: None,
                cause: Cause::Refused(refused.why),
                by,
                asked,
                at_ms: refused.at_ms,
            });
            Ok(())
        })
        .await
    }

    async fn saw(&self, place: &Place, revision: u64) -> Result<bool, StoreProblem> {
        let place = place.clone();
        self.call(move |kept| Ok(kept.saw(place, revision))).await
    }

    async fn seen(
        &self,
        account: &Id,
        device: &Id,
        items: &[Id],
    ) -> Result<Vec<(Id, u64)>, StoreProblem> {
        let (account, device, items) = (account.clone(), device.clone(), items.to_vec());
        self.call(move |kept| {
            let seen = items.into_iter().filter_map(|item| {
                let at = (account.clone(), device.clone(), item);
                let newest = kept.seen.get(&at).copied();
                newest.map(|newest| (at.2, newest))
            });
            Ok(seen.collect())
        })
        .await
    }
}
