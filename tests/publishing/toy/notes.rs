use super::{id, Toy};
use nessa_sync::broken::Broken;
use nessa_sync::publishing::application::{ItemSource, SourceUnavailable};
use nessa_sync::publishing::domain::Id;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};

#[derive(Clone, Default)]
pub struct Note {
    pub owner: String,
    pub change: u64,
    pub versions: Vec<Vec<u8>>,
    pub unreadable: bool,
}

/// Notes of several people, each with all of its versions.
#[derive(Default)]
pub struct Notes {
    pub faults: Broken,
    pub kept: Arc<Mutex<BTreeMap<Id, Note>>>,
    left_out: Mutex<BTreeSet<(Id, Id)>>,
}

impl Notes {
    fn change(&self, note: &str, change: impl FnOnce(&mut Note)) {
        let mut kept = self.kept.lock().unwrap();
        let one = kept.entry(id(note)).or_default();
        change(one);
        one.change += 1;
    }

    pub fn write(&self, owner: &str, note: &str, bytes: impl Into<Vec<u8>>) {
        self.change(note, |one| {
            one.owner = owner.to_owned();
            one.versions.push(bytes.into());
        });
    }

    pub fn give(&self, note: &str, owner: &str) {
        self.change(note, |one| one.owner = owner.to_owned());
    }

    pub fn leave_out(&self, account: &str, note: &str) {
        self.left_out
            .lock()
            .unwrap()
            .insert((id(account), id(note)));
    }

    fn left_out(&self, account: &Id) -> BTreeSet<Id> {
        let left_out = self.left_out.lock().unwrap();
        let theirs = left_out.iter().filter(|one| one.0 == *account);
        theirs.map(|one| one.1.clone()).collect()
    }

    pub fn delete(&self, note: &str) {
        self.kept.lock().unwrap().remove(&id(note));
    }

    pub fn make_readable(&self, note: &str, readable: bool) {
        let mut kept = self.kept.lock().unwrap();
        kept.get_mut(&id(note)).unwrap().unreadable = !readable;
    }
}

impl ItemSource<Toy> for Notes {
    async fn change_of(
        &self,
        account: &Id,
        owner: &String,
        item: &Id,
    ) -> Result<Option<u64>, SourceUnavailable> {
        let left_out = self.left_out(account);
        let (kept, owner, item) = (self.kept.clone(), owner.clone(), item.clone());
        self.faults
            .call(SourceUnavailable, SourceUnavailable, move || {
                let kept = kept.lock().unwrap();
                let one = kept
                    .get(&item)
                    .filter(|one| one.owner == owner && !left_out.contains(&item));
                Ok(one.map(|one| one.change))
            })
            .await
    }

    async fn list(
        &self,
        account: &Id,
        owner: &String,
        after: Option<&Id>,
        most: usize,
    ) -> Result<Vec<(Id, u64)>, SourceUnavailable> {
        let left_out = self.left_out(account);
        let (kept, owner, after) = (self.kept.clone(), owner.clone(), after.cloned());
        self.faults
            .call(SourceUnavailable, SourceUnavailable, move || {
                let kept = kept.lock().unwrap();
                let mine = kept.iter().filter(|(id, one)| {
                    one.owner == owner
                        && !left_out.contains(*id)
                        && after.as_ref().is_none_or(|after| *id > after)
                });
                let mine = mine.map(|(id, one)| (id.clone(), one.change));
                Ok(mine.take(most).collect())
            })
            .await
    }
}
