//! Sending one item.

use super::follow::Following;
use super::halt::Halt;
use super::ports::{
    Attempt, Host, Packing, Place, Plan, PublisherStore, Says, Shelf, ShelfProblem,
};
use super::publisher::Publisher;
use crate::publishing::domain::Item;

/// One attempt at one place, with the key its parts are sealed with.
pub(super) struct Sending<'a, H: Host> {
    pub(super) session: &'a H::Session,
    pub(super) place: &'a Place,
    pub(super) at: Attempt,
    pub(super) after: Option<u64>,
    pub(super) key: &'a H::Key,
}

impl<H: Host> Clone for Sending<'_, H> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<H: Host> Copy for Sending<'_, H> {}

impl<H: Host> Publisher<H> {
    pub(super) async fn send(
        &self,
        at: Following<'_, H>,
        item: Item<H::Held>,
        trust_shelf: bool,
    ) -> Result<(), Halt> {
        let packing = &self.ports.packing;
        let plan = packing.plan(at.owner, &item.id).await?;
        let held = match &item.held {
            Some(held) => held.clone(),
            None => packing.hold(at.owner, &item.id).await?,
        };
        let sending = Item {
            held: Some(held.clone()),
            fact: item.fact.before_sending(),
            ..item
        };
        let sending = self.write(at, sending, None).await?;
        let Some(key) = packing.open(&held).await? else {
            let nothing_held = Item {
                held: None,
                ..sending
            };
            self.write(at, nothing_held, None).await?;
            return Err(Halt::Again);
        };
        self.send_with(at, sending, plan, &key, trust_shelf).await
    }

    /// `item` was just written, as every beginning is.
    pub(super) async fn send_with(
        &self,
        at: Following<'_, H>,
        item: Item<H::Held>,
        plan: Plan<H>,
        key: &H::Key,
        trust_shelf: bool,
    ) -> Result<(), Halt> {
        let place = at.place(&item.id);
        let seen = self.newest_seen(&place).await?;
        let begun = self
            .ports
            .shelf
            .begin(at.session, &place, at.run, &self.request_id()?)
            .await?;
        let earlier = self.earlier(at.session, &place, key).await?;
        let is_said = earlier
            .as_ref()
            .is_some_and(|says| says.change == plan.change);
        if !(trust_shelf && is_said) {
            let sending = Sending {
                session: at.session,
                place: &place,
                at: Attempt {
                    run: at.run,
                    attempt: begun.attempt,
                },
                after: begun.revision,
                key,
            };
            let filled = self.fill(sending, &plan, earlier.as_ref(), seen).await;
            if filled == Err(Halt::Full) {
                self.give_room_back(sending).await;
            }
            filled?;
        }
        let fact = item.fact.sent(plan.change);
        self.write(at, Item { fact, ..item }, None).await?;
        Ok(())
    }

    /// A new attempt drops the parts of the last one that nothing uses, which would
    /// take the room of smaller items. Without it they are dropped at the next try.
    async fn give_room_back(&self, sending: Sending<'_, H>) {
        if let Ok(request) = self.request_id() {
            let shelf = &self.ports.shelf;
            let begun = shelf.begin(sending.session, sending.place, sending.at.run, &request);
            let _ = begun.await;
        }
    }

    async fn newest_seen(&self, place: &Place) -> Result<Option<u64>, Halt> {
        let ids = std::slice::from_ref(&place.item);
        let store = &self.ports.store;
        let seen = store.seen(&place.account, &place.device, ids).await?;
        Ok(seen
            .into_iter()
            .find(|one| one.0 == place.item)
            .map(|one| one.1))
    }

    /// What is on the shelf now, if it is sealed with this key and can be trusted.
    async fn earlier(
        &self,
        session: &H::Session,
        place: &Place,
        key: &H::Key,
    ) -> Result<Option<Says<H>>, Halt> {
        let Some(entry) = self.ports.shelf.entry(session, place).await? else {
            return Ok(None);
        };
        let packing = &self.ports.packing;
        if !packing.is_sealed_with(&entry.entry, key) {
            return Ok(None);
        }
        let Some(says) = packing.check(place, &entry, key).await? else {
            return Ok(None);
        };
        let is_newest = self.ports.store.saw(place, entry.revision).await?;
        Ok(is_newest.then_some(says))
    }

    /// Sends as many groups as there is room for, and at least the first.
    async fn fill(
        &self,
        sending: Sending<'_, H>,
        plan: &Plan<H>,
        earlier: Option<&Says<H>>,
        seen: Option<u64>,
    ) -> Result<(), Halt> {
        let mut sent: Vec<Vec<H::Part>> = Vec::with_capacity(plan.groups.len());
        for group in &plan.groups {
            match self.send_group(sending, plan, group, earlier).await {
                Ok(parts) => sent.push(parts),
                Err(Halt::Full) if !sent.is_empty() => break,
                Err(halt) => return Err(halt),
            }
        }
        match self.save_groups(sending, plan, &sent, seen).await {
            Err(Halt::Full) if sent.len() > 1 => {
                self.save_groups(sending, plan, &sent[..1], seen).await
            }
            done => done,
        }
    }

    async fn send_group(
        &self,
        sending: Sending<'_, H>,
        plan: &Plan<H>,
        group: &[H::Piece],
        earlier: Option<&Says<H>>,
    ) -> Result<Vec<H::Part>, Halt> {
        let packing = &self.ports.packing;
        let mut parts = Vec::with_capacity(group.len());
        for piece in group {
            let known = earlier.and_then(|says| packing.already_there(says, piece));
            parts.push(match known {
                Some(part) => part,
                None => {
                    let plain = packing.read(&plan.contents, piece).await?;
                    self.send_part(sending, &plain).await?
                }
            });
        }
        Ok(parts)
    }

    pub(super) async fn send_part(
        &self,
        sending: Sending<'_, H>,
        plain: &[u8],
    ) -> Result<H::Part, Halt> {
        let packing = &self.ports.packing;
        let (part, sealed) = packing.seal_part(sending.key, sending.place, plain)?;
        let put = || {
            let shelf = &self.ports.shelf;
            shelf.put_part(sending.session, sending.place, sending.at, &part, &sealed)
        };
        let mut done = put().await;
        if done == Err(ShelfProblem::Unreachable) {
            done = put().await;
        }
        done?;
        Ok(part)
    }

    /// Saves until the revision is past every one seen before. A shelf restored from
    /// a backup counts on from an older one, and readers don't take what is older.
    async fn save_groups(
        &self,
        mut sending: Sending<'_, H>,
        plan: &Plan<H>,
        sent: &[Vec<H::Part>],
        seen: Option<u64>,
    ) -> Result<(), Halt> {
        let (contents, parts) = self.ports.packing.cut(&plan.contents, sent);
        loop {
            let saved = self.save_entry(sending, &contents, &parts).await?;
            if seen.is_none_or(|seen| saved > seen) {
                self.ports.store.saw(sending.place, saved).await?;
                return Ok(());
            }
            let request = self.request_id()?;
            let shelf = &self.ports.shelf;
            let next = shelf
                .begin(sending.session, sending.place, sending.at.run, &request)
                .await?;
            if next.revision != Some(saved) {
                return Err(Halt::Again);
            }
            sending.at.attempt = next.attempt;
            sending.after = next.revision;
        }
    }

    pub(super) async fn save_entry(
        &self,
        sending: Sending<'_, H>,
        contents: &H::Contents,
        parts: &[H::Part],
    ) -> Result<u64, Halt> {
        let revision = sending
            .after
            .unwrap_or_default()
            .checked_add(1)
            .ok_or(ShelfProblem::Malformed)?;
        let packing = &self.ports.packing;
        let entry = packing
            .seal_entry(sending.key, sending.place, revision, contents, parts)
            .await?;
        let request = self.request_id()?;
        let save = || {
            self.ports.shelf.save(
                sending.session,
                sending.place,
                sending.at,
                sending.after,
                &request,
                &entry,
            )
        };
        let mut saved = save().await;
        if saved == Err(ShelfProblem::Unreachable) {
            saved = save().await;
        }
        if saved? != revision {
            return Err(ShelfProblem::Malformed.into());
        }
        Ok(revision)
    }
}
