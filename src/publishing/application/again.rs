//! Sealing entries again, for a host that replaces a key.

use super::changes::Why;
use super::follow::Following;
use super::halt::Halt;
use super::ports::{
    Attempt, Host, ItemSource, Listed, Packing, Place, PublisherStore, Session, Shelf,
};
use super::publisher::Publisher;
use super::send::Sending;
use crate::publishing::domain::{Item, StandingStep, There, Trouble};

impl<H: Host> Publisher<H> {
    /// Every entry of the account, from all of its devices, with what the list says.
    ///
    /// # Errors
    /// When nobody is signed in or the shelf can't be read.
    pub async fn entries(&self) -> Result<Vec<Listed<H::Summary>>, Why> {
        let work = async {
            let session = self.signed_in().await?.ok_or(Halt::wait(Why::SignIn))?;
            self.listed(&session, None).await
        };
        Ok(self.door.until_interrupted(work).await?)
    }

    /// Seals an entry's parts and contents with `to`, over the revision it read. The
    /// entry may be of a device that is off. It is done when the entry is gone or
    /// sealed with `to` already. With the same key twice it is only signed again.
    ///
    /// # Errors
    /// [`Why::Changed`] when it is sealed with neither key or changed meanwhile, and
    /// [`Why::Untrusted`] when it can't be trusted.
    pub async fn reseal(&self, place: &Place, from: &H::Key, to: &H::Key) -> Result<(), Why> {
        let work = self.reseal_now(place, from, to);
        Ok(self.door.until_interrupted(work).await?)
    }

    /// Sends this device's item again with `key`, for an entry that nobody can open
    /// any more. Answers whether the entry says the item now. It is false when the
    /// item isn't published here, holds another key, or doesn't fit.
    ///
    /// # Errors
    /// When it couldn't be done now.
    pub async fn send_again(&self, place: &Place, key: &H::Key) -> Result<bool, Why> {
        let work = self.send_kept(place, key);
        Ok(self.door.until_interrupted(work).await?)
    }

    async fn session_of(&self, place: &Place) -> Result<H::Session, Halt> {
        let session = self.signed_in().await?;
        session
            .filter(|session| *session.account() == place.account)
            .ok_or(Halt::wait(Why::OtherAccount))
    }

    async fn send_kept(&self, place: &Place, key: &H::Key) -> Result<bool, Halt> {
        let session = self.session_of(place).await?;
        if *session.device() != place.device {
            return Ok(false);
        }
        let _working = self.door.working().await;
        let standing = self.standing_of(&place.account).await?;
        let (StandingStep::Follow { run }, Some(owner)) = (self.next(&standing), &standing.owner)
        else {
            return Ok(false);
        };
        let at = Following {
            session: &session,
            owner,
            run,
        };
        let item = self.ports.store.item(&place.account, &place.item).await?;
        let is_held = |held| self.ports.packing.is_held(held, key);
        if !item.held.as_ref().is_some_and(is_held) {
            return Ok(false);
        }
        let source = &self.ports.source;
        let change = source.change_of(&place.account, owner, &place.item).await?;
        let Some(change) = change else {
            return Ok(false);
        };
        let sent = self.send_unknown(at, item, key).await;
        let trouble = match sent {
            Ok(()) => return Ok(true),
            Err(Halt::Item(_)) => Trouble::Failed { change },
            Err(Halt::Full) => Trouble::Full { change },
            Err(halt) => return Err(halt),
        };
        let halt = sent.err().unwrap_or(Halt::Again);
        self.troubled(at, &place.item, trouble, halt).await?;
        Ok(false)
    }

    /// Forgets what the entry says before it sends, since its key is no use any more.
    async fn send_unknown(
        &self,
        at: Following<'_, H>,
        item: Item<H::Held>,
        key: &H::Key,
    ) -> Result<(), Halt> {
        let plan = self.ports.packing.plan(at.owner, &item.id).await?;
        let fact = item.fact.compared(false).before_sending();
        let item = self.write(at, Item { fact, ..item }, None).await?;
        let trust_shelf = item.fact.there != There::Leaving;
        self.send_with(at, item, plan, key, trust_shelf).await
    }

    async fn reseal_now(&self, place: &Place, from: &H::Key, to: &H::Key) -> Result<(), Halt> {
        let session = self.session_of(place).await?;
        let _working = self.door.working().await;
        let Some(run) = self.open_run(&session, &place.device).await? else {
            return Ok(());
        };
        let (shelf, packing) = (&self.ports.shelf, &self.ports.packing);
        let begun = shelf
            .begin(&session, place, run, &self.request_id()?)
            .await?;
        let Some(entry) = shelf.entry(&session, place).await? else {
            return Ok(());
        };
        if begun.revision != Some(entry.revision) {
            return Err(Halt::Again);
        }
        let with_from = packing.is_sealed_with(&entry.entry, from);
        let with_to = packing.is_sealed_with(&entry.entry, to);
        if !with_from {
            return if with_to { Ok(()) } else { Err(Halt::Again) };
        }
        let untrusted = Halt::wait(Why::Untrusted);
        let says = packing.check(place, &entry, from).await?;
        let says = says.ok_or(untrusted)?;
        if !self.ports.store.saw(place, entry.revision).await? {
            return Err(untrusted);
        }
        let sending = Sending {
            session: &session,
            place,
            at: Attempt {
                run,
                attempt: begun.attempt,
            },
            after: begun.revision,
            key: to,
        };
        let mut parts = says.parts;
        if !with_to {
            for part in &mut parts {
                let sealed = shelf.part(&session, place, part).await?;
                let plain = packing.open_part(from, place, part, &sealed)?;
                *part = self.send_part(sending, &plain).await?;
            }
        }
        let saved = self.save_entry(sending, &says.contents, &parts).await?;
        self.ports.store.saw(place, saved).await?;
        Ok(())
    }
}
