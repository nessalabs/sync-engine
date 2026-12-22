//! What a person asks: turn publishing on or off.

use super::changes::{Ask, Asked, Cause, Facts, Record, Refused, Why};
use super::door::{Deciding, Pass};
use super::halt::Halt;
use super::ports::{Host, ItemSource, Packing, PublisherStore, Session};
use super::publisher::Publisher;
use crate::clock::within;
use crate::publishing::domain::{Id, Phase};

pub(super) const MOST_RACES: usize = 8;

/// Wakes the publisher however a request ends, also when it was dropped: its
/// change may have been saved without anybody hearing the answer.
struct Nudge<'a, H: Host> {
    publisher: &'a Publisher<H>,
    drops_work: bool,
}

impl<H: Host> Drop for Nudge<'_, H> {
    fn drop(&mut self) {
        if self.drops_work {
            self.publisher.door.interrupt();
        }
        self.publisher.look_now();
    }
}

struct Wish<'a, H: Host> {
    by: &'a H::By,
    request: &'a Id,
    /// Whose items to publish, or nothing to stop.
    owner: Option<&'a H::Owner>,
}

impl<H: Host> Wish<'_, H> {
    fn what(&self) -> Ask {
        if self.owner.is_some() {
            Ask::TurnOn
        } else {
            Ask::TurnOff
        }
    }
}

impl<H: Host> Publisher<H> {
    /// Publishes `owner`'s items for the account that is signed in, from now on. The
    /// host has checked that `by` may ask this. Asking again with the same `request`
    /// changes nothing.
    ///
    /// # Errors
    /// Why it wasn't turned on. That is recorded too.
    pub async fn turn_on(&self, by: &H::By, request: &Id, owner: &H::Owner) -> Result<Phase, Why> {
        self.asked(Wish {
            by,
            request,
            owner: Some(owner),
        })
        .await
    }

    /// Stops publishing for the account that is signed in. The answer comes once that
    /// is saved. The shelf is told by the next round, or later if it can't be reached.
    ///
    /// # Errors
    /// Why it wasn't turned off. That is recorded too.
    pub async fn turn_off(&self, by: &H::By, request: &Id) -> Result<Phase, Why> {
        self.asked(Wish {
            by,
            request,
            owner: None,
        })
        .await
    }

    /// For a change of the host's own that must not land in another sign-in, such as
    /// leaving one item out: take a pass, look into it, then [`decide`](Self::decide).
    ///
    /// # Errors
    /// While nobody is signed in or a sign-out is under way.
    pub fn pass(&self) -> Result<Pass, Why> {
        self.door.pass()
    }

    /// Holds sign-outs back while the host saves one change.
    ///
    /// # Errors
    /// When somebody signed in or out since the pass was taken.
    pub async fn decide(&self, pass: Pass) -> Result<Deciding<'_>, Why> {
        self.door.decide(pass).await
    }

    /// A refusal that can't be recorded is still answered: the person asked, and the
    /// store's adapter logs its own failures.
    async fn asked(&self, wish: Wish<'_, H>) -> Result<Phase, Why> {
        let mut account = None;
        let answer = self.grant(&wish, &mut account).await;
        if let Err(why) = answer {
            let refused = Refused {
                account,
                asked: Some((wish.by.clone(), wish.what())),
                why,
                at_ms: self.now_ms(),
            };
            let _ = self.ports.store.refused(refused).await;
        }
        answer
    }

    async fn grant(&self, wish: &Wish<'_, H>, account: &mut Option<Id>) -> Result<Phase, Why> {
        let pass = self.door.pass()?;
        let _nudge = Nudge {
            publisher: self,
            drops_work: wish.owner.is_none(),
        };
        let session = self.signed_in().await?.ok_or(Why::SignIn)?;
        *account = Some(session.account().clone());
        self.write_sign_outs().await?;
        let asked = Asked {
            by: wish.by.clone(),
            request: wish.request.clone(),
            account: session.account().clone(),
            what: wish.what(),
        };
        if self.was_asked(&asked).await? {
            return Ok(self.standing_of(session.account()).await?.phase);
        }
        if let Some(owner) = wish.owner {
            self.ports.packing.ready().await.map_err(Halt::from)?;
            let source = &self.ports.source;
            let readable = source.list(session.account(), owner, None, 1).await;
            readable.map_err(Halt::from)?;
            self.finish_stopping(&session).await?;
        }
        self.save_wish(pass, wish, asked).await
    }

    async fn was_asked(&self, asked: &Asked<H::By>) -> Result<bool, Halt> {
        Ok(self.ports.store.was_asked(asked).await?)
    }

    /// Turned on while a stop is still owed: the stop comes first, so that what was
    /// there is gone before anything new is sent.
    async fn finish_stopping(&self, session: &H::Session) -> Result<(), Halt> {
        let standing = self.standing_of(session.account()).await?;
        if standing.phase != Phase::Stopping {
            return Ok(());
        }
        let stop = self.door.until_shut(self.stop_now(session));
        within(&*self.ports.clock, self.settings.leaving, stop)
            .await
            .unwrap_or(Err(Halt::Failed(Why::Shelf)))
    }

    async fn save_wish(
        &self,
        pass: Pass,
        wish: &Wish<'_, H>,
        asked: Asked<H::By>,
    ) -> Result<Phase, Why> {
        for _ in 0..MOST_RACES {
            let _deciding = self.door.decide(pass).await?;
            let from = self.standing_of(&asked.account).await?;
            let to = match wish.owner {
                Some(owner) => {
                    let request = self.request_id()?;
                    let remembered = self.settings.request_remembered;
                    from.clone()
                        .turned_on(owner.clone(), request, self.now_ms(), remembered)
                }
                None => from.clone().turned_off(),
            };
            let to = to.unwrap_or(from);
            let phase = to.phase;
            let record = Record {
                cause: Cause::Asked,
                by: Some(wish.by.clone()),
                asked: Some(asked.clone()),
            };
            match self
                .change(to, Facts::Keep, Some(record), self.now_ms())
                .await
            {
                Ok(()) => return Ok(phase),
                Err(Halt::Moved) => {
                    if self.was_asked(&asked).await? {
                        return Ok(phase);
                    }
                }
                Err(halt) => return Err(halt.into()),
            }
        }
        Err(Why::Storage)
    }
}
