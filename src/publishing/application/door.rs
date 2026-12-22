//! Who may work now. Work takes turns, a sign-out shuts the door at once, and a
//! question asked before a sign-out can't be answered in the next session.

use super::changes::Why;
use super::halt::Halt;
use crate::clock::{first, First};
use std::future::Future;
use tokio::sync::{watch, Mutex, MutexGuard};

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
struct Sign {
    departures: u32,
    waits_for_sign_in: bool,
    sign_in_changes: u64,
    interruptions: u64,
}

impl Sign {
    fn is_shut(&self) -> bool {
        self.departures > 0 || self.waits_for_sign_in
    }
}

/// Taken before a question is looked into, and shown when its answer is saved. It
/// is refused after a sign-out or a new sign-in.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Pass(u64);

/// While this is held nobody signs out and no other change is decided. Hold it only
/// to save one change.
#[derive(Debug)]
pub struct Deciding<'a>(#[allow(dead_code)] MutexGuard<'a, ()>);

pub(super) struct Working<'a>(#[allow(dead_code)] MutexGuard<'a, ()>);

pub(super) struct Departure<'a>(&'a Door);

impl Drop for Departure<'_> {
    fn drop(&mut self) {
        self.0.sign.send_modify(|sign| sign.departures -= 1);
    }
}

pub(super) struct Door {
    working: Mutex<()>,
    deciding: Mutex<()>,
    sign: watch::Sender<Sign>,
}

impl Door {
    pub(super) fn new() -> Self {
        Self {
            working: Mutex::new(()),
            deciding: Mutex::new(()),
            sign: watch::Sender::new(Sign::default()),
        }
    }

    /// Ends all work at once. It stays shut until a sign-in is reported after the
    /// departure is over.
    pub(super) fn shut(&self) -> Departure<'_> {
        self.sign.send_modify(|sign| {
            sign.departures += 1;
            sign.waits_for_sign_in = true;
            sign.sign_in_changes += 1;
        });
        Departure(self)
    }

    pub(super) fn open(&self) {
        self.sign.send_modify(|sign| {
            if sign.departures == 0 {
                sign.waits_for_sign_in = false;
            }
            sign.sign_in_changes += 1;
            sign.interruptions += 1;
        });
    }

    pub(super) fn interrupt(&self) {
        self.sign.send_modify(|sign| sign.interruptions += 1);
    }

    pub(super) fn pass(&self) -> Result<Pass, Why> {
        let sign = *self.sign.borrow();
        if sign.is_shut() {
            return Err(Why::SignIn);
        }
        Ok(Pass(sign.sign_in_changes))
    }

    pub(super) async fn working(&self) -> Working<'_> {
        Working(self.working.lock().await)
    }

    pub(super) async fn decide(&self, pass: Pass) -> Result<Deciding<'_>, Why> {
        let held = self.deciding.lock().await;
        if self.pass()? != pass {
            return Err(Why::SignIn);
        }
        Ok(Deciding(held))
    }

    pub(super) async fn last_decision(&self) {
        drop(self.deciding.lock().await);
    }

    /// Drops `work` at a sign-out, a sign-in or when publishing is turned off.
    pub(super) async fn until_interrupted<T>(
        &self,
        work: impl Future<Output = Result<T, Halt>>,
    ) -> Result<T, Halt> {
        self.until(|_| true, work).await
    }

    /// Drops `work` only at a sign-out.
    pub(super) async fn until_shut<T>(
        &self,
        work: impl Future<Output = Result<T, Halt>>,
    ) -> Result<T, Halt> {
        self.until(Sign::is_shut, work).await
    }

    async fn until<T>(
        &self,
        is_over: impl Fn(&Sign) -> bool,
        work: impl Future<Output = Result<T, Halt>>,
    ) -> Result<T, Halt> {
        let mut sign = self.sign.subscribe();
        if sign.borrow_and_update().is_shut() {
            return Err(Halt::Leaving);
        }
        let over = async {
            loop {
                if sign.changed().await.is_err() {
                    return Halt::Interrupted;
                }
                let now = *sign.borrow_and_update();
                if now.is_shut() {
                    return Halt::Leaving;
                }
                if is_over(&now) {
                    return Halt::Interrupted;
                }
            }
        };
        match first(over, work).await {
            First::Left(halt) => Err(halt),
            First::Right(done) => done,
        }
    }
}
