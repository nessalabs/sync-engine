//! Faults for stand-ins. A stand-in sends each call through [`Broken::call`], and
//! a test picks the call that goes wrong and how.
//!
//! Breaking every call in turn, each in every way, is how a host shows that its
//! adapters and the engine recover together.

use std::sync::{Mutex, MutexGuard, PoisonError};
use tokio::sync::Notify;

/// What happens to a call.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Fault {
    /// It never arrives, and the caller hears so.
    Refuse,
    /// It is done, and the caller hears that it failed.
    LoseAnswer,
    /// The caller hears that it failed, and it is done later, by
    /// [`Broken::late_calls_arrive`].
    ArriveLate,
    /// It is done, and the answer can't be understood.
    Malformed,
    /// It never arrives, and never answers.
    HangBefore,
    /// It is done, and never answers.
    HangAfter,
    /// It waits for [`Broken::go_on`], and then works.
    Wait,
}

/// Every fault that ends or hangs a call, for a test that breaks each call in turn.
pub const EVERY_FAULT: [Fault; 6] = [
    Fault::Refuse,
    Fault::LoseAnswer,
    Fault::ArriveLate,
    Fault::Malformed,
    Fault::HangBefore,
    Fault::HangAfter,
];

#[derive(Default)]
struct Plan {
    calls: usize,
    at: Option<(usize, Fault)>,
    from: Option<(usize, Fault)>,
    next: Option<(usize, Fault)>,
}

type Late = Box<dyn FnOnce() + Send>;

/// Counts calls and breaks the chosen ones.
#[derive(Default)]
pub struct Broken {
    plan: Mutex<Plan>,
    late: Mutex<Vec<Late>>,
    go_on: Notify,
}

impl std::fmt::Debug for Broken {
    fn fmt(&self, out: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        out.debug_struct("Broken")
            .field("calls", &self.calls())
            .finish_non_exhaustive()
    }
}

fn locked<T>(what: &Mutex<T>) -> MutexGuard<'_, T> {
    what.lock().unwrap_or_else(PoisonError::into_inner)
}

impl Broken {
    /// Counts from 0 again and breaks only call number `nth`.
    pub fn break_call(&self, nth: usize, fault: Fault) {
        *locked(&self.plan) = Plan {
            at: Some((nth, fault)),
            ..Plan::default()
        };
    }

    /// Counts from 0 again and breaks call number `nth` and all after it.
    pub fn break_from(&self, nth: usize, fault: Fault) {
        *locked(&self.plan) = Plan {
            from: Some((nth, fault)),
            ..Plan::default()
        };
    }

    /// Breaks the next `count` calls.
    pub fn break_next(&self, count: usize, fault: Fault) {
        locked(&self.plan).next = Some((count, fault));
    }

    /// Breaks every call from now on.
    pub fn break_all(&self, fault: Fault) {
        self.break_from(0, fault);
    }

    /// Breaks nothing any more, and counts from 0 again.
    pub fn heal(&self) {
        *locked(&self.plan) = Plan::default();
    }

    /// How many calls were made since the count last started.
    pub fn calls(&self) -> usize {
        locked(&self.plan).calls
    }

    /// Lets one call go on that waits because of [`Fault::Wait`].
    pub fn go_on(&self) {
        self.go_on.notify_one();
    }

    /// Does every call that was still on its way.
    pub fn late_calls_arrive(&self) {
        let late = std::mem::take(&mut *locked(&self.late));
        for call in late {
            call();
        }
    }

    fn next(&self) -> Option<Fault> {
        let mut plan = locked(&self.plan);
        let call = plan.calls;
        plan.calls += 1;
        if let Some((left, fault)) = plan.next.filter(|next| next.0 > 0) {
            plan.next = Some((left - 1, fault));
            return Some(fault);
        }
        let from = plan.from.filter(|from| from.0 <= call);
        from.or(plan.at.filter(|at| at.0 == call)).map(|one| one.1)
    }

    /// Does `work`, or what the plan says instead. `unreachable` is what the caller
    /// hears when a call failed, `malformed` when its answer made no sense.
    ///
    /// # Errors
    /// The error of `work`, or one of the two given here.
    pub async fn call<T, E>(
        &self,
        unreachable: E,
        malformed: E,
        work: impl FnOnce() -> Result<T, E> + Send + 'static,
    ) -> Result<T, E> {
        match self.next() {
            None => work(),
            Some(Fault::Wait) => {
                self.go_on.notified().await;
                work()
            }
            Some(Fault::Refuse) => Err(unreachable),
            Some(Fault::LoseAnswer) => {
                drop(work());
                Err(unreachable)
            }
            Some(Fault::ArriveLate) => {
                locked(&self.late).push(Box::new(move || drop(work())));
                Err(unreachable)
            }
            Some(Fault::Malformed) => {
                drop(work());
                Err(malformed)
            }
            Some(Fault::HangBefore) => std::future::pending().await,
            Some(Fault::HangAfter) => {
                drop(work());
                std::future::pending().await
            }
        }
    }
}
