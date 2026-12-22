//! Decisions without I/O: what to do next, from what is saved.

mod item;
mod standing;
mod waits;

pub use crate::replication::domain::Id;
pub use item::{Fact, Item, ItemStep, There, Trouble};
pub use standing::{LastStart, Phase, Standing, StandingStep};
pub use waits::{wait_after, Waits, FIRST_WAIT, LONGEST_WAIT};
