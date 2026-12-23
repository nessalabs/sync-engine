//! A store in memory, what every store must do, and the merges.

mod memory;
mod plain;
mod store_check;
#[cfg(feature = "yrs")]
mod yrs;

pub use memory::{Backup, MemoryStore, Noted};
pub use plain::{PlainDoc, PlainMerge};
pub use store_check::{check_store, StoreSamples};
#[cfg(feature = "yrs")]
pub use yrs::{YrsDoc, YrsMerge};
