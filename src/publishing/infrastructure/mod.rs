//! A store in memory, and what every store must do.
mod memory;
mod store_check;
pub use memory::{Event, MemoryStore};
pub use store_check::{check_store, StoreSamples};
