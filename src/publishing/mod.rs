//! Making a remote shelf say what a local source says, one entry for each item.
//!
//! The shelf runs none of our code and can't read what it keeps. A
//! [`Publisher`](application::Publisher) follows an [`ItemSource`], packs what is
//! wanted, and keeps the entries right through lost answers, late requests,
//! restarts, sign-outs and a second device that stops it. A
//! [`ShelfReader`](application::ShelfReader) shows what the account's other devices
//! published. `domain` decides from saved facts alone, `application` owns the order of
//! calls, and `infrastructure` has a store in memory and the check that every store must
//! pass.
//!
//! The rules are followed by `PublishedItem.tla`, `PublishingRun.tla` and
//! `ShelfRead.tla` in `docs/state/tla`. No module starts background work: the host
//! runs [`Publisher::run`](application::Publisher::run), or calls `work` itself.
//!
//! [`ItemSource`]: application::ItemSource

/// The publisher, the reader, their ports and what it tells them.
pub mod application;
/// Decisions without I/O.
pub mod domain;
/// A store in memory, and the check for a host's own.
pub mod infrastructure;
