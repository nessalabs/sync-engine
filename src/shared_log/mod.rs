//! One log that many people change at once.
//!
//! A [`LogSession`](application::LogSession) is the only writer of its log while it
//! is open. It checks each change, merges it, saves it, and only then shows it to
//! the others. A merge that commutes, such as Yjs, gives everybody the same text.
//! `domain` holds rules without I/O, `application` owns the order of calls, and
//! `infrastructure` has a store in memory, the check that every store must pass, and
//! two merges: one for tests, and Yjs behind the feature `yrs`.
//!
//! The rules are followed by `docs/state/tla/SharedLog.tla`. A session starts no work
//! of its own. The host holds it, one caller at a time.

/// The session, its ports and what it tells.
pub mod application;
/// Rules without I/O.
pub mod domain;
/// A store in memory, the check for a host's own, and the merges.
pub mod infrastructure;
