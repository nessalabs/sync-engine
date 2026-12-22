//! What the engine asks of a type that is the host's own.

use std::fmt::Debug;

/// A type of the host's that the engine carries.
pub trait Carried: Clone + Debug + Send + Sync + 'static {}
impl<T: Clone + Debug + Send + Sync + 'static> Carried for T {}
