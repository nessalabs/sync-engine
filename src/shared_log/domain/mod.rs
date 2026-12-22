//! Rules without I/O: numbers, sizes, pieces, and what a session may do next.

mod edits;
mod limits;
mod numbers;
mod pieces;
mod progress;
mod room;

pub use crate::replication::domain::Id;
pub use edits::TextEdit;
pub use limits::{Growth, Limits};
pub use numbers::{SessionNumber, WriterId, FIRST_OUTSIDE_WRITER};
pub(super) use pieces::Pieces;
pub use pieces::{Piece, PieceProblem};
pub(super) use progress::Progress;
pub use progress::{Ended, NotReady};
pub(super) use room::{Contradiction, Numbers};
pub use room::{Next, RoomPlace, Start, Welcome, WhyReplace};
