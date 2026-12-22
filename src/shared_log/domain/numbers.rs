/// The first writer number that is not from the log. People who write somewhere else
/// choose theirs from here up.
pub const FIRST_OUTSIDE_WRITER: u32 = 1 << 31;

/// Under which a change is made. One belongs to one person, or to the session itself.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct WriterId(u32);

impl WriterId {
    /// Names a writer.
    pub const fn new(number: u32) -> Self {
        Self(number)
    }

    /// The number.
    pub const fn get(self) -> u32 {
        self.0
    }

    /// Whether it was chosen somewhere else, and not given out by the log.
    pub const fn is_outside(self) -> bool {
        self.0 >= FIRST_OUTSIDE_WRITER
    }
}

/// Which session claimed a log. A later one is higher.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct SessionNumber(u64);

impl SessionNumber {
    /// Names a session.
    pub const fn new(number: u64) -> Self {
        Self(number)
    }

    /// The number.
    pub const fn get(self) -> u64 {
        self.0
    }
}
