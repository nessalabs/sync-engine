/// How much one session takes on.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Limits {
    /// The content people see. A change that makes it smaller is let in above this.
    pub content_bytes: usize,
    /// The merged state, which also remembers what was deleted.
    pub state_bytes: usize,
    /// One change that a connection brings, with all its pieces. The host's own edits are
    /// held to the content and the merged state alone.
    pub change_bytes: usize,
    /// Connections at once.
    pub connections: usize,
    /// What one connection hasn't read yet. One that falls behind has to join again.
    /// People who come or go one after the other, up to this many, count as one.
    pub waiting_events: usize,
    /// What one connection shows of itself, such as a cursor.
    pub presence_bytes: usize,
    /// New writer numbers one change from outside may bring.
    pub new_outside_writers: usize,
    /// People from outside that one connection can show.
    pub shown_outside: usize,
}

impl Limits {
    /// The usual limits for a document of this size.
    pub const fn for_content(content_bytes: usize) -> Self {
        Self {
            content_bytes,
            state_bytes: content_bytes.saturating_mul(2),
            change_bytes: content_bytes.saturating_mul(2),
            connections: 64,
            waiting_events: 256,
            presence_bytes: 1024,
            new_outside_writers: 8,
            shown_outside: 256,
        }
    }
}

/// How large something is, or the most it can grow.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct Growth {
    /// Bytes of content.
    pub content: usize,
    /// Bytes of merged state.
    pub state: usize,
}

impl Growth {
    pub(crate) fn and(self, more: Self) -> Self {
        Self {
            content: self.content.saturating_add(more.content),
            state: self.state.saturating_add(more.state),
        }
    }

    pub(crate) fn fits(self, limits: &Limits) -> bool {
        self.content <= limits.content_bytes && self.state <= limits.state_bytes
    }

    pub(crate) fn may_follow(self, before: Self, limits: &Limits) -> bool {
        self.state <= limits.state_bytes
            && (self.content <= limits.content_bytes || self.content <= before.content)
    }
}
