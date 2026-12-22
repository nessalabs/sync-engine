/// Why a session is over, or one connection to it.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Ended {
    /// The log is gone for good.
    Removed,
    /// The session can't go on. Joining again opens the log anew.
    Reload,
    /// Nobody needed it any more.
    Idle,
    /// This connection's access ended.
    AccessEnded,
    /// This connection didn't read what it was told in time.
    Behind,
    /// This connection left.
    Left,
}

/// Why a session takes nothing now.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum NotReady {
    /// It is over.
    Ended(Ended),
    /// A write began and nobody heard its answer, so what is merged here may be ahead
    /// of the log.
    Unconfirmed,
}

/// Where a session is in its log. The merged document is the text at `place` whenever
/// this is ready.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Progress {
    place: u64,
    copied: u64,
    is_saving: bool,
    ended: Option<Ended>,
}

impl Progress {
    /// Of a log whose saved copy goes through `copied`, 0 for none.
    pub(crate) fn from_copy(copied: u64) -> Self {
        Self {
            place: copied,
            copied,
            is_saving: false,
            ended: None,
        }
    }

    pub(crate) fn place(&self) -> u64 {
        self.place
    }

    pub(crate) fn next_place(&self) -> Option<u64> {
        self.place.checked_add(1)
    }

    /// Reads one more change of the log. False when it isn't the next one.
    pub(crate) fn reads(&mut self, place: u64) -> bool {
        let is_next = self.next_place() == Some(place);
        if is_next {
            self.place = place;
        }
        is_next
    }

    pub(crate) fn ended(&self) -> Option<Ended> {
        self.ended
    }

    pub(crate) fn ready(&self) -> Result<(), NotReady> {
        match self.ended {
            Some(ended) => Err(NotReady::Ended(ended)),
            None if self.is_saving => Err(NotReady::Unconfirmed),
            None => Ok(()),
        }
    }

    pub(crate) fn saves(&mut self) {
        self.is_saving = true;
    }

    pub(crate) fn saved(&mut self, place: u64) {
        self.is_saving = false;
        self.place = place;
    }

    pub(crate) fn has_uncopied(&self) -> bool {
        self.copied < self.place
    }

    pub(crate) fn copied(&mut self) {
        self.is_saving = false;
        self.copied = self.place;
    }

    pub(crate) fn end(&mut self, why: Ended) -> Ended {
        *self.ended.get_or_insert(why)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_log_is_read_without_a_gap() {
        let mut progress = Progress::from_copy(4);
        for wrong in [0, 4, 6] {
            assert!(!progress.reads(wrong), "{wrong}");
        }
        assert!(progress.reads(5) && progress.reads(6));
        assert!(!progress.reads(6));
        assert!(progress.has_uncopied());
        assert_eq!(progress.place(), 6);
        assert!(!Progress::from_copy(u64::MAX).reads(0));
    }
}
