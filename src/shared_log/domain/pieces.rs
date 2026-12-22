/// One piece of a change that was sent in several.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Piece<'a> {
    /// Its place, from 0. A new 0 starts over.
    pub at: u32,
    /// Its bytes.
    pub data: &'a [u8],
    /// Whether another one follows.
    pub more: bool,
}

/// Why a piece wasn't taken. All before it are dropped too.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PieceProblem {
    /// One is missing before it.
    Gap,
    /// The change is larger than allowed.
    TooLarge,
}

#[derive(Debug, Default)]
pub(crate) struct Pieces {
    next: u32,
    bytes: Vec<u8>,
}

impl Pieces {
    pub(crate) fn add(
        &mut self,
        piece: Piece<'_>,
        most_bytes: usize,
    ) -> Result<Option<Vec<u8>>, PieceProblem> {
        if piece.at == 0 {
            *self = Self::default();
        } else if piece.more && piece.at.checked_add(1) == Some(self.next) {
            return Ok(None);
        }
        let mut before = std::mem::take(self);
        let after = piece.at.checked_add(1).filter(|_| piece.at == before.next);
        let next = after.ok_or(PieceProblem::Gap)?;
        if piece.data.len() > most_bytes.saturating_sub(before.bytes.len()) {
            return Err(PieceProblem::TooLarge);
        }
        before.bytes.extend_from_slice(piece.data);
        if !piece.more {
            return Ok(Some(before.bytes));
        }
        *self = Self { next, ..before };
        Ok(None)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn piece(at: u32, data: &[u8], more: bool) -> Piece<'_> {
        Piece { at, data, more }
    }

    #[test]
    fn pieces_make_one_change() {
        let mut pieces = Pieces::default();
        for again in [0, 0, 1, 1] {
            assert_eq!(pieces.add(piece(again, b"ab", true), 5), Ok(None));
        }
        let whole = pieces.add(piece(2, b"c", false), 5);
        assert_eq!(whole, Ok(Some(b"ababc".to_vec())));
        let gap = pieces.add(piece(1, b"c", false), 5);
        assert_eq!(gap, Err(PieceProblem::Gap));
    }

    #[test]
    fn a_change_has_a_most() {
        let mut pieces = Pieces::default();
        assert_eq!(pieces.add(piece(0, b"abc", true), 5), Ok(None));
        let over = pieces.add(piece(1, b"def", false), 5);
        assert_eq!(over, Err(PieceProblem::TooLarge));
        let gone = pieces.add(piece(1, b"d", false), 5);
        assert_eq!(gone, Err(PieceProblem::Gap));
    }
}
