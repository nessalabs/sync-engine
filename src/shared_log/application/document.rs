use super::ports::{Merge, MergeProblem, Merged};
use crate::shared_log::domain::{Growth, Limits, WriterId};
use std::sync::Arc;

/// Why a step wasn't let in.
pub(super) enum NoRoom {
    TooLarge,
    Problem(MergeProblem),
}

impl From<MergeProblem> for NoRoom {
    fn from(problem: MergeProblem) -> Self {
        Self::Problem(problem)
    }
}

type Doc<M> = <M as Merge>::Doc;

/// The merged document, and the most it can weigh by now.
pub(super) struct Document<M: Merge> {
    merge: Arc<M>,
    writer: WriterId,
    doc: Doc<M>,
    size: Growth,
}

fn size_of(doc: &impl Merged) -> Result<Growth, MergeProblem> {
    Ok(Growth {
        content: doc.content_bytes(),
        state: doc.lacking(None)?.len(),
    })
}

impl<M: Merge> Document<M> {
    pub(super) fn open(merge: Arc<M>, writer: WriterId) -> Result<Self, MergeProblem> {
        Ok(Self {
            doc: merge.open(writer)?,
            merge,
            writer,
            size: Growth::default(),
        })
    }

    pub(super) fn doc(&self) -> &Doc<M> {
        &self.doc
    }

    pub(super) fn doc_mut(&mut self) -> &mut Doc<M> {
        &mut self.doc
    }

    pub(super) fn measure(&mut self) -> Result<(), MergeProblem> {
        self.size = size_of(&self.doc)?;
        Ok(())
    }

    /// Lets a step in that adds at most `adds`. When it might not fit it is tried on a
    /// copy, and what it really weighs decides.
    pub(super) fn make_room(
        &mut self,
        limits: &Limits,
        adds: Growth,
        step: impl FnOnce(&mut Doc<M>) -> Result<Option<Vec<u8>>, MergeProblem>,
    ) -> Result<(), NoRoom> {
        let most = self.size.and(adds);
        if most.fits(limits) {
            self.size = most;
            return Ok(());
        }
        let state = self.doc.lacking(None)?;
        let before = Growth {
            content: self.doc.content_bytes(),
            state: state.len(),
        };
        let mut trial = self.reopened(&state)?;
        step(&mut trial)?;
        let after = size_of(&trial)?;
        self.doc = self.reopened(&state)?;
        let is_let_in = after.may_follow(before, limits);
        self.size = if is_let_in { after } else { before };
        if is_let_in {
            Ok(())
        } else {
            Err(NoRoom::TooLarge)
        }
    }

    fn reopened(&self, state: &[u8]) -> Result<Doc<M>, MergeProblem> {
        let mut doc = self.merge.open(self.writer)?;
        doc.merge(state)?;
        Ok(doc)
    }
}
