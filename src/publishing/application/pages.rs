//! Following a list on the shelf that could be wrong about its end.

use super::halt::Halt;
use super::ports::{Host, OpenRun, Page, Shelf, ShelfProblem};
use super::publisher::Publisher;
use crate::publishing::domain::Id;

pub(super) const MOST_RUN_PAGES: usize = 100;
pub(super) const MOST_ENTRY_PAGES: usize = 2_000;

pub(super) struct Pages {
    after: Option<String>,
    left: usize,
}

impl Pages {
    pub(super) fn at_most(pages: usize) -> Self {
        Self {
            after: None,
            left: pages,
        }
    }

    pub(super) fn after(&self) -> Option<&str> {
        self.after.as_deref()
    }

    /// Goes to the next page. A list that repeats itself or doesn't end is malformed.
    pub(super) fn has_more(&mut self, next: Option<String>) -> Result<bool, ShelfProblem> {
        if next.is_none() {
            return Ok(false);
        }
        self.left = self.left.saturating_sub(1);
        if self.left == 0 || next == self.after {
            return Err(ShelfProblem::Malformed);
        }
        self.after = next;
        Ok(true)
    }
}

impl<H: Host> Publisher<H> {
    pub(super) async fn open_run(
        &self,
        session: &H::Session,
        device: &Id,
    ) -> Result<Option<u64>, Halt> {
        let whole = |problem| Halt::from(problem).not_one_item();
        let mut pages = Pages::at_most(MOST_RUN_PAGES);
        loop {
            let page: Page<OpenRun> = self
                .ports
                .shelf
                .runs(session, pages.after())
                .await
                .map_err(whole)?;
            if let Some(open) = page.items.iter().find(|one| one.device == *device) {
                return Ok(Some(open.run));
            }
            if !pages.has_more(page.next).map_err(whole)? {
                return Ok(None);
            }
        }
    }
}

#[cfg(test)]
#[path = "../../../tests/publishing/pages.rs"]
mod tests;
