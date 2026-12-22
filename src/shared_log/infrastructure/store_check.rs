//! Checks a host's store against what a session rests on.

use crate::shared_log::application::{
    Change, Claimed, Copy, Entry, Host, LogStore, Receipt, StoreProblem,
};
use crate::shared_log::domain::{Id, SessionNumber, WriterId, FIRST_OUTSIDE_WRITER};

/// Values of the host's own types to check its store with.
pub struct StoreSamples<H: Host> {
    /// Somebody.
    pub person: H::Person,
    /// Somebody else.
    pub other: H::Person,
    /// Who makes changes.
    pub author: H::Author,
    /// A fact that asks for nothing, for a write at this place.
    pub fact: fn(u64) -> H::Fact,
}

fn id(text: &str) -> Id {
    Id::new(text).expect("a short id")
}

struct Check<'a, H: Host> {
    store: &'a H::Store,
    samples: &'a StoreSamples<H>,
    log: Id,
}

type Saved = Result<(), StoreProblem>;

impl<H: Host> Check<'_, H> {
    async fn claim(&self) -> Claimed<H::Author, H::State> {
        self.store.claim(&self.log).await.expect("a claim")
    }

    fn entry(&self, place: u64, byte: Option<u8>) -> Entry<H::Person, H::Author, H::Fact> {
        Entry {
            place,
            change: byte.map(|byte| vec![byte]),
            author: byte.map(|_| self.samples.author.clone()),
            answers: None,
            fact: (self.samples.fact)(place),
        }
    }

    async fn write(&self, session: SessionNumber, place: u64, byte: Option<u8>) -> Saved {
        let entry = self.entry(place, byte);
        self.store.write(&self.log, session, entry).await
    }

    async fn copy(&self, session: SessionNumber, through: u64) -> Saved {
        let copy = Copy {
            through,
            bytes: vec![99],
        };
        let fact = (self.samples.fact)(through);
        self.store.save_copy(&self.log, session, copy, fact).await
    }

    fn changes(&self, from: u64, to: u64) -> Vec<Change<H::Author>> {
        let change = |place: u64| Change {
            place,
            bytes: vec![place.to_le_bytes()[0]],
            author: Some(self.samples.author.clone()),
        };
        (from..=to).map(change).collect()
    }

    async fn takes_writes_in_order_from_the_newest_session(&self) {
        let first = self.claim().await;
        assert!(first.copy.is_none(), "a new log has no copy");
        assert_eq!(first.changes, [], "a new log is empty");
        assert_eq!(self.write(first.session, 1, Some(1)).await, Ok(()));
        let now = self.claim().await;
        assert!(now.session > first.session, "a later session is higher");
        assert_ne!(now.writer, first.writer, "each session has its own number");
        assert_eq!(now.changes, self.changes(1, 1), "a saved change is there");
        let late = Err(StoreProblem::Superseded);
        assert_eq!(self.write(first.session, 2, Some(2)).await, late);
        assert_eq!(self.write(first.session, 1, None).await, late);
        assert_eq!(self.copy(first.session, 1).await, late);
        for wrong in [1, 3] {
            let refused = self.write(now.session, wrong, Some(9)).await;
            assert_eq!(refused, Err(StoreProblem::Corrupt), "a change at {wrong}");
        }
        for wrong in [0, 2] {
            let refused = self.write(now.session, wrong, None).await;
            assert_eq!(refused, Err(StoreProblem::Corrupt), "a fact at {wrong}");
        }
        assert_eq!(self.write(now.session, 1, None).await, Ok(()));
        assert_eq!(self.write(now.session, 2, Some(2)).await, Ok(()));
        let read = self.claim().await;
        assert_eq!(
            read.changes,
            self.changes(1, 2),
            "refused writes left nothing"
        );
    }

    async fn gives_each_number_to_one_person(&self) {
        let StoreSamples { person, other, .. } = self.samples;
        let now = self.claim().await;
        let (store, log) = (self.store, &self.log);
        let one = store.new_writer(log, now.session, person).await;
        let one = one.expect("a writer number");
        let two = store.new_writer(log, now.session, other).await;
        let two = two.expect("a writer number");
        assert!(one != two && one != now.writer && two != now.writer);
        assert!(!one.is_outside() && !two.is_outside() && !now.writer.is_outside());
        assert_eq!(store.holder(log, one).await, Ok(Some(person.clone())));
        assert_eq!(store.holder(log, two).await, Ok(Some(other.clone())));
        for nobodys in [now.writer, WriterId::new(0), WriterId::new(1_000_000)] {
            assert_eq!(store.holder(log, nobodys).await, Ok(None), "{nobodys:?}");
        }
        for outside in [FIRST_OUTSIDE_WRITER, u32::MAX].map(WriterId::new) {
            assert_eq!(store.holder(log, outside).await, Ok(None));
            for asks in [person, person, other] {
                let held = store.hold_writer(log, now.session, outside, asks).await;
                assert_eq!(held, Ok(person.clone()), "the first keeps {outside:?}");
            }
        }
        let later = self.claim().await;
        let late = Err(StoreProblem::Superseded);
        assert_eq!(store.new_writer(log, now.session, person).await, late);
        let outside = WriterId::new(FIRST_OUTSIDE_WRITER + 1);
        let held = store.hold_writer(log, now.session, outside, person);
        assert_eq!(held.await, Err(StoreProblem::Superseded));
        assert_eq!(store.holder(log, outside).await, Ok(None));
        let next = store.new_writer(log, later.session, person).await;
        let next = next.expect("a writer number");
        assert!(![one, two, now.writer, later.writer].contains(&next));
    }

    async fn receipt(&self, person: &H::Person, request: &str) -> Option<Receipt> {
        let receipt = self.store.receipt(&self.log, person, &id(request)).await;
        receipt.expect("an answer")
    }

    async fn keeps_receipts(&self) {
        let StoreSamples { person, other, .. } = self.samples;
        let now = self.claim().await;
        let receipt = Receipt {
            place: 3,
            asked: [7; 32],
        };
        let entry = Entry {
            answers: Some((person.clone(), id("asked"), receipt)),
            ..self.entry(3, Some(3))
        };
        let saved = self.store.write(&self.log, now.session, entry).await;
        assert_eq!(saved, Ok(()));
        let alone = Receipt {
            place: 3,
            asked: [8; 32],
        };
        let entry = Entry {
            answers: Some((other.clone(), id("asked"), alone)),
            ..self.entry(3, None)
        };
        let saved = self.store.write(&self.log, now.session, entry).await;
        assert_eq!(saved, Ok(()), "two people may use one request id");
        assert_eq!(self.receipt(person, "asked").await, Some(receipt));
        assert_eq!(self.receipt(other, "asked").await, Some(alone));
        assert_eq!(self.receipt(person, "other").await, None);
    }

    async fn copies_only_at_the_end(&self) {
        let now = self.claim().await;
        for wrong in [2, 4] {
            let refused = self.copy(now.session, wrong).await;
            assert_eq!(refused, Err(StoreProblem::Corrupt), "a copy at {wrong}");
        }
        assert_eq!(self.claim().await.changes, self.changes(1, 3));
        let now = self.claim().await;
        assert_eq!(self.copy(now.session, 3).await, Ok(()));
        assert_eq!(self.write(now.session, 4, Some(4)).await, Ok(()));
        let read = self.claim().await;
        let copy = Copy {
            through: 3,
            bytes: vec![99],
        };
        assert_eq!(read.copy, Some(copy));
        assert_eq!(read.changes, self.changes(4, 4), "only what came after");
        let StoreSamples { person, .. } = self.samples;
        assert!(self.receipt(person, "asked").await.is_some());
        let outside = WriterId::new(FIRST_OUTSIDE_WRITER);
        let holder = self.store.holder(&self.log, outside).await;
        assert_eq!(holder, Ok(Some(person.clone())));
    }

    async fn stays_removed(&self) {
        let now = self.claim().await;
        for log in [&self.log, &self.log, &id("check-never")] {
            assert_eq!(self.store.remove(log).await, Ok(()));
            let claimed = self.store.claim(log).await;
            assert_eq!(claimed.err(), Some(StoreProblem::Removed));
        }
        let late = self.write(now.session, 5, Some(5)).await;
        assert_eq!(late, Err(StoreProblem::Removed));
        assert_eq!(self.receipt(&self.samples.person, "asked").await, None);
    }

    async fn keeps_logs_apart(&self) {
        let mine = self.claim().await;
        let beside = Check {
            log: id("check-beside"),
            ..*self
        };
        let theirs = beside.claim().await;
        assert_eq!(theirs.changes, []);
        let (one, two) = (mine.session, theirs.session);
        assert_eq!(beside.write(two, 1, Some(1)).await, Ok(()));
        assert_eq!(self.write(one, 5, None).await, Err(StoreProblem::Corrupt));
        assert_eq!(self.write(one, 4, None).await, Ok(()));
        let outside = WriterId::new(FIRST_OUTSIDE_WRITER);
        assert_eq!(self.store.holder(&beside.log, outside).await, Ok(None));
    }
}

/// Runs `store` through everything a session needs from it. It uses logs whose ids
/// begin with `check-`, so give it an empty store.
///
/// # Panics
/// At the first thing the store does wrong.
pub async fn check_store<H: Host>(store: &H::Store, samples: &StoreSamples<H>) {
    let check = Check::<H> {
        store,
        samples,
        log: id("check-log"),
    };
    check.takes_writes_in_order_from_the_newest_session().await;
    check.gives_each_number_to_one_person().await;
    check.keeps_receipts().await;
    check.copies_only_at_the_end().await;
    check.keeps_logs_apart().await;
    check.stays_removed().await;
}
