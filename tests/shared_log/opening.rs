use crate::world::{id, with_each_merge, Fact, Toy, World};
use nessa_sync::shared_log::infrastructure::{check_store, PlainMerge, StoreSamples};

with_each_merge!(
    the_host_sees_the_text_at_every_place,
    a_copy_keeps_the_text_and_who_typed_after_it,
    a_fact_about_the_empty_document_keeps_its_place,
    only_the_newest_session_writes,
    no_number_is_given_out_twice_after_the_store_went_back,
    a_removed_log_stays_removed,
    a_log_that_cannot_be_read_is_not_opened,
);

#[tokio::test]
async fn the_store_in_memory_does_what_a_store_must() {
    let world = World::new(PlainMerge);
    let samples: StoreSamples<Toy<PlainMerge>> = StoreSamples {
        person: "ana",
        other: "ben",
        author: "ana's window",
        fact: |_| Fact::Nothing,
    };
    check_store(&*world.ports.store, &samples).await;
    assert_eq!(id("log"), world.log);
}

mod cases {
    use crate::world::{text, write, Fact, TestDoc, TestMerge, Toy, World};
    use nessa_sync::shared_log::application::{
        Entry, LogStore, MergeProblem, OpenProblem, Refusal, StoreProblem,
    };
    use nessa_sync::shared_log::domain::Ended;
    use nessa_sync::shared_log::infrastructure::Noted;

    pub async fn the_host_sees_the_text_at_every_place(merge: impl TestMerge) {
        let (world, mut session) = World::with(merge, "1").await;
        let mut ana = world.join(&mut session, "ana").await;
        ana.types(&mut session, "2").await;
        session.save_copy(Fact::Copied).await.unwrap();
        for more in ["3", "4"] {
            ana.types(&mut session, more).await;
        }
        assert_eq!(session.since_copy().changes, 2);
        assert!(session.since_copy().bytes > 0);
        let mut seen = Vec::new();
        let opened = world.open_seeing(|at| {
            seen.push((at.place, at.doc.body(), at.author.copied(), at.state.len()));
        });
        let session = opened.await.unwrap();
        let expected = [
            (2, "12".to_owned(), None, 3),
            (3, "123".to_owned(), Some("ana"), 3),
            (4, "1234".to_owned(), Some("ana"), 3),
        ];
        assert_eq!(seen, expected);
        assert_eq!((session.place(), session.since_copy().changes), (4, 2));
    }

    pub async fn a_copy_keeps_the_text_and_who_typed_after_it(merge: impl TestMerge) {
        let (world, mut session) = World::with(merge, "x").await;
        let mut ana = world.join(&mut session, "ana").await;
        for _ in 0..100 {
            ana.types(&mut session, "y").await;
        }
        assert_eq!(session.save_copy(Fact::Copied).await, Ok(true));
        assert_eq!(session.since_copy().changes, 0);
        let mut session = world.open().await;
        assert_eq!(session.place(), 101);
        assert_eq!(session.since_copy().changes, 0);
        world.rejoin(&mut session, &mut ana).await.unwrap();
        assert_eq!(ana.types(&mut session, "z").await, 102);
        assert_eq!(text(&mut session), format!("x{}z", "y".repeat(100)));
    }

    pub async fn a_fact_about_the_empty_document_keeps_its_place(merge: impl TestMerge) {
        let world = World::new(merge);
        let mut session = world.open().await;
        let (seen, _) = session.read().unwrap();
        session.settle(seen, Fact::Owed).await.unwrap();
        write(&mut session, 0, 0, "x").await.unwrap();
        let mut owed = Vec::new();
        let opened = world.open_seeing(|at| {
            let is_owed = |one: &Noted<Fact>| one.place == at.place && one.fact == Fact::Owed;
            if at.state.iter().any(is_owed) {
                owed.push((at.place, at.doc.body()));
            }
        });
        opened.await.unwrap();
        assert_eq!(owed, [(0, String::new())]);
    }

    pub async fn only_the_newest_session_writes(merge: impl TestMerge) {
        let (world, mut old) = World::with(merge, "one").await;
        let mut ana = world.join(&mut old, "ana").await;
        let mut new = world.open().await;
        assert!(new.number() > old.number());
        let change = ana.writes(" late");
        assert_eq!(ana.sends(&mut old, &change).await, Err(Refusal::Ended));
        assert_eq!(old.ended(), Some(Ended::Reload));
        assert_eq!(ana.catch_up().await, Some(Ended::Reload));
        assert!(old.read().is_err(), "what is merged there isn't saved");
        assert_eq!(text(&mut new), "one");
        world.rejoin(&mut new, &mut ana).await.unwrap();
        assert_eq!(text(&mut new), "one late");
    }

    pub async fn no_number_is_given_out_twice_after_the_store_went_back(merge: impl TestMerge) {
        for is_elsewhere in [false, true] {
            let (mut world, _) = World::with(merge.clone(), "one").await;
            let (old, log) = (world.ports.store.clone(), world.log.clone());
            let before = old.claim(&log).await.unwrap();
            let backup = old.backup();
            let after = old.claim(&log).await.unwrap();
            let given = old.new_writer(&log, after.session, &"ana").await.unwrap();
            if is_elsewhere {
                world.ports.store = World::new(merge.clone()).ports.store;
            }
            let store = &world.ports.store;
            store.restore(backup);
            let is_refused = store.new_writer(&log, before.session, &"ana").await;
            assert_eq!(is_refused, Err(StoreProblem::Superseded));
            let now = store.claim(&log).await.unwrap();
            for earlier in [&before, &after] {
                let is_refused = store.new_writer(&log, earlier.session, &"ana").await;
                assert_eq!(is_refused, Err(StoreProblem::Superseded));
            }
            let new = store.new_writer(&log, now.session, &"ana").await.unwrap();
            let earlier = [before.writer, after.writer, given];
            assert!(!earlier.contains(&now.writer) && !earlier.contains(&new));
        }
    }

    pub async fn a_removed_log_stays_removed(merge: impl TestMerge) {
        let (world, mut session) = World::with(merge, "one").await;
        let mut ana = world.join(&mut session, "ana").await;
        world.remove().await;
        let change = ana.writes("!");
        assert_eq!(
            ana.sends(&mut session, &change).await,
            Err(Refusal::Removed)
        );
        assert_eq!(ana.catch_up().await, Some(Ended::Removed));
        assert_eq!(session.ready(), Err(Refusal::Removed));
        session.end(Ended::Idle);
        assert_eq!(session.ended(), Some(Ended::Removed), "the first one stays");
        let gone = Some(OpenProblem::Store(StoreProblem::Removed));
        assert_eq!(world.try_open().await.err(), gone);
    }

    pub async fn a_log_that_cannot_be_read_is_not_opened(merge: impl TestMerge) {
        let (world, mut session) = World::with(merge, "one").await;
        write(&mut session, 0, 0, "x").await.unwrap();
        let entry = Entry {
            place: 3,
            change: Some(b"\xff".to_vec()),
            author: None,
            answers: None,
            fact: Fact::Nothing,
        };
        let store = &*world.ports.store;
        let number = session.number();
        LogStore::<Toy<_>>::write(store, &world.log, number, entry)
            .await
            .unwrap();
        let unread = Some(OpenProblem::Merge(MergeProblem::Malformed));
        assert_eq!(world.try_open().await.err(), unread);
    }
}
