use crate::world::with_each_merge;

with_each_merge!(
    a_request_is_done_once,
    a_request_outlives_a_copy_and_a_restart,
    edits_for_an_older_text_are_refused,
    edits_for_another_log_are_refused,
    edits_that_change_nothing_are_still_answered,
    edits_outside_the_text_are_refused_whole,
    only_who_may_write_is_let_in,
    a_fact_names_the_place_it_was_seen_at,
);

mod cases {
    use crate::world::{
        asked, edit, id, text, write, Fact, Session, TestDoc, TestMerge, Toy, World,
    };
    use nessa_sync::shared_log::application::{
        Appended, Ask, At, Event, LogStore, Permission, Refusal, Written,
    };
    use nessa_sync::shared_log::domain::TextEdit;

    async fn agent<M: TestMerge>(
        session: &mut Session<M>,
        request: &str,
        edits: Vec<TextEdit>,
    ) -> Result<Appended, Refusal> {
        let (seen, _) = session.read()?;
        let written = Written {
            seen,
            author: Some("ana's agent"),
            fact: Fact::Owed,
            edits,
        };
        let request = id(request);
        let what = format!("{:?}", written.edits);
        let permission = Permission::Ask(&"ana");
        let asked = asked(&request, &what);
        session.append(Some(asked), permission, written).await
    }

    fn at(place: u64, was_there: bool) -> Result<Appended, Refusal> {
        Ok(Appended { place, was_there })
    }

    pub async fn a_request_is_done_once(merge: impl TestMerge) {
        let (world, mut session) = World::with(merge, "one").await;
        let mut ben = world.join(&mut session, "ben").await;
        let edits = || vec![edit(3, 0, " two"), edit(0, 3, "1")];
        assert_eq!(agent(&mut session, "r", edits()).await, at(2, false));
        assert_eq!(text(&mut session), "1 two");
        let Some(Event::Changed { by, place, .. }) = ben.event().await else {
            panic!("ben was not told");
        };
        assert_eq!((by, place), (Some("ana's agent"), 2));
        write(&mut session, 0, 0, "0 ").await.unwrap();
        assert_eq!(agent(&mut session, "r", edits()).await, at(2, true));
        assert_eq!(text(&mut session), "0 1 two");
        let other = agent(&mut session, "r", vec![edit(0, 0, "x")]).await;
        assert_eq!(other, Err(Refusal::RequestReused));
        assert_eq!(session.place(), 3);
    }

    pub async fn a_request_outlives_a_copy_and_a_restart(merge: impl TestMerge) {
        let (world, mut session) = World::with(merge, "one").await;
        let edits = || vec![edit(3, 0, " two")];
        agent(&mut session, "r", edits()).await.unwrap();
        assert_eq!(session.save_copy(Fact::Copied).await, Ok(true));
        assert_eq!(session.save_copy(Fact::Copied).await, Ok(false));
        let mut session = world.open().await;
        let request = id("r");
        let what = format!("{:?}", edits());
        let asked = asked(&request, &what);
        let answered = session.answered(Permission::Held, &asked);
        assert_eq!(answered.await, Ok(Some(2)));
        assert_eq!(agent(&mut session, "r", edits()).await, at(2, true));
        assert_eq!(text(&mut session), "one two");
    }

    pub async fn edits_for_an_older_text_are_refused(merge: impl TestMerge) {
        let (world, mut session) = World::with(merge, "one").await;
        let mut ana = world.join(&mut session, "ana").await;
        let (seen, _) = session.read().unwrap();
        assert_eq!(seen.place(), 1);
        ana.types(&mut session, "!").await;
        let written = |seen| Written {
            seen,
            edits: vec![edit(0, 0, "x")],
            author: None,
            fact: Fact::Nothing,
        };
        let moved = session.append(None, Permission::Held, written(seen)).await;
        assert_eq!(moved, Err(Refusal::Moved));
        assert_eq!(session.settle(seen, Fact::Owed).await, Err(Refusal::Moved));
        let (seen, _) = session.read().unwrap();
        let mut next = world.open().await;
        let other = next.append(None, Permission::Held, written(seen)).await;
        assert_eq!(other, Err(Refusal::Moved), "it is of another session");
        assert_eq!(text(&mut next), "one!");
    }

    /// Two logs count their sessions and places apart, so both can be the same.
    pub async fn edits_for_another_log_are_refused(merge: impl TestMerge) {
        let (_, mut one) = World::with(merge.clone(), "one").await;
        let (_, mut two) = World::with(merge, "two").await;
        assert_eq!((one.number(), one.place()), (two.number(), two.place()));
        let (seen, _) = one.read().unwrap();
        assert_eq!(two.settle(seen, Fact::Owed).await, Err(Refusal::Moved));
        let written = Written {
            seen,
            edits: vec![edit(0, 0, "x")],
            author: None,
            fact: Fact::Nothing,
        };
        let other = two.append(None, Permission::Held, written).await;
        assert_eq!(other, Err(Refusal::Moved));
        assert_eq!(text(&mut two), "two");
    }

    pub async fn edits_that_change_nothing_are_still_answered(merge: impl TestMerge) {
        let (world, mut session) = World::with(merge, "one").await;
        let mut ben = world.join(&mut session, "ben").await;
        assert_eq!(agent(&mut session, "r", Vec::new()).await, at(1, false));
        write(&mut session, 0, 0, "x").await.unwrap();
        assert_eq!(agent(&mut session, "r", Vec::new()).await, at(1, true));
        let told = ben.event().await;
        assert!(matches!(told, Some(Event::Changed { place: 2, .. })));
        world.open().await;
    }

    pub async fn edits_outside_the_text_are_refused_whole(merge: impl TestMerge) {
        let (_, mut session) = World::with(merge, "a\u{1F600}b").await;
        for wrong in [
            edit(9, 0, "x"),
            edit(4, 9, ""),
            edit(2, 0, "x"),
            edit(1, 1, ""),
        ] {
            let edits = vec![edit(0, 1, ""), wrong.clone()];
            let refused = agent(&mut session, "r", edits).await;
            assert_eq!(refused, Err(Refusal::Invalid), "{wrong:?}");
            assert_eq!(text(&mut session), "a\u{1F600}b");
        }
        let emoji = vec![edit(0, 1, ""), edit(0, 4, "\u{e9}")];
        assert_eq!(agent(&mut session, "r", emoji).await, at(2, false));
        assert_eq!(text(&mut session), "\u{e9}b");
    }

    pub async fn only_who_may_write_is_let_in(merge: impl TestMerge) {
        let (world, mut session) = World::with(merge, "one").await;
        let edits = || vec![edit(0, 0, "x")];
        for most in [Some(Ask::Read), None] {
            world.ports.access.allow("ana", most);
            let refused = agent(&mut session, "r", edits()).await;
            assert_eq!(refused, Err(Refusal::ReadOnly));
        }
        world.ports.access.allow("ana", Some(Ask::Write));
        let fault = nessa_sync::broken::Fault::Refuse;
        world.ports.access.faults.break_next(1, fault);
        let unknown = agent(&mut session, "r", edits()).await;
        assert_eq!(unknown, Err(Refusal::Unavailable));
        world.ports.store.faults.break_next(1, fault);
        let unknown = agent(&mut session, "r", edits()).await;
        assert_eq!(unknown, Err(Refusal::Unavailable), "the receipt");
        assert_eq!(agent(&mut session, "r", edits()).await, at(2, false));
        world.ports.access.allow("ana", None);
        let refused = agent(&mut session, "r", edits()).await;
        assert_eq!(refused, Err(Refusal::ReadOnly), "also for an answer");
    }

    pub async fn a_fact_names_the_place_it_was_seen_at<M: TestMerge>(merge: M) {
        let (world, mut session) = World::with(merge, "one").await;
        write(&mut session, 3, 0, " two").await.unwrap();
        let (seen, doc) = session.read().unwrap();
        let body = doc.body();
        session.settle(seen, Fact::Owed).await.unwrap();
        write(&mut session, 7, 0, " three").await.unwrap();
        let claimed = LogStore::<crate::world::Toy<M>>::claim(&*world.ports.store, &world.log);
        let facts = claimed.await.unwrap().state;
        let owed: Vec<_> = facts.iter().filter(|one| one.fact == Fact::Owed).collect();
        assert_eq!(owed.len(), 1);
        let mut there = None;
        let see = |at: At<'_, Toy<M>>| {
            if at.place == owed[0].place {
                there = Some(at.doc.body());
            }
        };
        world.open_seeing(see).await.unwrap();
        assert_eq!(there, Some(body));
    }
}
