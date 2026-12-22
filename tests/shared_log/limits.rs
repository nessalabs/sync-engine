use crate::world::{text, with_each_merge, yjs, TestDoc, World};
use nessa_sync::shared_log::application::{Merged, Refusal};

with_each_merge!(
    a_text_has_a_most_and_may_always_shrink,
    a_change_comes_in_pieces,
    the_hosts_own_edits_are_held_to_what_the_document_may_weigh,
    only_so_many_connect,
    who_falls_behind_joins_again,
    whoever_joins_is_not_shown_who_was_just_let_go,
    what_somebody_shows_has_a_most,
);

/// Deleted letters stay in a Yjs history, so typing and deleting fills it too.
#[tokio::test]
async fn a_long_history_has_a_most() {
    let world = World::sized(yjs(), 1024);
    let (world, mut session) = world.holding("").await;
    let mut ana = world.join(&mut session, "ana").await;
    let mut typed = 0;
    let refused = loop {
        let change = ana.edits(0, 0, "a");
        match ana.sends(&mut session, &change).await {
            Ok(_) => typed += 1,
            Err(refused) => break refused,
        }
    };
    assert_eq!(refused, Refusal::TooLarge);
    assert!(typed > 100 && typed < 1024, "{typed}");
    let state = ana.doc.lacking(None).unwrap();
    assert!(state.len() > world.limits.state_bytes);
    let mut session = world.open().await;
    let late = world.join(&mut session, "ben").await;
    assert!(late.joined.lacking.len() <= world.limits.state_bytes);
    crate::world::write(&mut session, 0, typed, "b")
        .await
        .unwrap();
    assert_eq!(text(&mut session), "b", "one cut makes room again");
}

#[tokio::test]
async fn many_cuts_in_one_change_count_as_what_they_weigh() {
    let world = World::sized(yjs(), 4096);
    let (world, mut session) = world.holding("").await;
    let mut ana = world.join(&mut session, "ana").await;
    for _ in 0..8 {
        let change = ana.edits(0, 0, &"x".repeat(512));
        ana.sends(&mut session, &change).await.unwrap();
    }
    let have = ana.doc.state();
    for at in 0..819 {
        ana.edits(at + 1, 1, "");
    }
    let cuts = ana.doc.lacking(Some(&have)).unwrap();
    let refused = ana.sends(&mut session, &cuts).await;
    assert_eq!(refused, Err(Refusal::TooLarge));
    assert_eq!(text(&mut session).len(), 4096);
    assert_eq!(ana.doc.body().len(), 4096 - 819);
}

mod cases {
    use crate::world::{text, write, TestMerge, World};
    use nessa_sync::shared_log::application::{Event, Refusal};
    use nessa_sync::shared_log::domain::{Ended, Piece};

    pub async fn a_text_has_a_most_and_may_always_shrink(merge: impl TestMerge) {
        let mut world = World::sized(merge, 100);
        world.limits.state_bytes = 1 << 20;
        world.limits.change_bytes = 1 << 20;
        let (mut world, mut session) = world.holding(&"x".repeat(96)).await;
        let mut ana = world.join(&mut session, "ana").await;
        let long = ana.writes("12345");
        let refused = ana.sends(&mut session, &long).await;
        assert_eq!(refused, Err(Refusal::TooLarge));
        assert_eq!(
            write(&mut session, 0, 0, "12345").await,
            Err(Refusal::TooLarge)
        );
        assert_eq!(session.place(), 1);
        assert_eq!(write(&mut session, 0, 5, "12345").await, Ok(2));
        assert_eq!(write(&mut session, 0, 0, "1234").await, Ok(3));
        world.limits.content_bytes = 50;
        let mut session = world.open().await;
        let mut ana = world.join(&mut session, "ana").await;
        let shorter = ana.edits(0, 10, "");
        ana.sends(&mut session, &shorter).await.unwrap();
        let same = ana.edits(0, 1, "y");
        ana.sends(&mut session, &same).await.unwrap();
        let longer = ana.writes("z");
        let refused = ana.sends(&mut session, &longer).await;
        assert_eq!(refused, Err(Refusal::TooLarge));
        assert_eq!(text(&mut session).len(), 90);
        world.limits.change_bytes = longer.len() - 1;
        let mut session = world.open().await;
        let ben = world.join(&mut session, "ben").await;
        let refused = ben.sends(&mut session, &longer).await;
        assert_eq!(refused, Err(Refusal::TooLarge));
    }

    pub async fn the_hosts_own_edits_are_held_to_what_the_document_may_weigh(
        merge: impl TestMerge,
    ) {
        let mut world = World::sized(merge, 1 << 16);
        world.limits.state_bytes = 1 << 20;
        world.limits.change_bytes = 100;
        let mut session = world.open().await;
        let mut ana = world.join(&mut session, "ana").await;
        let whole = "x".repeat(1_000);
        assert_eq!(write(&mut session, 0, 0, &whole).await, Ok(1));
        ana.agrees(&mut session).await;
        assert_eq!(text(&mut session), whole);
    }

    pub async fn a_change_comes_in_pieces(merge: impl TestMerge) {
        let (world, mut session) = World::with(merge, "one").await;
        let mut ana = world.join(&mut session, "ana").await;
        let change = ana.writes(" in pieces");
        let (first, last) = change.split_at(change.len() / 2);
        let piece = |at, data, more| Piece { at, data, more };
        let connection = ana.writer();
        let gap = session.add_piece(connection, piece(1, last, false));
        assert_eq!(gap, Err(Refusal::Invalid));
        let waits = session.add_piece(connection, piece(0, first, true));
        assert_eq!(waits, Ok(None));
        let whole = session.add_piece(connection, piece(1, last, false));
        assert_eq!(whole, Ok(Some(change.clone())));
        let huge = vec![0; world.limits.change_bytes + 1];
        let refused = session.add_piece(connection, piece(0, &huge, true));
        assert_eq!(refused, Err(Refusal::TooLarge));
        assert_eq!(text(&mut session), "one");
    }

    pub async fn only_so_many_connect(merge: impl TestMerge) {
        let mut world = World::new(merge);
        world.limits.connections = 2;
        let mut session = world.open().await;
        let _ana = world.join(&mut session, "ana").await;
        let ben = world.join(&mut session, "ben").await;
        let refused = world.try_join(&mut session, "cam").await;
        assert_eq!(refused.err(), Some(Refusal::Full));
        drop(ben);
        world.join(&mut session, "cam").await;
    }

    pub async fn who_falls_behind_joins_again(merge: impl TestMerge) {
        let mut world = World::new(merge);
        world.limits.waiting_events = 4;
        let mut session = world.open().await;
        let mut slow = world.join(&mut session, "ben").await;
        let mut ana = world.join(&mut session, "ana").await;
        for _ in 0..4 {
            ana.types(&mut session, "y").await;
        }
        let ended = Some(Event::Ended(Ended::Behind));
        assert_eq!(slow.event().await, ended, "it is never told a part");
        let left = ana.event().await;
        assert!(matches!(left, Some(Event::Presence { here: true, .. })));
        world.rejoin(&mut session, &mut slow).await.unwrap();
        slow.agrees(&mut session).await;
        for _ in 0..10 {
            session.show_self(ana.writer(), Some(vec![1])).unwrap();
        }
        ana.types(&mut session, "z").await;
        slow.agrees(&mut session).await;
    }

    pub async fn whoever_joins_is_not_shown_who_was_just_let_go(merge: impl TestMerge) {
        let mut world = World::new(merge);
        world.limits.waiting_events = 1;
        let mut session = world.open().await;
        let mut slow = world.join(&mut session, "ana").await;
        assert_eq!(write(&mut session, 0, 0, "x").await, Ok(1));
        let mut late = world.join(&mut session, "ben").await;
        assert_eq!(slow.catch_up().await, Some(Ended::Behind));
        assert_eq!(late.event().await, None);
    }

    pub async fn what_somebody_shows_has_a_most(merge: impl TestMerge) {
        let (world, mut session) = World::with(merge, "one").await;
        let ana = world.join(&mut session, "ana").await;
        let most = world.limits.presence_bytes;
        let fits = session.show_self(ana.writer(), Some(vec![0; most]));
        assert_eq!(fits, Ok(()));
        let over = session.show_self(ana.writer(), Some(vec![0; most + 1]));
        assert_eq!(over, Err(Refusal::TooLarge));
        session.disconnect(ana.writer(), Ended::Left);
        let gone = session.show_self(ana.writer(), None);
        assert_eq!(gone, Err(Refusal::Ended));
    }
}
