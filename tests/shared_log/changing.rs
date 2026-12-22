use crate::world::with_each_merge;

with_each_merge!(
    everybody_ends_with_the_same_text,
    a_change_is_told_with_its_place_and_who_made_it,
    what_the_log_has_already_is_not_saved_again,
    a_change_that_makes_no_sense_changes_nothing,
    nobody_writes_under_anothers_number,
    somebody_who_comes_back_brings_what_they_typed,
    whoever_joins_sees_who_is_here,
    a_connection_that_is_dropped_leaves,
    nothing_is_told_after_the_end,
    any_order_of_steps_ends_the_same,
);

mod cases {
    use crate::world::{text, Fact, TestDoc, TestMerge, World};
    use nessa_sync::shared_log::application::{Event, Merged, Refusal};
    use nessa_sync::shared_log::domain::{Ended, WriterId};

    pub async fn everybody_ends_with_the_same_text(merge: impl TestMerge) {
        let (world, mut session) = World::with(merge, "one").await;
        let mut ana = world.join(&mut session, "ana").await;
        let mut ben = world.join(&mut session, "ben").await;
        let (left, right) = (ana.edits(0, 0, "a "), ben.writes(" b"));
        assert_eq!(ben.sends(&mut session, &right).await, Ok(Some(2)));
        assert_eq!(ana.sends(&mut session, &left).await, Ok(Some(3)));
        assert_eq!(text(&mut session), "a one b");
        ana.agrees(&mut session).await;
        ben.agrees(&mut session).await;
        let mut late = world.join(&mut session, "cam").await;
        assert_eq!(late.joined.place, 3);
        late.agrees(&mut session).await;
        let mut session = world.open().await;
        assert_eq!((session.place(), text(&mut session)), (3, "a one b".into()));
    }

    pub async fn a_change_is_told_with_its_place_and_who_made_it(merge: impl TestMerge) {
        let (world, mut session) = World::with(merge, "one").await;
        let mut ana = world.join(&mut session, "ana").await;
        let mut ben = world.join(&mut session, "ben").await;
        ana.catch_up().await;
        ben.catch_up().await;
        ana.types(&mut session, "!").await;
        let Some(Event::Changed { place, by, .. }) = ben.event().await else {
            panic!("ben was not told");
        };
        assert_eq!((place, by), (2, Some("ana")));
        assert_eq!(ana.event().await, None, "nobody is told their own");
    }

    pub async fn what_the_log_has_already_is_not_saved_again(merge: impl TestMerge) {
        let (world, mut session) = World::with(merge, "one").await;
        let mut ana = world.join(&mut session, "ana").await;
        let mut ben = world.join(&mut session, "ben").await;
        let change = ana.writes(" two");
        assert_eq!(ana.sends(&mut session, &change).await, Ok(Some(2)));
        assert_eq!(ana.sends(&mut session, &change).await, Ok(None));
        assert_eq!(session.place(), 2);
        ben.catch_up().await;
        let all = ben.doc.lacking(None).unwrap();
        assert_eq!(ben.sends(&mut session, &all).await, Ok(None));
        ana.agrees(&mut session).await;
    }

    pub async fn a_change_that_makes_no_sense_changes_nothing(merge: impl TestMerge) {
        let (world, mut session) = World::with(merge, "one").await;
        let mut ana = world.join(&mut session, "ana").await;
        let mut ben = world.join(&mut session, "ben").await;
        ben.catch_up().await;
        for wrong in [&b""[..], b"\xff\xff\xff\xff\xff\xff", b"\x80", &[1, 1, 1]] {
            let refused = ana.sends(&mut session, wrong).await;
            assert_eq!(refused, Err(Refusal::Invalid), "{wrong:?}");
        }
        let first = ana.writes(" two");
        let second = ana.writes(" three");
        let refused = ana.sends(&mut session, &second).await;
        assert_eq!(refused, Err(Refusal::MissingChanges));
        assert_eq!((session.place(), text(&mut session)), (1, "one".into()));
        assert_eq!(ben.event().await, None);
        assert_eq!(session.lacking(b"\xff"), Err(Refusal::Invalid));
        ana.sends(&mut session, &first).await.unwrap();
        ana.sends(&mut session, &second).await.unwrap();
        ben.agrees(&mut session).await;
    }

    pub async fn nobody_writes_under_anothers_number(merge: impl TestMerge) {
        let (world, mut session) = World::with(merge, "one").await;
        let mut ana = world.join(&mut session, "ana").await;
        let ben = world.join(&mut session, "ben").await;
        let change = ana.writes(" as ana");
        let refused = ben.sends(&mut session, &change).await;
        assert_eq!(refused, Err(Refusal::Invalid));
        for nobodys in [1, 500, 1 << 31] {
            let mut doc = nessa_sync::shared_log::application::Merge::open(
                &*world.ports.merge,
                WriterId::new(nobodys),
            )
            .unwrap();
            doc.merge(&session.lacking(&doc.state()).unwrap()).unwrap();
            let change = doc.edit(&[crate::world::edit(0, 0, "x")]).unwrap().unwrap();
            let refused = ben.sends(&mut session, &change).await;
            assert_eq!(refused, Err(Refusal::Invalid), "{nobodys}");
        }
        assert_eq!(text(&mut session), "one");
    }

    pub async fn somebody_who_comes_back_brings_what_they_typed(merge: impl TestMerge) {
        let (world, mut session) = World::with(merge, "one").await;
        let mut ana = world.join(&mut session, "ana").await;
        let mut ben = world.join(&mut session, "ben").await;
        ana.writes(" offline");
        session.disconnect(ana.writer(), Ended::Reload);
        assert_eq!(ana.catch_up().await, Some(Ended::Reload));
        ben.types(&mut session, " here").await;
        let mut session = world.open().await;
        world.rejoin(&mut session, &mut ben).await.unwrap();
        world.rejoin(&mut session, &mut ana).await.unwrap();
        ana.agrees(&mut session).await;
        ben.agrees(&mut session).await;
        let end = text(&mut session);
        assert!(end.contains(" offline") && end.contains(" here"), "{end}");
    }

    pub async fn whoever_joins_sees_who_is_here(merge: impl TestMerge) {
        let (world, mut session) = World::with(merge, "one").await;
        let mut ana = world.join(&mut session, "ana").await;
        session.show_self(ana.writer(), Some(vec![7])).unwrap();
        let mut ben = world.join(&mut session, "ben").await;
        let shown = |writer, by, here, data| {
            let event = Event::Presence {
                writer,
                by,
                here,
                data,
            };
            Some(event)
        };
        let (first, second) = (ana.writer(), ben.writer());
        assert_eq!(ben.event().await, shown(first, "ana", true, Some(vec![7])));
        assert_eq!(ana.event().await, shown(second, "ben", true, None));
        session.show_self(second, Some(vec![1])).unwrap();
        assert_eq!(ana.event().await, shown(second, "ben", true, Some(vec![1])));
        session.disconnect(second, Ended::Left);
        assert_eq!(ana.event().await, shown(second, "ben", false, None));
        assert_eq!(ben.catch_up().await, Some(Ended::Left));
        assert_eq!(ben.event().await, None, "nothing follows the end");
        let hidden = nessa_sync::shared_log::application::Joiner {
            is_shown: false,
            ..crate::world::joiner("cam")
        };
        let hidden = session.join(hidden, None).await.unwrap().writer;
        let shown: Vec<_> = session.members().map(|one| one.is_shown).collect();
        assert_eq!(shown, [true, false]);
        session.show_self(hidden, Some(vec![1])).unwrap();
        session.disconnect(hidden, Ended::Left);
        assert_eq!(ana.event().await, None);
    }

    pub async fn a_connection_that_is_dropped_leaves(merge: impl TestMerge) {
        let (world, mut session) = World::with(merge, "one").await;
        let mut ana = world.join(&mut session, "ana").await;
        let ben = world.join(&mut session, "ben").await;
        ana.catch_up().await;
        drop(ben);
        session.let_go();
        let names: Vec<_> = session.members().map(|one| *one.person).collect();
        assert_eq!(names, ["ana"]);
        let left = ana.event().await;
        assert!(matches!(left, Some(Event::Presence { here: false, .. })));
        let end = ana.joined.events.end();
        assert_eq!(end.ended(), None);
        drop(session);
        assert_eq!(end.ended(), Some(Ended::Reload));
        assert_eq!(ana.catch_up().await, Some(Ended::Reload));
    }

    /// The change comes while ben waits for one, and the end before they look.
    pub async fn nothing_is_told_after_the_end(merge: impl TestMerge) {
        let (world, mut session) = World::with(merge, "one").await;
        let mut ana = world.join(&mut session, "ana").await;
        let mut ben = world.join(&mut session, "ben").await;
        ben.catch_up().await;
        let mut next = std::pin::pin!(ben.joined.events.next());
        tokio::select! {
            biased;
            event = &mut next => panic!("{event:?}"),
            () = std::future::ready(()) => {}
        }
        ana.types(&mut session, "!").await;
        session.end(Ended::Idle);
        assert_eq!(next.await, Some(Event::Ended(Ended::Idle)));
    }

    /// Two people and the host change, drop out, copy and restart in random order.
    pub async fn any_order_of_steps_ends_the_same(merge: impl TestMerge) {
        for seed in 0..60_u64 {
            let mut dice = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
            let mut roll = |most: usize| {
                dice ^= dice << 13;
                dice ^= dice >> 7;
                dice ^= dice << 17;
                usize::try_from(dice % 1_000_003).unwrap() % most
            };
            let (world, mut session) = World::with(merge.clone(), "start").await;
            let mut windows = [
                world.join(&mut session, "ana").await,
                world.join(&mut session, "ben").await,
            ];
            for step in 0..40 {
                let window = &mut windows[roll(2)];
                let length = window.doc.body().len();
                match roll(8) {
                    0 => {
                        window.catch_up().await;
                    }
                    1 if length > 2 => {
                        let cut = window.edits(roll(length - 1), 1, "");
                        window.sends(&mut session, &cut).await.unwrap();
                    }
                    2 => {
                        let at = roll(text(&mut session).len() + 1);
                        crate::world::write(&mut session, at, 0, "*").await.unwrap();
                    }
                    3 => {
                        session.save_copy(Fact::Copied).await.unwrap();
                    }
                    4 => {
                        session = world.open().await;
                        for window in &mut windows {
                            world.rejoin(&mut session, window).await.unwrap();
                        }
                    }
                    _ => {
                        let letter = char::from(b'a' + u8::try_from(step % 26).unwrap());
                        let change = window.edits(roll(length + 1), 0, &letter.to_string());
                        window.sends(&mut session, &change).await.unwrap();
                    }
                }
            }
            for window in &mut windows {
                window.agrees(&mut session).await;
            }
            let end = text(&mut session);
            assert_eq!(text(&mut world.open().await), end, "{seed}");
        }
    }
}
