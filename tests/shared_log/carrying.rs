use crate::world::with_each_merge;

with_each_merge!(
    both_sides_type,
    a_connection_that_breaks_anywhere_loses_nothing,
    our_change_keeps_its_request,
    nothing_of_ours_outlives_its_generation,
    a_copy_takes_the_place_of_what_was_read,
    a_change_over_the_most_never_goes_out,
    what_comes_from_the_room_never_goes_back,
    a_change_that_does_not_fit_has_the_room_replaced_once,
    a_copy_nobody_can_open_has_the_room_replaced,
    a_copy_is_the_rooms_and_not_the_logs,
    a_room_that_was_not_saved_starts_over_above_nothing,
    what_the_log_lost_comes_back_from_the_room,
    a_change_that_is_too_large_goes_as_a_replacement,
    a_room_that_went_on_is_not_replaced,
    other_text_under_the_same_numbers_is_noticed,
    a_welcome_that_leaves_something_out_is_refused,
    any_order_of_steps_ends_the_same,
);

mod cases {
    use crate::room::{all_the_same, Cut, Desk, Friend, Room, EVERY_CUT};
    use crate::world::{edit, id, text, write, TestDoc, TestMerge, World};
    use nessa_sync::shared_log::application::{
        Carry, CarryProblem, Content, Copy, Made, Merged, TurnedDown,
    };
    use nessa_sync::shared_log::domain::{
        Next, RoomPlace, Start, Welcome, WhyReplace, WriterId, FIRST_OUTSIDE_WRITER,
    };

    pub async fn both_sides_type(merge: impl TestMerge) {
        let (world, mut session) = World::with(merge, "one").await;
        let (mut room, mut desk) = (Room::new(), Desk::sit(&world, &mut session).await);
        desk.settle(&mut session, &mut room).await;
        assert_eq!(room.head(), 1);
        let mut zoe = Friend::new(&world, "zoe", 0);
        let mut max = Friend::new(&world, "max", 1);
        zoe.adds(&mut room, " zoe");
        write(&mut session, 3, 0, " ana").await.unwrap();
        max.edits(&mut room, 0, 3, "1");
        desk.settle(&mut session, &mut room).await;
        let end = all_the_same(&world, &mut session, &mut room, &mut [&mut zoe, &mut max]);
        assert_eq!(end.len(), "1 zoe ana".len(), "{end}");
        let head = room.head();
        desk.settle(&mut session, &mut room).await;
        assert_eq!((room.head(), room.replaced), (head, 0));
        write(&mut session, 0, 2, "").await.unwrap();
        desk.settle(&mut session, &mut room).await;
        let end = all_the_same(&world, &mut session, &mut room, &mut [&mut zoe, &mut max]);
        assert_eq!((end.len(), room.replaced), ("zoe ana".len(), 0));
    }

    pub async fn a_connection_that_breaks_anywhere_loses_nothing(merge: impl TestMerge) {
        for restarts in [false, true] {
            for cut in EVERY_CUT {
                let is_swap = matches!(cut, Cut::BeforeReplacing | Cut::AfterReplacing);
                let (world, mut session) = World::with(merge.clone(), "one").await;
                let (mut room, mut desk) = (Room::new(), Desk::sit(&world, &mut session).await);
                let mut zoe = Friend::new(&world, "zoe", 0);
                zoe.adds(&mut room, "zoe ");
                if is_swap {
                    zoe.posts(&mut room, b"\xff".to_vec());
                }
                desk.cuts.push_back(cut);
                if !is_swap && cut != Cut::AfterPosting {
                    desk.cuts.push_back(cut);
                }
                if restarts {
                    desk.settle(&mut session, &mut room).await;
                    desk.restart();
                }
                desk.settle(&mut session, &mut room).await;
                let end = all_the_same(&world, &mut session, &mut room, &mut [&mut zoe]);
                assert_eq!(end.len(), "zoe one".len(), "{cut:?}");
                assert!(room.head() <= 6, "{cut:?}: {}", room.head());
                assert_eq!(room.replaced, usize::from(is_swap), "{cut:?}");
            }
        }
    }

    pub async fn our_change_keeps_its_request(merge: impl TestMerge) {
        let (world, mut session) = World::with(merge, "one").await;
        let (room, mut desk) = (Room::new(), Desk::sit(&world, &mut session).await);
        let carry = &mut desk.carry;
        assert_eq!(carry.place(), None);
        let (_, log) = session.read().unwrap();
        assert_eq!(carry.make(log, id("early"), 1 << 20), Ok(Made::NotNow));
        assert_eq!(carry.joined(room.welcome(None)), Ok(Start::Read));
        assert!(carry.is_even() && carry.is_at_the_end());
        assert_eq!(carry.make(log, id("first"), 1 << 20), Ok(Made::Change));
        assert_eq!(carry.make(log, id("second"), 1 << 20), Ok(Made::NotNow));
        let sent = carry
            .send()
            .map(|(request, bytes)| (request.clone(), bytes.to_vec()));
        let sent = sent.unwrap();
        assert_eq!(sent.0, id("first"));
        assert!(carry.send().is_none());
        carry.turned_down(&id("second"), TurnedDown::TooLarge);
        carry.turned_down(&sent.0, TurnedDown::Later);
        assert_eq!(carry.send(), Some((&sent.0, sent.1.as_slice())));
        carry.left();
        assert!(carry.send().is_none(), "nobody is there");
        assert_eq!(carry.joined(room.welcome(carry.place())), Ok(Start::Read));
        assert_eq!(carry.send(), Some((&sent.0, sent.1.as_slice())));
        assert_eq!(carry.placed(1, &id("second")), Next::Gap);
        assert_eq!(carry.placed(2, &sent.0), Next::Gap);
        assert_eq!(carry.placed(1, &sent.0), Next::Take);
        assert_eq!(carry.placed(1, &sent.0), Next::Gap, "it was answered");
        assert_eq!(carry.make(log, id("third"), 1 << 20), Ok(Made::Same));
    }

    pub async fn nothing_of_ours_outlives_its_generation(merge: impl TestMerge) {
        let (world, mut session) = World::with(merge, "one").await;
        let (mut room, mut desk) = (Room::new(), Desk::sit(&world, &mut session).await);
        let carry = &mut desk.carry;
        carry.joined(room.welcome(None)).unwrap();
        let (_, log) = session.read().unwrap();
        carry.make(log, id("first"), 1 << 20).unwrap();
        assert!(carry.is_ours(&id("first")) && !carry.is_ours(&id("second")));
        carry.left();
        room.puts_back();
        let welcome = room.welcome(carry.place());
        assert_eq!(carry.joined(welcome), Ok(Start::Read));
        assert!(!carry.is_ours(&id("first")) && carry.send().is_none());
        assert_eq!(carry.placed(room.head() + 1, &id("first")), Next::Gap);
        assert_eq!(carry.make(log, id("second"), 1 << 20), Ok(Made::Change));
    }

    pub async fn a_copy_takes_the_place_of_what_was_read(merge: impl TestMerge) {
        let (world, mut session) = World::with(merge, "one").await;
        let mut desk = Desk::sit(&world, &mut session).await;
        let welcome = |saved, after| Welcome {
            generation: 1,
            start_over: false,
            saved,
            after,
            head: after.max(1),
        };
        let (_, log) = session.read().unwrap();
        let all = log.lacking(None).unwrap();
        let empty = world.ports.merge.open(WriterId::new(9)).unwrap();
        let carry = &mut desk.carry;
        carry.joined(welcome(None, 0)).unwrap();
        assert_eq!(carry.took(1, Content::Taken(&all)), Ok(true));
        assert_eq!(carry.make(log, id("first"), 1 << 20), Ok(Made::Same));
        carry.left();
        assert_eq!(carry.joined(welcome(Some(5), 5)), Ok(Start::Load));
        assert_eq!(carry.next(6), Next::Gap, "the copy comes first");
        carry.loaded(Some(&empty.lacking(None).unwrap())).unwrap();
        assert_eq!(carry.next(6), Next::Take);
        assert_eq!(carry.make(log, id("first"), 1 << 20), Ok(Made::Change));
    }

    pub async fn a_change_over_the_most_never_goes_out(merge: impl TestMerge) {
        let (world, mut session) = World::with(merge, "one").await;
        let (room, mut desk) = (Room::new(), Desk::sit(&world, &mut session).await);
        let (_, log) = session.read().unwrap();
        let size = log.lacking(None).unwrap().len();
        for (most, made) in [(size, Made::Change), (size - 1, Made::MustReplace)] {
            desk.restart();
            desk.carry.joined(room.welcome(None)).unwrap();
            assert_eq!(desk.carry.make(log, id("first"), most), Ok(made));
            assert_eq!(desk.carry.send().is_some(), made == Made::Change);
        }
        assert_eq!(desk.carry.must_replace(), Some(WhyReplace::TooLarge));
    }

    pub async fn what_comes_from_the_room_never_goes_back(merge: impl TestMerge) {
        let (world, mut session) = World::with(merge, "").await;
        let (mut room, mut desk) = (Room::new(), Desk::sit(&world, &mut session).await);
        let mut zoe = Friend::new(&world, "zoe", 0);
        for more in ["a", "b", "c"] {
            zoe.adds(&mut room, more);
            desk.settle(&mut session, &mut room).await;
        }
        zoe.edits(&mut room, 1, 1, "");
        desk.settle(&mut session, &mut room).await;
        assert_eq!(room.head(), 4);
        desk.restart();
        desk.settle(&mut session, &mut room).await;
        assert_eq!(room.head(), 4);
        assert_eq!(text(&mut session), "ac");
    }

    pub async fn a_change_that_does_not_fit_has_the_room_replaced_once(merge: impl TestMerge) {
        let (world, mut session) = World::with(merge, "one").await;
        let (mut room, mut desk) = (Room::new(), Desk::sit(&world, &mut session).await);
        desk.settle(&mut session, &mut room).await;
        let mut zoe = Friend::new(&world, "zoe", 0);
        let mut max = Friend::new(&world, "max", 1);
        zoe.adds(&mut room, " zoe");
        desk.settle(&mut session, &mut room).await;
        let writer = WriterId::new(FIRST_OUTSIDE_WRITER);
        let mut as_zoe = world.ports.merge.open(writer).unwrap();
        as_zoe.merge(&zoe.doc.lacking(None).unwrap()).unwrap();
        let forged = as_zoe.edit(&[edit(0, 0, "forged ")]).unwrap().unwrap();
        max.reads(&mut room);
        max.posts(&mut room, forged);
        max.posts(&mut room, b"not a change".to_vec());
        zoe.adds(&mut room, "");
        desk.settle(&mut session, &mut room).await;
        assert_eq!(room.replaced, 1);
        assert_eq!(desk.why, [WhyReplace::Unfit]);
        assert_eq!(text(&mut session), "one zoe");
        let mut late = Friend::new(&world, "late", 5);
        late.reads(&mut room);
        assert_eq!(late.doc.body(), "one zoe");
    }

    pub async fn a_copy_nobody_can_open_has_the_room_replaced(merge: impl TestMerge) {
        for is_open in [false, true] {
            let (world, mut session) = World::with(merge.clone(), "one").await;
            let (mut room, mut desk) = (Room::new(), Desk::sit(&world, &mut session).await);
            desk.settle(&mut session, &mut room).await;
            let mut zoe = Friend::new(&world, "zoe", 0);
            zoe.adds(&mut room, " zoe");
            let bytes = if is_open {
                let in_use = session.members().next().unwrap().writer;
                let mut forged = world.ports.merge.open(in_use).unwrap();
                forged.edit(&[edit(0, 0, "forged")]).unwrap();
                forged.lacking(None).unwrap()
            } else {
                b"\xff".to_vec()
            };
            room.saved = Some(Copy { through: 1, bytes });
            desk.restart();
            desk.settle(&mut session, &mut room).await;
            assert_eq!((room.replaced, desk.why.len()), (1, 1));
            let end = text(&mut session);
            assert_eq!(end, "one zoe", "what came after the copy is read");
            let copy = room.saved.as_ref().unwrap().bytes.clone();
            let mut late = world.ports.merge.open(WriterId::new(9)).unwrap();
            late.merge(&copy).unwrap();
            assert_eq!(late.body(), end);
        }
    }

    pub async fn a_copy_is_the_rooms_and_not_the_logs(merge: impl TestMerge) {
        let (world, mut session) = World::with(merge, "one").await;
        let (mut room, mut desk) = (Room::new(), Desk::sit(&world, &mut session).await);
        assert_eq!(desk.carry.copy(), Ok(None));
        assert!(desk.join(&mut session, &room).await.is_ok());
        assert_eq!(desk.carry.copy(), Ok(None), "there is nothing");
        desk.carry.left();
        desk.settle(&mut session, &mut room).await;
        assert!(desk.join(&mut session, &room).await.is_ok());
        write(&mut session, 3, 0, " unsent").await.unwrap();
        let (_, log) = session.read().unwrap();
        let made = desk.carry.make(log, id("next"), 1 << 20);
        assert_eq!(made, Ok(Made::Change));
        let copy = desk.carry.copy().unwrap().unwrap();
        assert_eq!(copy.through, 1);
        let mut late = world.ports.merge.open(WriterId::new(9)).unwrap();
        late.merge(&copy.bytes).unwrap();
        assert_eq!(late.body(), "one");
        let unfit = desk.carry.took(2, Content::Unfit);
        assert_eq!(unfit, Ok(false));
        assert_eq!(desk.carry.copy(), Ok(None), "nobody knows what it has");
        assert!(desk.carry.send().is_none(), "it is replaced instead");
        assert_eq!(desk.carry.must_replace(), Some(WhyReplace::Unfit));
    }

    pub async fn a_room_that_was_not_saved_starts_over_above_nothing(merge: impl TestMerge) {
        for is_saved in [false, true] {
            let (world, mut session) = World::with(merge.clone(), "one").await;
            let (mut room, mut desk) = (Room::new(), Desk::sit(&world, &mut session).await);
            let mut zoe = Friend::new(&world, "zoe", 0);
            desk.settle(&mut session, &mut room).await;
            zoe.adds(&mut room, " zoe");
            desk.settle(&mut session, &mut room).await;
            if is_saved {
                assert!(desk.join(&mut session, &room).await.is_ok());
                room.saved = desk.carry.copy().unwrap();
                desk.carry.left();
                zoe.adds(&mut room, " unsaved");
            }
            room.puts_back();
            assert!(room.welcome(None).after > 0);
            desk.settle(&mut session, &mut room).await;
            zoe.adds(&mut room, "!");
            desk.settle(&mut session, &mut room).await;
            let end = all_the_same(&world, &mut session, &mut room, &mut [&mut zoe]);
            let unsaved = if is_saved { " unsaved" } else { "" };
            assert_eq!(end, format!("one zoe{unsaved}!"));
            assert_eq!(room.replaced, 0);
        }
    }

    pub async fn what_the_log_lost_comes_back_from_the_room(merge: impl TestMerge) {
        for case in 0..8 {
            let [is_known, is_saved, types_first] = [1, 2, 4].map(|bit| case & bit != 0);
            let (world, mut session) = World::with(merge.clone(), "one").await;
            let (mut room, mut desk) = (Room::new(), Desk::sit(&world, &mut session).await);
            let mut backup = world.ports.store.backup();
            let mut ana = world.join(&mut session, "ana").await;
            if is_known {
                backup = world.ports.store.backup();
            }
            ana.types(&mut session, " lost").await;
            write(&mut session, 0, 0, "agent ").await.unwrap();
            desk.settle(&mut session, &mut room).await;
            let mut zoe = Friend::new(&world, "zoe", 0);
            zoe.adds(&mut room, " zoe");
            if is_saved {
                desk.settle(&mut session, &mut room).await;
                assert!(desk.join(&mut session, &room).await.is_ok());
                room.saved = desk.carry.copy().unwrap();
            }
            world.ports.store.restore(backup);
            let mut session = world.open().await;
            assert_eq!(text(&mut session), "one");
            let mut desk = Desk::sit(&world, &mut session).await;
            if !types_first {
                desk.settle(&mut session, &mut room).await;
                assert_eq!(text(&mut session), "agent one lost zoe");
            }
            let mut ana = world.join(&mut session, "ana").await;
            ana.types(&mut session, " ana").await;
            write(&mut session, 0, 0, "again ").await.unwrap();
            desk.settle(&mut session, &mut room).await;
            let end = all_the_same(&world, &mut session, &mut room, &mut [&mut zoe]);
            for word in ["one", " lost", "agent ", " zoe", " ana", "again "] {
                assert!(end.contains(word), "{case} {end}");
            }
            assert_eq!(end.len(), "again agent one lost zoe ana".len());
            assert_eq!(room.replaced, 0, "{case}");
        }
    }

    pub async fn a_change_that_is_too_large_goes_as_a_replacement(merge: impl TestMerge) {
        for is_known in [false, true] {
            let (world, mut session) = World::with(merge.clone(), "one").await;
            let (mut room, mut desk) = (Room::new(), Desk::sit(&world, &mut session).await);
            desk.settle(&mut session, &mut room).await;
            write(&mut session, 0, 0, &"x".repeat(500)).await.unwrap();
            room.most_bytes = 400;
            if is_known {
                desk.most_bytes = 400;
            }
            desk.settle(&mut session, &mut room).await;
            assert_eq!(desk.why, [WhyReplace::TooLarge]);
            assert_eq!(room.replaced, 1);
            room.most_bytes = 1 << 20;
            all_the_same(&world, &mut session, &mut room, &mut []);
        }
    }

    pub async fn a_room_that_went_on_is_not_replaced(merge: impl TestMerge) {
        for starts_over in [false, true] {
            let (world, mut session) = World::with(merge.clone(), "one").await;
            let (mut room, mut desk) = (Room::new(), Desk::sit(&world, &mut session).await);
            desk.settle(&mut session, &mut room).await;
            let mut zoe = Friend::new(&world, "zoe", 0);
            zoe.reads(&mut room);
            zoe.posts(&mut room, b"\xff".to_vec());
            assert!(desk.join(&mut session, &room).await.is_ok());
            assert!(desk.carry.must_replace().is_none(), "it isn't read yet");
            let (_, log) = session.read().unwrap();
            assert_eq!(desk.carry.replacement(log), Ok(None));
            assert!(desk.read(&mut session, &room).await.is_ok());
            let (_, log) = session.read().unwrap();
            let with = desk.carry.replacement(log).unwrap().unwrap();
            if starts_over {
                room.puts_back();
            }
            zoe.adds(&mut room, " zoe");
            assert!(!room.replace(&with), "zoe's change would be lost");
            desk.carry.left();
            desk.settle(&mut session, &mut room).await;
            let end = all_the_same(&world, &mut session, &mut room, &mut [&mut zoe]);
            assert_eq!(end, "one zoe");
            assert_eq!(room.replaced, 1);
        }
    }

    pub async fn other_text_under_the_same_numbers_is_noticed(merge: impl TestMerge) {
        let (world, mut session) = World::with(merge, "one").await;
        let (mut room, mut desk) = (Room::new(), Desk::sit(&world, &mut session).await);
        desk.settle(&mut session, &mut room).await;
        let mut max = Friend::new(&world, "max", 1);
        max.reads(&mut room);
        let writer = WriterId::new(FIRST_OUTSIDE_WRITER + 1);
        let mut forged = world.ports.merge.open(writer).unwrap();
        forged.merge(&max.doc.lacking(None).unwrap()).unwrap();
        forged.edit(&[edit(3, 0, "BBB")]).unwrap();
        max.adds(&mut room, "AAA");
        desk.settle(&mut session, &mut room).await;
        assert_eq!(text(&mut session), "oneAAA");
        room.saved = Some(Copy {
            through: room.head(),
            bytes: forged.lacking(None).unwrap(),
        });
        desk.restart();
        desk.settle(&mut session, &mut room).await;
        assert_eq!(desk.why, [WhyReplace::Differs]);
        assert_eq!(room.replaced, 1);
        assert_eq!(
            all_the_same(&world, &mut session, &mut room, &mut []),
            "oneAAA"
        );
    }

    pub async fn a_welcome_that_leaves_something_out_is_refused(merge: impl TestMerge) {
        let merge = std::sync::Arc::new(merge);
        let good = Welcome {
            generation: 1,
            start_over: true,
            saved: None,
            after: 0,
            head: 5,
        };
        let refused = Err(CarryProblem::Contradiction);
        for wrong in [
            Welcome {
                generation: 0,
                ..good
            },
            Welcome { after: 3, ..good },
            Welcome {
                saved: Some(2),
                after: 3,
                ..good
            },
            Welcome {
                saved: Some(6),
                after: 6,
                ..good
            },
        ] {
            let mut carry = Carry::new(merge.clone()).unwrap();
            assert_eq!(carry.joined(wrong), refused, "{wrong:?}");
            assert_eq!(carry.joined(good), Ok(Start::Read), "nothing changed");
        }
        let mut carry = Carry::new(merge.clone()).unwrap();
        assert_eq!(carry.loaded(None), Err(CarryProblem::Contradiction));
        carry.joined(good).unwrap();
        assert_eq!(carry.joined(good), refused, "it is there already");
        for order in [0, 2, u64::MAX] {
            let taken = carry.took(order, Content::Nothing);
            assert_eq!(taken, Err(CarryProblem::Contradiction));
        }
        assert_eq!(carry.took(1, Content::Nothing), Ok(true));
        assert_eq!(carry.took(2, Content::Nothing), Ok(true));
        carry.left();
        let again = |after| Welcome {
            start_over: false,
            after,
            ..good
        };
        for wrong in [again(1), again(3)] {
            assert_eq!(carry.joined(wrong), refused);
        }
        assert_eq!(carry.joined(again(2)), Ok(Start::Read));
        let here = RoomPlace {
            generation: 1,
            order: 2,
        };
        assert_eq!(carry.place(), Some(here));
        carry.left();
        let later = Welcome {
            generation: 3,
            after: 9,
            head: 9,
            ..good
        };
        assert_eq!(carry.joined(later), Ok(Start::Read));
        assert!(carry.is_at_the_end());
    }

    pub async fn any_order_of_steps_ends_the_same(merge: impl TestMerge) {
        for seed in 0..80_u64 {
            let mut dice = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
            let mut roll = |most: usize| {
                dice ^= dice << 13;
                dice ^= dice >> 7;
                dice ^= dice << 17;
                usize::try_from(dice % 1_000_003).unwrap() % most
            };
            let (world, mut session) = World::with(merge.clone(), "start").await;
            let (mut room, mut desk) = (Room::new(), Desk::sit(&world, &mut session).await);
            let mut zoe = Friend::new(&world, "zoe", 0);
            let mut max = Friend::new(&world, "max", 1);
            for step in 0..40 {
                let letter = char::from(b'a' + u8::try_from(step % 26).unwrap()).to_string();
                match roll(12) {
                    0..3 => {
                        let end = text(&mut session).len();
                        let at = roll(end + 1);
                        let delete = roll(2).min(end - at);
                        write(&mut session, at, delete, &letter).await.unwrap();
                    }
                    kind @ 3..7 => {
                        let friend = if kind < 5 { &mut zoe } else { &mut max };
                        friend.reads(&mut room);
                        let end = friend.doc.body().len();
                        let at = roll(end + 1);
                        let delete = roll(2).min(end - at);
                        friend.edits(&mut room, at, delete, &letter);
                    }
                    7 => desk.restart(),
                    8 if roll(4) == 0 => zoe.posts(&mut room, b"\xff".to_vec()),
                    8 => {
                        if desk.join(&mut session, &room).await.is_ok()
                            && desk.read(&mut session, &room).await.is_ok()
                        {
                            room.saved = desk.carry.copy().unwrap().or(room.saved);
                        }
                        desk.carry.left();
                    }
                    9 if roll(3) == 0 => {
                        for friend in [&mut zoe, &mut max] {
                            friend.reads(&mut room);
                        }
                        room.puts_back();
                    }
                    _ => {
                        if roll(2) == 0 {
                            let has = desk.join(&mut session, &room).await.is_ok()
                                && desk.read(&mut session, &room).await.is_ok();
                            let (_, log) = session.read().unwrap();
                            let made = desk.carry.make(log, id(&format!("r{step}")), 1 << 20);
                            if has && made.unwrap() == Made::Change {
                                desk.cuts.push_back(EVERY_CUT[2 + roll(2)]);
                                let _ = desk.post(&mut room);
                                desk.cuts.clear();
                            }
                            desk.carry.left();
                        } else {
                            desk.settle(&mut session, &mut room).await;
                        }
                    }
                }
            }
            loop {
                let generation = room.generation;
                for friend in [&mut zoe, &mut max] {
                    friend.reads(&mut room);
                }
                desk.settle(&mut session, &mut room).await;
                if room.generation == generation {
                    break;
                }
                assert!(room.generation < 60, "it goes on for ever");
            }
            all_the_same(&world, &mut session, &mut room, &mut [&mut zoe, &mut max]);
        }
    }
}
