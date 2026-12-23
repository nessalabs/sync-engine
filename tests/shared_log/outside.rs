use crate::world::with_each_merge;

with_each_merge!(
    somebody_outside_is_who_is_saved,
    a_number_from_outside_belongs_to_whoever_used_it_first,
    a_refused_change_gives_nobody_a_number,
    a_copy_with_our_own_changes_is_let_in,
    nobody_gets_a_number_that_a_copy_brought,
    who_brings_it_must_be_allowed_to_write,
    people_outside_are_shown_and_leave_with_who_shows_them,
    however_many_are_here_whoever_joins_sees_them,
    nobody_stays_shown_who_left,
    many_who_come_and_go_at_once_leave_nobody_behind,
    who_comes_and_goes_is_told_in_its_place,
    a_crowd_has_a_most_too,
    somebody_new_is_told_also_while_much_waits,
    somebody_two_connections_show_leaves_with_the_last,
);

mod cases {
    use crate::world::{edit, joiner, text, Fact, Session, TestDoc, TestMerge, Toy, World};
    use nessa_sync::shared_log::application::{
        Ask, Event, Joined, Joiner, Merged, Outside, Refusal, ShownOutside,
    };
    use nessa_sync::shared_log::domain::{Ended, WriterId, FIRST_OUTSIDE_WRITER};

    const MIA: Outside<&str> = Outside::One("mia");

    async fn carrier<M: TestMerge>(session: &mut Session<M>) -> WriterId {
        stays(session).await.writer
    }

    async fn stays<M: TestMerge>(session: &mut Session<M>) -> Joined<&'static str> {
        let joiner: Joiner<Toy<M>> = Joiner {
            is_shown: false,
            ..joiner("ana")
        };
        session.join(joiner, None).await.unwrap()
    }

    /// Somebody elsewhere has all the text and types more.
    fn typed<M: TestMerge>(
        world: &World<M>,
        session: &mut Session<M>,
        writer: u32,
        more: &str,
    ) -> Vec<u8> {
        let mut doc = world.ports.merge.open(WriterId::new(writer)).unwrap();
        let all = session.lacking(&doc.state()).unwrap();
        doc.merge(&all).unwrap();
        let end = doc.body().len();
        doc.edit(&[edit(end, 0, more)]).unwrap().unwrap()
    }

    async fn brings<M: TestMerge>(
        session: &mut Session<M>,
        carrier: WriterId,
        whose: &Outside<&'static str>,
        change: &[u8],
    ) -> Result<Option<u64>, Refusal> {
        let author = match whose {
            Outside::One(person) => person,
            Outside::Several => "somebody",
        };
        let fact = Fact::Typed;
        session
            .change_for(carrier, whose, author, change, fact)
            .await
    }

    pub async fn somebody_outside_is_who_is_saved(merge: impl TestMerge) {
        let (world, mut session) = World::with(merge, "one").await;
        let mut ben = world.join(&mut session, "ben").await;
        let carrier = carrier(&mut session).await;
        let change = typed(&world, &mut session, FIRST_OUTSIDE_WRITER, " two");
        let placed = brings(&mut session, carrier, &MIA, &change).await;
        assert_eq!(placed, Ok(Some(2)));
        let again = brings(&mut session, carrier, &MIA, &change).await;
        assert_eq!(again, Ok(None));
        let told = ben.event().await;
        assert!(matches!(
            told,
            Some(Event::Changed {
                by: Some("mia"),
                ..
            })
        ));
        ben.catch_up().await;
        assert_eq!(text(&mut session), "one two");
        let mut authors = Vec::new();
        let opened = world.open_seeing(|at| authors.push(at.author.copied()));
        opened.await.unwrap();
        assert_eq!(authors, [None, None, Some("mia")]);
    }

    pub async fn a_number_from_outside_belongs_to_whoever_used_it_first(merge: impl TestMerge) {
        let (world, session) = World::with(merge, "one").await;
        let mut session = session;
        let first = FIRST_OUTSIDE_WRITER;
        let bringer = carrier(&mut session).await;
        let change = typed(&world, &mut session, first, " two");
        brings(&mut session, bringer, &MIA, &change).await.unwrap();
        for is_new_session in [false, true] {
            if is_new_session {
                session = world.open().await;
            }
            let carrier = carrier(&mut session).await;
            let theirs = typed(&world, &mut session, first, " x");
            let refused = brings(&mut session, carrier, &Outside::One("zoe"), &theirs).await;
            assert_eq!(refused, Err(Refusal::Invalid));
            let ours = typed(&world, &mut session, 900, " x");
            let refused = brings(&mut session, carrier, &MIA, &ours).await;
            assert_eq!(refused, Err(Refusal::Invalid));
            let forged = typed(&world, &mut session, carrier.get(), " x");
            for whose in [MIA, Outside::Several] {
                let refused = brings(&mut session, carrier, &whose, &forged).await;
                assert_eq!(refused, Err(Refusal::Invalid), "{whose:?}");
            }
            let direct = session.change(carrier, &theirs, Fact::Typed).await;
            assert_eq!(direct, Err(Refusal::Invalid));
            assert_eq!(text(&mut session), "one two");
        }
    }

    pub async fn a_refused_change_gives_nobody_a_number(merge: impl TestMerge) {
        let mut world = World::sized(merge, 40);
        world.limits.state_bytes = 1 << 20;
        world.limits.change_bytes = 1 << 20;
        let (world, mut session) = world.holding("one").await;
        let carrier = carrier(&mut session).await;
        let first = FIRST_OUTSIDE_WRITER;
        let long = typed(&world, &mut session, first, &"x".repeat(60));
        let refused = brings(&mut session, carrier, &MIA, &long).await;
        assert_eq!(refused, Err(Refusal::TooLarge));
        let short = typed(&world, &mut session, first, " zoe");
        let placed = brings(&mut session, carrier, &Outside::One("zoe"), &short).await;
        assert_eq!(placed, Ok(Some(2)));
        let mut many = world.ports.merge.open(WriterId::new(5)).unwrap();
        many.merge(&session.lacking(&many.state()).unwrap())
            .unwrap();
        let have = many.state();
        for number in 1..=9 {
            let mut one = world
                .ports
                .merge
                .open(WriterId::new(first + number))
                .unwrap();
            one.merge(&many.lacking(None).unwrap()).unwrap();
            let change = one.edit(&[edit(0, 0, "m")]).unwrap().unwrap();
            many.merge(&change).unwrap();
        }
        let many = many.lacking(Some(&have)).unwrap();
        let refused = brings(&mut session, carrier, &MIA, &many).await;
        assert_eq!(refused, Err(Refusal::Invalid), "too many new numbers");
        let several = brings(&mut session, carrier, &Outside::Several, &many).await;
        assert_eq!(several, Ok(Some(3)));
        let next = typed(&world, &mut session, first + 1, "!");
        let theirs = brings(&mut session, carrier, &Outside::One("zoe"), &next).await;
        assert_eq!(theirs, Ok(Some(4)), "a copy made the number nobody's");
    }

    pub async fn a_copy_with_our_own_changes_is_let_in(merge: impl TestMerge) {
        let (world, mut session) = World::with(merge, "one").await;
        let mut ana = world.join(&mut session, "ana").await;
        ana.types(&mut session, " ours").await;
        let carrier = carrier(&mut session).await;
        let writer = WriterId::new(FIRST_OUTSIDE_WRITER);
        let mut room = world.ports.merge.open(writer).unwrap();
        room.merge(&session.lacking(&room.state()).unwrap())
            .unwrap();
        room.edit(&[edit(0, 0, "theirs ")]).unwrap();
        let copy = room.lacking(None).unwrap();
        let placed = brings(&mut session, carrier, &Outside::Several, &copy).await;
        assert_eq!(placed, Ok(Some(3)));
        assert_eq!(text(&mut session), "theirs one ours");
        let (_, doc) = session.read().unwrap();
        assert!(doc.same_content(&room));
    }

    pub async fn nobody_gets_a_number_that_a_copy_brought(merge: impl TestMerge) {
        let (world, mut session) = World::with(merge, "one").await;
        let carrier = carrier(&mut session).await;
        let lost = typed(&world, &mut session, 900, " lost");
        let placed = brings(&mut session, carrier, &Outside::Several, &lost).await;
        assert_eq!(placed, Ok(Some(2)));
        let more = typed(&world, &mut session, 900, "!");
        let refused = brings(&mut session, carrier, &MIA, &more).await;
        assert_eq!(refused, Err(Refusal::Invalid));
        let refused = session.change(carrier, &more, Fact::Typed).await;
        assert_eq!(refused, Err(Refusal::Invalid));
        assert_eq!(text(&mut session), "one lost");
    }

    pub async fn who_brings_it_must_be_allowed_to_write(merge: impl TestMerge) {
        let (world, mut session) = World::with(merge, "one").await;
        let carrier = carrier(&mut session).await;
        let change = typed(&world, &mut session, FIRST_OUTSIDE_WRITER, " two");
        world.ports.access.allow("ana", Some(Ask::Read));
        let refused = brings(&mut session, carrier, &MIA, &change).await;
        assert_eq!(refused, Err(Refusal::ReadOnly));
        let over = brings(&mut session, carrier, &MIA, &change).await;
        assert_eq!(over, Err(Refusal::Ended));
        assert_eq!(text(&mut session), "one");
    }

    pub async fn people_outside_are_shown_and_leave_with_who_shows_them(merge: impl TestMerge) {
        let (world, mut session) = World::with(merge, "one").await;
        let mut ben = world.join(&mut session, "ben").await;
        let stays = stays(&mut session).await;
        let carrier = stays.writer;
        let writer = WriterId::new(FIRST_OUTSIDE_WRITER);
        let shown = |writer, data| ShownOutside {
            author: "mia",
            writer,
            data,
        };
        let event = |here, data| {
            Some(Event::Presence {
                writer,
                by: "mia",
                here,
                data,
            })
        };
        session
            .show_outside(carrier, shown(writer, Some(vec![1])))
            .unwrap();
        assert_eq!(ben.event().await, event(true, Some(vec![1])));
        let inside = session.show_outside(carrier, shown(WriterId::new(5), None));
        assert_eq!(inside, Err(Refusal::Invalid));
        let large = vec![0; world.limits.presence_bytes + 1];
        let large = session.show_outside(carrier, shown(writer, Some(large)));
        assert_eq!(large, Err(Refusal::TooLarge));
        let mut late = world.join(&mut session, "cam").await;
        assert!(matches!(
            ben.event().await,
            Some(Event::Presence { by: "cam", .. })
        ));
        assert!(matches!(
            late.event().await,
            Some(Event::Presence { by: "ben", .. })
        ));
        assert_eq!(late.event().await, event(true, Some(vec![1])));
        session.disconnect(carrier, Ended::Left);
        for one in [&mut ben, &mut late] {
            assert_eq!(one.event().await, event(false, None));
            assert_eq!(one.event().await, None);
        }
    }

    fn mia(data: Option<Vec<u8>>) -> ShownOutside<&'static str> {
        ShownOutside {
            author: "mia",
            writer: WriterId::new(FIRST_OUTSIDE_WRITER),
            data,
        }
    }

    pub async fn nobody_stays_shown_who_left(merge: impl TestMerge) {
        for by_itself in [false, true] {
            for waiting in 2..7 {
                let mut world = World::new(merge.clone());
                world.limits.waiting_events = waiting;
                let mut session = world.open().await;
                let mut ben = world.join(&mut session, "ben").await;
                let mut stays = stays(&mut session).await;
                let carrier = stays.writer;
                session.show_outside(carrier, mia(Some(vec![1]))).unwrap();
                for _ in 0..2 {
                    crate::world::write(&mut session, 0, 0, "x").await.unwrap();
                    while crate::world::next_now(&mut stays.events).await.is_some() {}
                    session.show_outside(carrier, mia(Some(vec![2]))).unwrap();
                }
                if by_itself {
                    session.show_outside(carrier, mia(None)).unwrap();
                } else {
                    session.disconnect(carrier, Ended::Left);
                }
                let mut is_shown = None;
                while let Some(event) = ben.event().await {
                    match event {
                        Event::Presence { here, .. } => is_shown = Some(here),
                        Event::Ended(why) => {
                            assert_eq!(why, Ended::Behind);
                            is_shown = Some(false);
                        }
                        Event::Changed { .. } => {}
                    }
                }
                assert_eq!(is_shown, Some(false), "{waiting}");
            }
        }
    }

    fn outsider(more: u32, data: Option<Vec<u8>>) -> ShownOutside<&'static str> {
        ShownOutside {
            writer: WriterId::new(FIRST_OUTSIDE_WRITER + more),
            ..mia(data)
        }
    }

    pub async fn many_who_come_and_go_at_once_leave_nobody_behind(merge: impl TestMerge) {
        let world = World::new(merge);
        let most = u32::try_from(world.limits.shown_outside).unwrap();
        let mut session = world.open().await;
        let mut ben = world.join(&mut session, "ben").await;
        let stays = stays(&mut session).await;
        let carrier = stays.writer;
        crate::world::write(&mut session, 0, 0, "x").await.unwrap();
        for more in 0..most {
            let shown = outsider(more, Some(vec![1]));
            session.show_outside(carrier, shown).unwrap();
        }
        crate::world::write(&mut session, 0, 0, "y").await.unwrap();
        session.disconnect(carrier, Ended::Left);
        for expected in [true, false] {
            assert!(matches!(ben.event().await, Some(Event::Changed { .. })));
            for more in 0..most {
                let number = WriterId::new(FIRST_OUTSIDE_WRITER + more);
                let told = ben.event().await;
                assert!(
                    matches!(told, Some(Event::Presence { writer, here, .. })
                        if writer == number && here == expected),
                    "{more} {told:?}"
                );
            }
        }
        assert_eq!(ben.event().await, None);
    }

    pub async fn who_comes_and_goes_is_told_in_its_place(merge: impl TestMerge) {
        let world = World::new(merge);
        let mut session = world.open().await;
        let mut ben = world.join(&mut session, "ben").await;
        let stays = stays(&mut session).await;
        let carrier = stays.writer;
        let mut told = Vec::new();
        for shown in [Some(1), Some(2), None, Some(3), Some(4)] {
            let shown = mia(shown.map(|data| vec![data]));
            session.show_outside(carrier, shown).unwrap();
        }
        crate::world::write(&mut session, 0, 0, "x").await.unwrap();
        session.show_outside(carrier, mia(Some(vec![5]))).unwrap();
        while let Some(event) = ben.event().await {
            told.push(match event {
                Event::Presence { data, .. } => data,
                _ => Some(vec![]),
            });
            if told.len() == 5 {
                session.show_outside(carrier, mia(Some(vec![6]))).unwrap();
            }
        }
        let expected = [Some(2), None, Some(4)].map(|data| data.map(|one| vec![one]));
        let after = [vec![], vec![5], vec![6]].map(Some);
        assert_eq!(told, [expected, after].concat());
    }

    /// Two that wait, each with at most two people.
    pub async fn a_crowd_has_a_most_too(merge: impl TestMerge) {
        for (many, is_behind) in [(4, false), (5, true)] {
            let mut world = World::new(merge.clone());
            world.limits.waiting_events = 2;
            let mut session = world.open().await;
            let mut ben = world.join(&mut session, "ben").await;
            let carrier = carrier(&mut session).await;
            for more in 0..many {
                let shown = outsider(more, Some(vec![1]));
                session.show_outside(carrier, shown).unwrap();
            }
            let ended = ben.catch_up().await;
            assert_eq!(ended, is_behind.then_some(Ended::Behind));
        }
    }

    pub async fn somebody_new_is_told_also_while_much_waits(merge: impl TestMerge) {
        let mut world = World::new(merge);
        world.limits.waiting_events = 2;
        let mut session = world.open().await;
        let mut ben = world.join(&mut session, "ben").await;
        let stays = stays(&mut session).await;
        crate::world::write(&mut session, 0, 0, "x").await.unwrap();
        session
            .show_outside(stays.writer, mia(Some(vec![1])))
            .unwrap();
        assert!(matches!(ben.event().await, Some(Event::Changed { .. })));
        let arrived = ben.event().await;
        assert!(matches!(
            arrived,
            Some(Event::Presence {
                by: "mia",
                here: true,
                ..
            })
        ));
    }

    pub async fn somebody_two_connections_show_leaves_with_the_last(merge: impl TestMerge) {
        let (world, mut session) = World::with(merge, "one").await;
        let mut ben = world.join(&mut session, "ben").await;
        let (old, new) = (stays(&mut session).await, stays(&mut session).await);
        session.show_outside(old.writer, mia(None)).unwrap();
        assert_eq!(ben.event().await, None, "nobody was shown");
        session
            .show_outside(old.writer, mia(Some(vec![1])))
            .unwrap();
        session
            .show_outside(new.writer, mia(Some(vec![2])))
            .unwrap();
        ben.catch_up().await;
        session.disconnect(old.writer, Ended::Left);
        assert_eq!(ben.event().await, None);
        session.disconnect(new.writer, Ended::Left);
        let left = ben.event().await;
        assert!(matches!(left, Some(Event::Presence { here: false, .. })));
    }

    pub async fn however_many_are_here_whoever_joins_sees_them(merge: impl TestMerge) {
        let mut world = World::new(merge);
        world.limits.waiting_events = 2;
        let mut session = world.open().await;
        let stays = stays(&mut session).await;
        let carrier = stays.writer;
        for more in 0..10 {
            let shown = ShownOutside {
                author: "mia",
                writer: WriterId::new(FIRST_OUTSIDE_WRITER + more),
                data: Some(vec![1]),
            };
            session.show_outside(carrier, shown).unwrap();
        }
        let gone = ShownOutside {
            author: "mia",
            writer: WriterId::new(FIRST_OUTSIDE_WRITER),
            data: None,
        };
        session.show_outside(carrier, gone).unwrap();
        let mut late = world.join(&mut session, "ben").await;
        for more in 1..10 {
            let event = late.event().await;
            let expected = WriterId::new(FIRST_OUTSIDE_WRITER + more);
            assert!(
                matches!(event, Some(Event::Presence { writer, here: true, .. }) if writer == expected)
            );
        }
        assert_eq!(late.event().await, None);
    }
}
