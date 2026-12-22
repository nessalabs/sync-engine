use crate::world::with_each_merge;

with_each_merge!(
    whoever_may_only_read_changes_nothing,
    access_that_ends_is_noticed_with_the_next_change,
    asking_again_ends_only_who_is_affected,
    access_that_cannot_be_told_changes_nothing,
    a_log_that_access_says_is_gone_ends_for_everybody,
    a_log_that_goes_while_access_is_asked_again_is_gone,
);

mod cases {
    use crate::world::{text, TestMerge, World};
    use nessa_sync::broken::Fault;
    use nessa_sync::shared_log::application::{Ask, Permission, Refusal};
    use nessa_sync::shared_log::domain::{Ended, Piece};

    pub async fn whoever_may_only_read_changes_nothing(merge: impl TestMerge) {
        let (world, mut session) = World::with(merge, "one").await;
        world.ports.access.allow("rae", Some(Ask::Read));
        world.ports.access.allow("zed", None);
        let refused = world.try_join(&mut session, "zed").await;
        assert_eq!(refused.err(), Some(Refusal::NoAccess));
        let mut rae = world.join(&mut session, "rae").await;
        assert!(!rae.joined.can_write);
        let change = rae.writes("!");
        let refused = rae.sends(&mut session, &change).await;
        assert_eq!(refused, Err(Refusal::ReadOnly));
        let piece = Piece {
            at: 0,
            data: &change,
            more: false,
        };
        let refused = session.add_piece(rae.writer(), piece);
        assert_eq!(refused, Err(Refusal::ReadOnly));
        assert_eq!(text(&mut session), "one");
    }

    pub async fn access_that_ends_is_noticed_with_the_next_change(merge: impl TestMerge) {
        for (most, why) in [(None, Ended::AccessEnded), (Some(Ask::Read), Ended::Reload)] {
            let (world, mut session) = World::with(merge.clone(), "one").await;
            let mut ana = world.join(&mut session, "ana").await;
            world.ports.access.allow("ana", most);
            let change = ana.writes("!");
            let refused = ana.sends(&mut session, &change).await;
            assert_eq!(refused, Err(Refusal::ReadOnly));
            assert_eq!(ana.catch_up().await, Some(why));
            let over = ana.sends(&mut session, &change).await;
            assert_eq!(over, Err(Refusal::Ended));
            assert_eq!(text(&mut session), "one");
        }
    }

    pub async fn asking_again_ends_only_who_is_affected(merge: impl TestMerge) {
        let (world, mut session) = World::with(merge, "one").await;
        let mut ana = world.join(&mut session, "ana").await;
        let mut ben = world.join(&mut session, "ben").await;
        let mut cam = world.join(&mut session, "cam").await;
        world.ports.access.allow("ben", None);
        session.ask_again(|person| *person == "ana").await;
        assert_eq!(ben.catch_up().await, None);
        world.ports.access.allow("cam", Some(Ask::Read));
        session.ask_again(|_| true).await;
        assert_eq!(ana.catch_up().await, None);
        assert_eq!(ben.catch_up().await, Some(Ended::AccessEnded));
        assert_eq!(cam.catch_up().await, Some(Ended::Reload));
        ana.types(&mut session, "!").await;
        world.ports.access.faults.break_next(1, Fault::Refuse);
        session.ask_again(|_| true).await;
        assert_eq!(
            ana.catch_up().await,
            Some(Ended::Reload),
            "it can't be told"
        );
    }

    pub async fn a_log_that_access_says_is_gone_ends_for_everybody(merge: impl TestMerge) {
        for how in 0..4 {
            let (world, mut session) = World::with(merge.clone(), "one").await;
            let mut ana = world.join(&mut session, "ana").await;
            let mut ben = world.join(&mut session, "ben").await;
            let callers: Vec<_> = session.members().map(|one| *one.caller).collect();
            assert_eq!(callers, ["ana", "ben"]);
            let change = ana.writes("!");
            world.ports.access.all_gone_after(0);
            let calls = world.ports.access.faults.calls();
            let refused = match how {
                0 => ana.sends(&mut session, &change).await.err(),
                1 => world.try_join(&mut session, "cam").await.err(),
                2 => {
                    let request = crate::world::id("ask");
                    let asked = crate::world::asked(&request, "what");
                    let permission = Permission::Ask(&"ana");
                    session.answered(permission, &asked).await.err()
                }
                _ => {
                    session.ask_again(|_| true).await;
                    session.ready().err()
                }
            };
            assert_eq!(refused, Some(Refusal::Removed), "{how}");
            assert_eq!(world.ports.access.faults.calls(), calls + 1, "{how}");
            assert_eq!(session.ended(), Some(Ended::Removed));
            for one in [&mut ana, &mut ben] {
                assert_eq!(one.catch_up().await, Some(Ended::Removed), "{how}");
            }
        }
    }

    pub async fn a_log_that_goes_while_access_is_asked_again_is_gone(merge: impl TestMerge) {
        for more in 1..3 {
            let (world, mut session) = World::with(merge.clone(), "one").await;
            let mut ana = world.join(&mut session, "ana").await;
            let change = ana.writes("!");
            world.ports.access.allow("ana", Some(Ask::Read));
            world.ports.access.all_gone_after(more);
            let refused = ana.sends(&mut session, &change).await;
            assert_eq!(refused, Err(Refusal::Removed), "{more}");
            assert_eq!(ana.catch_up().await, Some(Ended::Removed), "{more}");
        }
    }

    pub async fn access_that_cannot_be_told_changes_nothing(merge: impl TestMerge) {
        let (world, mut session) = World::with(merge, "one").await;
        let mut ana = world.join(&mut session, "ana").await;
        let change = ana.writes("!");
        world.ports.access.faults.break_next(1, Fault::Refuse);
        let unknown = ana.sends(&mut session, &change).await;
        assert_eq!(unknown, Err(Refusal::Unavailable));
        assert_eq!(text(&mut session), "one");
        assert_eq!(ana.sends(&mut session, &change).await, Ok(Some(2)));
        for call in 0..2 {
            world.ports.access.faults.break_call(call, Fault::Refuse);
            let refused = world.try_join(&mut session, "ben").await;
            assert_eq!(refused.err(), Some(Refusal::Unavailable));
        }
    }
}
