use crate::helpers::{
    a_moment, by, leaves, publishes, runs, settle, turn_off, turn_on, until_called, LOST,
};
use crate::toy::{place, signed_in, World, DESK, ME, PERSON};
use nessa_sync::broken::Fault;
use nessa_sync::publishing::application::{Cause, Left, WhoIsIn, Why};
use nessa_sync::publishing::domain::Phase;
use std::time::Duration;

#[tokio::test]
async fn signing_out_takes_everything_off_and_keeps_the_items() {
    let world = World::new();
    world.source.write(PERSON, "a", "x");
    let publisher = publishes(&world).await;
    assert_eq!(world.signs_out(&publisher).await, Left::Stopped);
    assert_eq!((world.shelf.held(), world.phase().await), (0, Phase::Off));
    let owed = &world.store.events()[2];
    assert_eq!(
        (owed.cause, owed.by.clone()),
        (Cause::SignedOut, Some(by()))
    );
}

#[tokio::test]
async fn nothing_is_there_after_signing_out_even_when_requests_arrive_late() {
    let world = World::new();
    world.source.write(PERSON, "a", "x");
    let publisher = publishes(&world).await;
    world.source.write(PERSON, "a", "y");
    world.shelf.faults.break_all(Fault::ArriveLate);
    publisher.work().await;
    world.shelf.faults.heal();
    world.signs_out(&publisher).await;
    world.shelf.faults.late_calls_arrive();
    settle(&publisher).await;
    assert_eq!((world.shelf.held(), world.shelf.is_open(DESK)), (0, false));
}

#[tokio::test(start_paused = true)]
async fn signing_out_drops_the_work_in_hand() {
    let world = World::new();
    world.source.write(PERSON, "a", "x");
    let publisher = publishes(&world).await;
    world.source.write(PERSON, "a", "y");
    world.shelf.faults.break_call(3, Fault::HangAfter);
    let working = tokio::spawn({
        let publisher = publisher.clone();
        async move { publisher.work().await }
    });
    until_called(&world.shelf.faults, 3).await;
    assert_eq!(leaves(&publisher).await, Left::Stopped);
    working.await.unwrap();
    assert_eq!((world.shelf.held(), world.phase().await), (0, Phase::Off));
}

#[tokio::test(start_paused = true)]
async fn an_offline_sign_out_finishes_and_the_stop_waits_for_the_same_account() {
    for fault in [Fault::Refuse, Fault::HangBefore] {
        let world = World::new();
        world.source.write(PERSON, "a", "x");
        let publisher = publishes(&world).await;
        world.shelf.faults.break_all(fault);
        let before = tokio::time::Instant::now();
        assert_eq!(leaves(&publisher).await, Left::Owed(Why::Shelf));
        assert!(before.elapsed() <= Duration::from_secs(10));
        world.shelf.faults.heal();
        world.signs_in(&publisher, Some(signed_in("somebody-else", DESK)));
        settle(&publisher).await;
        assert_eq!(world.shelf.faults.calls(), 0);
        assert_eq!(world.phase().await, Phase::Stopping);
        world.signs_in(&publisher, Some(signed_in(ME, DESK)));
        settle(&publisher).await;
        assert_eq!((world.shelf.held(), world.phase().await), (0, Phase::Off));
    }
}

#[tokio::test]
async fn a_sign_out_that_cannot_be_saved_is_owed_and_comes_before_anything_else() {
    for same_person_at_once in [false, true] {
        let world = World::new();
        world.source.write(PERSON, "a", "x");
        let publisher = publishes(&world).await;
        world.store.faults.break_all(Fault::Refuse);
        assert_eq!(leaves(&publisher).await, Left::Owed(Why::Storage));
        world.store.faults.heal();
        if same_person_at_once {
            world.signs_in(&publisher, Some(signed_in(ME, DESK)));
            turn_on(&publisher, "on-again").await.unwrap();
            assert_eq!(world.shelf.held(), 0);
            turn_off(&publisher, "off-again").await.unwrap();
        } else {
            world.signs_in(&publisher, None);
            settle(&publisher).await;
            assert_eq!(world.phase().await, Phase::Stopping);
        }
        let events = world.store.events();
        let owed = events.iter().find(|one| one.cause == Cause::SignedOut);
        assert_eq!(owed.unwrap().by, Some(by()));
        world.signs_in(&publisher, Some(signed_in(ME, DESK)));
        settle(&publisher).await;
        assert_eq!((world.shelf.held(), world.phase().await), (0, Phase::Off));
    }
}

#[tokio::test]
async fn another_sign_in_leaves_a_stop_that_is_owed() {
    for (now, cause) in [
        (
            WhoIsIn::SignedIn(signed_in("somebody-else", DESK)),
            Cause::OtherAccount,
        ),
        (WhoIsIn::Nobody, Cause::NobodySignedIn),
    ] {
        let world = World::new();
        world.source.write(PERSON, "a", "x");
        let publisher = publishes(&world).await;
        let calls = world.shelf.faults.calls();
        world.accounts.set(now);
        settle(&publisher).await;
        assert_eq!(world.shelf.faults.calls(), calls);
        assert_eq!(world.causes().last().unwrap().1, cause);
        world.accounts.set(WhoIsIn::SignedIn(signed_in(ME, DESK)));
        settle(&publisher).await;
        assert_eq!(world.shelf.held(), 0);
    }
}

#[tokio::test]
async fn signing_out_while_starting_leaves_no_open_run() {
    for fault in LOST {
        let world = World::new();
        let publisher = world.publisher();
        turn_on(&publisher, "on").await.unwrap();
        world.shelf.faults.break_all(fault);
        publisher.work().await;
        world.shelf.faults.heal();
        assert_eq!(leaves(&publisher).await, Left::Stopped);
        world.shelf.faults.late_calls_arrive();
        assert_eq!(world.phase().await, Phase::Off);
        assert!(!world.shelf.is_open(DESK), "{fault:?}");
    }
}

#[tokio::test(start_paused = true)]
async fn a_stop_that_already_hangs_does_not_block_signing_out() {
    let world = World::new();
    world.source.write(PERSON, "a", "x");
    let publisher = publishes(&world).await;
    let running = runs(&publisher);
    a_moment().await;
    world.shelf.faults.break_next(1, Fault::HangBefore);
    turn_off(&publisher, "off").await.unwrap();
    a_moment().await;
    assert_eq!(world.shelf.held(), 1);
    assert_eq!(world.signs_out(&publisher).await, Left::Stopped);
    assert_eq!(world.shelf.held(), 0);
    running.abort();
}

#[tokio::test(start_paused = true)]
async fn nobody_turns_it_on_while_signing_out() {
    for still_signed_in in [true, false] {
        for wait in 0..40 {
            let world = World::new();
            world.source.write(PERSON, "a", "x");
            let publisher = publishes(&world).await;
            let running = runs(&publisher);
            a_moment().await;
            world.shelf.faults.break_next(2, Fault::HangBefore);
            let (_, on) = tokio::join!(leaves(&publisher), async {
                tokio::time::sleep(Duration::from_millis(200 * wait)).await;
                turn_on(&publisher, "again").await
            });
            assert_eq!(on, Err(Why::SignIn), "{wait}");
            let now = still_signed_in.then(|| signed_in(ME, DESK));
            world.signs_in(&publisher, now);
            a_moment().await;
            assert_eq!(
                (world.shelf.held(), world.phase().await),
                (0, Phase::Off),
                "{wait}"
            );
            running.abort();
        }
    }
}

#[tokio::test(start_paused = true)]
async fn a_sign_in_reported_during_a_sign_out_does_not_let_the_old_session_work() {
    let world = World::new();
    world.source.write(PERSON, "a", "x");
    let publisher = publishes(&world).await;
    world.shelf.faults.break_next(1, Fault::HangBefore);
    tokio::join!(leaves(&publisher), async {
        a_moment().await;
        publisher.sign_in_changed();
    });
    assert_eq!(turn_on(&publisher, "again").await, Err(Why::SignIn));
    world.signs_in(&publisher, Some(signed_in(ME, DESK)));
    turn_on(&publisher, "later").await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn a_question_from_before_a_sign_out_changes_nothing_after_it() {
    let world = World::new();
    let publisher = std::sync::Arc::new(world.publisher());
    world.packing.faults.break_next(1, Fault::Wait);
    let asking = tokio::spawn({
        let publisher = publisher.clone();
        async move { turn_on(&publisher, "on").await }
    });
    a_moment().await;
    let pass = publisher.pass().unwrap();
    world.signs_out(&publisher).await;
    world.signs_in(&publisher, Some(signed_in(ME, DESK)));
    world.packing.faults.go_on();
    assert_eq!(asking.await.unwrap(), Err(Why::SignIn));
    assert_eq!(publisher.decide(pass).await.err(), Some(Why::SignIn));
    let now = publisher.pass().unwrap();
    assert!(publisher.decide(now).await.is_ok());
    settle(&publisher).await;
    assert!(!world.shelf.is_open(DESK));
}

#[tokio::test(start_paused = true)]
async fn signing_out_never_waits_for_who_is_signed_in() {
    let world = World::new();
    world.source.write(PERSON, "a", "x");
    let publisher = publishes(&world).await;
    let key = world.shelf.entry_at(DESK, "a").unwrap().entry.key;
    let running = runs(&publisher);
    a_moment().await;
    world.accounts.faults.break_all(Fault::HangBefore);
    publisher.source_changed();
    let sealing = tokio::spawn({
        let publisher = publisher.clone();
        async move { publisher.reseal(&place(DESK, "a"), &key, &key).await }
    });
    a_moment().await;
    let before = tokio::time::Instant::now();
    assert_eq!(leaves(&publisher).await, Left::Stopped);
    assert_eq!(before.elapsed(), Duration::ZERO);
    assert_eq!(sealing.await.unwrap(), Err(Why::SignIn));
    running.abort();
}

#[tokio::test(start_paused = true)]
async fn a_stop_that_fails_is_recorded_once() {
    let world = World::new();
    let publisher = publishes(&world).await;
    for fault in [Fault::HangBefore, Fault::Refuse] {
        world.shelf.faults.break_all(fault);
        leaves(&publisher).await;
        world.signs_in(&publisher, Some(signed_in(ME, DESK)));
        let _ = tokio::time::timeout(Duration::from_secs(60), publisher.work()).await;
    }
    world.shelf.faults.heal();
    settle(&publisher).await;
    let causes = [
        Cause::SignedOut,
        Cause::Refused(Why::Shelf),
        Cause::ShelfAnswered,
    ];
    assert_eq!(world.causes()[2..], causes.map(|cause| ("-".into(), cause)));
}

#[tokio::test(start_paused = true)]
async fn a_stop_done_meanwhile_is_not_done_again() {
    let world = World::new();
    let publisher = publishes(&world).await;
    turn_off(&publisher, "off").await.unwrap();
    let before = world.shelf.faults.calls();
    world.shelf.faults.break_next(1, Fault::Wait);
    let working = tokio::spawn({
        let publisher = publisher.clone();
        async move { publisher.work().await }
    });
    a_moment().await;
    let (asked, ()) = tokio::join!(turn_on(&publisher, "on"), async {
        a_moment().await;
        world.shelf.faults.go_on();
    });
    asked.unwrap();
    working.await.unwrap();
    assert_eq!(world.shelf.faults.calls() - before, 2);
    settle(&publisher).await;
    assert!(world.shelf.is_open(DESK));
}

#[tokio::test(start_paused = true)]
async fn a_turn_on_that_was_given_up_on_does_not_come_after_a_sign_out() {
    for call in 0..12 {
        let world = World::new();
        world.source.write(PERSON, "a", "x");
        let publisher = world.publisher();
        world.store.faults.break_call(call, Fault::ArriveLate);
        let answer = turn_on(&publisher, "ask-on").await;
        world.store.faults.heal();
        leaves(&publisher).await;
        world.signs_in(&publisher, Some(signed_in(ME, DESK)));
        world.store.faults.late_calls_arrive();
        settle(&publisher).await;
        let ended = (world.phase().await, world.shelf.held());
        assert_eq!(ended, (Phase::Off, 0), "call {call} answered {answer:?}");
    }
}
