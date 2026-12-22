use crate::helpers::{a_moment, bytes, publishes, runs, settle, turn_on, SEVEN_HOURS};
use crate::toy::{id, place, signed_in, World, DESK, LAPTOP, ME, PERSON};
use nessa_sync::broken::Fault;
use nessa_sync::publishing::application::{
    Cause, Changed, PackingProblem, PublisherStore, Shelf, Turn, WhoIsIn, Why,
};
use nessa_sync::publishing::domain::{Phase, There, Trouble};
use std::time::Duration;

const RUN: u64 = 1;

#[tokio::test]
async fn nothing_is_sent_before_it_is_turned_on() {
    let world = World::new();
    world.source.write(PERSON, "a", "one");
    settle(&world.publisher()).await;
    assert_eq!(world.phase().await, Phase::Off);
    assert_eq!(world.shelf.faults.calls(), 0);
    assert_eq!(world.packing.faults.calls(), 0);
}

#[tokio::test]
async fn follows_each_change_and_removes_what_is_not_wanted() {
    let world = World::new();
    world.source.write(PERSON, "a", "one");
    world.source.write(PERSON, "b", "two");
    world.source.write(PERSON, "c", "three");
    world.source.write("somebody else", "d", "four");
    let publisher = publishes(&world).await;
    assert_eq!(world.says("a"), Some(1));
    assert_eq!(world.says("d"), None);
    world.source.write(PERSON, "a", "one more");
    world.source.delete("b");
    world.source.give("c", "somebody else");
    settle(&publisher).await;
    assert_eq!(world.says("a"), Some(2));
    assert_eq!((world.shelf.held(), world.packing.keys_held()), (1, 1));
    assert!(world.item("b").await.is_empty());
    let causes = world.causes();
    for gone in ["b", "c"] {
        assert!(causes.contains(&(gone.into(), Cause::NotWanted)));
    }
    assert!(
        !causes.iter().any(|one| one.0 == "a"),
        "bookkeeping leaves no record"
    );
}

#[tokio::test]
async fn only_new_parts_are_sent() {
    let world = World::new();
    world.source.write(PERSON, "a", "three parts.");
    let publisher = publishes(&world).await;
    assert_eq!(world.shelf.parts_sent(), 3);
    world.source.write(PERSON, "a", "one");
    settle(&publisher).await;
    assert_eq!(world.shelf.parts_sent(), 4);
    assert_eq!(world.version("a", 0), b"three parts.");
    assert_eq!(world.version("a", 1), b"one");
    settle(&publisher).await;
    assert_eq!(world.revision("a"), Some(2));
}

#[tokio::test]
async fn many_items_are_followed_page_by_page() {
    let world = World::new();
    for number in 0..401 {
        world.source.write(PERSON, &format!("{number:04}"), "x");
    }
    let publisher = publishes(&world).await;
    assert_eq!(world.shelf.held(), 401);
    for number in 100..350 {
        world.source.delete(&format!("{number:04}"));
    }
    settle(&publisher).await;
    assert_eq!(world.shelf.held(), 151);
    let account = id(ME);
    let kept = world.store.items(&account, None, 1_000).await.unwrap();
    assert_eq!(kept.len(), 151);
}

#[tokio::test]
async fn a_full_shelf_leaves_out_later_groups_and_then_whole_items() {
    let world = World::new();
    world.source.write(PERSON, "a", bytes(1, 40));
    world.source.write(PERSON, "a", bytes(2, 10));
    world.source.write(PERSON, "b", bytes(3, 40));
    world.source.write(PERSON, "c", bytes(4, 4));
    world.shelf.allow(Some(20));
    let publisher = publishes(&world).await;
    let entry = world.shelf.entry_at(DESK, "a").unwrap().entry;
    assert_eq!(entry.contents.versions, [(1, 10)]);
    assert_eq!((world.says("b"), world.says("c")), (None, Some(1)));
    let trouble = world.item("b").await.fact.trouble;
    assert_eq!(trouble, Some(Trouble::Full { change: 1 }));
    assert!(world
        .causes()
        .contains(&("b".into(), Cause::Refused(Why::Full))));
    world.shelf.allow(None);
    settle(&publisher).await;
    assert_eq!(world.says("b"), None, "it rests until the next comparison");
    world.clock.advance(SEVEN_HOURS);
    settle(&publisher).await;
    assert_eq!(world.says("b"), Some(1));
}

#[tokio::test]
async fn when_all_groups_together_do_not_fit_the_first_is_kept() {
    let world = World::new();
    world.source.write(PERSON, "a", bytes(1, 20));
    let publisher = publishes(&world).await;
    world.shelf.allow(Some(30));
    world.source.write(PERSON, "a", bytes(2, 20));
    settle(&publisher).await;
    assert_eq!(world.says("a"), Some(2));
    assert_eq!(world.version("a", 1), bytes(2, 20));
}

#[tokio::test]
async fn an_item_that_cannot_be_packed_is_recorded_once_and_holds_nothing_up() {
    let world = World::new();
    world.source.write(PERSON, "empty", "");
    world.source.write(PERSON, "huge", vec![0; 65]);
    world.source.write(PERSON, "was empty", "");
    world.source.write(PERSON, "was empty", "x");
    let publisher = publishes(&world).await;
    for name in ["empty", "huge"] {
        let trouble = world.item(name).await.fact.trouble;
        assert_eq!(trouble, Some(Trouble::Failed { change: 1 }));
        let why = Cause::Refused(Why::Item("too_large_or_empty"));
        assert!(world.causes().contains(&(name.into(), why)));
    }
    assert_eq!(world.says("was empty"), Some(2));
    let recorded = world.causes().len();
    for _ in 0..3 {
        world.clock.advance(SEVEN_HOURS);
        settle(&publisher).await;
    }
    assert_eq!(world.causes().len(), recorded);
}

#[tokio::test]
async fn it_may_be_there_from_before_the_first_request() {
    let world = World::new();
    let publisher = publishes(&world).await;
    world.source.write(PERSON, "a", "x");
    world.shelf.faults.break_all(Fault::Refuse);
    publisher.work().await;
    assert_eq!(world.item("a").await.fact.there, There::Maybe);
}

#[tokio::test]
async fn waits_grow_while_the_shelf_is_away() {
    let world = World::new();
    let publisher = publishes(&world).await;
    world.source.write(PERSON, "a", "x");
    world.shelf.faults.break_all(Fault::Refuse);
    assert_eq!(publisher.work().await, Turn::Wait(Duration::from_secs(2)));
    assert_eq!(publisher.work().await, Turn::Wait(Duration::from_secs(4)));
    assert_eq!(publisher.waiting(), Some(Why::Shelf));
    for _ in 0..20 {
        publisher.work().await;
    }
    assert_eq!(publisher.work().await, Turn::Wait(Duration::from_secs(300)));
    world.shelf.faults.heal();
    settle(&publisher).await;
    assert_eq!(publisher.waiting(), None);
    assert_eq!(world.says("a"), Some(1));
}

#[tokio::test]
async fn what_the_host_waits_for_is_named_and_forgets_nothing() {
    let slow = Duration::from_secs(7_200);
    for (problem, waits, why) in [
        (PackingProblem::NotNow("locked"), 2, Why::Host("locked")),
        (PackingProblem::SignedOut, 2, Why::SignIn),
        (PackingProblem::SlowDown(slow), 3_600, Why::Shelf),
    ] {
        let world = World::new();
        let publisher = publishes(&world).await;
        world.source.write(PERSON, "a", "x");
        world.source.write(PERSON, "b", "x");
        world.packing.answer_with(Some(problem));
        let turn = publisher.work().await;
        assert_eq!(turn, Turn::Wait(Duration::from_secs(waits)));
        assert_eq!(publisher.waiting(), Some(why));
        world.packing.answer_with(None);
        settle(&publisher).await;
        assert_eq!((world.says("a"), world.says("b")), (Some(1), Some(1)));
    }
}

#[tokio::test]
async fn not_knowing_who_is_signed_in_stops_nothing() {
    let world = World::new();
    world.source.write(PERSON, "a", "x");
    let publisher = publishes(&world).await;
    let calls = world.shelf.faults.calls();
    world.accounts.set(WhoIsIn::CantTell(Why::Host("locked")));
    assert!(matches!(publisher.work().await, Turn::Wait(_)));
    assert_eq!(world.phase().await, Phase::On);
    assert_eq!(world.shelf.faults.calls(), calls);
    assert_eq!(world.says("a"), Some(1));
}

#[tokio::test]
async fn a_failure_of_a_few_items_does_not_hold_up_the_others() {
    let world = World::new();
    for name in ["a", "b", "c", "d", "e"] {
        world.source.write(PERSON, name, "x");
        world.source.make_readable(name, false);
    }
    world.source.write(PERSON, "f", "x");
    let publisher = world.publisher();
    turn_on(&publisher, "on").await.unwrap();
    for _ in 0..4 {
        publisher.work().await;
    }
    assert_eq!(world.says("f"), Some(1));
    for name in ["a", "b", "c", "d"] {
        world.source.delete(name);
    }
    world.source.write(PERSON, "g", "x");
    assert!(matches!(publisher.work().await, Turn::Later(_)));
    assert_eq!(world.says("g"), Some(1));
    world.source.make_readable("e", true);
    settle(&publisher).await;
    assert_eq!(world.says("e"), Some(1));
}

#[tokio::test]
async fn a_change_made_while_sending_is_sent_next() {
    let world = World::new();
    world.source.write(PERSON, "a", "first");
    world.packing.change_while_read(3);
    let publisher = world.publisher();
    turn_on(&publisher, "on").await.unwrap();
    publisher.work().await;
    assert_eq!(world.says("a"), Some(1), "the entry says what was read");
    assert!(!world.is_done("a").await);
    for _ in 0..3 {
        settle(&publisher).await;
    }
    assert_eq!(world.says("a"), Some(4));
    assert!(world.is_done("a").await);
}

#[tokio::test]
async fn a_key_that_was_lost_is_replaced() {
    let world = World::new();
    world.source.write(PERSON, "a", "x");
    let publisher = publishes(&world).await;
    let lost = world.item("a").await.held.unwrap();
    world.packing.lose(&lost);
    world.source.write(PERSON, "a", "y");
    settle(&publisher).await;
    assert_ne!(world.item("a").await.held.unwrap(), lost);
    assert_eq!(
        (world.version("a", 0), world.version("a", 1)),
        (b"x".to_vec(), b"y".to_vec())
    );
}

#[tokio::test]
async fn a_key_is_let_go_of_when_its_item_went_while_off() {
    let world = World::new();
    world.source.write(PERSON, "a", "x");
    world.source.write(PERSON, "b", "x");
    let publisher = publishes(&world).await;
    crate::helpers::turn_off(&publisher, "off").await.unwrap();
    settle(&publisher).await;
    assert_eq!((world.shelf.held(), world.packing.keys_held()), (0, 2));
    world.source.delete("a");
    turn_on(&publisher, "on-again").await.unwrap();
    settle(&publisher).await;
    assert_eq!((world.shelf.held(), world.packing.keys_held()), (1, 1));
}

#[tokio::test]
async fn a_run_stopped_elsewhere_ends_here() {
    for changes_here in [true, false] {
        let world = World::new();
        world.source.write(PERSON, "a", "x");
        let publisher = publishes(&world).await;
        let desk = signed_in(ME, DESK);
        world
            .shelf
            .stop(&desk, RUN, &id("elsewhere"))
            .await
            .unwrap();
        if changes_here {
            world.source.write(PERSON, "a", "y");
        } else {
            world.clock.advance(SEVEN_HOURS);
        }
        settle(&publisher).await;
        assert_eq!(world.phase().await, Phase::Off);
        assert_eq!((world.shelf.held(), world.shelf.is_open(DESK)), (0, false));
        assert_eq!(world.causes().last().unwrap().1, Cause::StoppedElsewhere);
    }
}

#[tokio::test]
async fn a_run_started_elsewhere_is_taken_over() {
    let world = World::new();
    world.source.write(PERSON, "a", "x");
    let publisher = publishes(&world).await;
    let desk = signed_in(ME, DESK);
    world.shelf.start(&desk, &id("elsewhere")).await.unwrap();
    world.source.write(PERSON, "a", "y");
    settle(&publisher).await;
    assert_eq!((world.phase().await, world.says("a")), (Phase::On, Some(2)));
}

#[tokio::test]
async fn a_comparison_finds_missing_and_stray_entries() {
    let world = World::new();
    world.source.write(PERSON, "a", "x");
    world.source.write(PERSON, "b", "x");
    let publisher = publishes(&world).await;
    let stray = world.shelf.entry_at(DESK, "b").unwrap();
    world.shelf.put_back(DESK, "gone", stray);
    world.shelf.lose(DESK, "a");
    settle(&publisher).await;
    assert_eq!(world.shelf.held(), 2, "nothing looks yet");
    world.clock.advance(SEVEN_HOURS);
    settle(&publisher).await;
    assert_eq!(world.revision("a"), Some(2));
    assert!(world.shelf.entry_at(DESK, "gone").is_none());
    assert_eq!(world.shelf.held(), 2);
}

#[tokio::test]
async fn a_shelf_restored_from_a_backup_is_brought_past_what_was_seen() {
    for missed in [1, 2] {
        let world = World::new();
        world.source.write(PERSON, "a", "one");
        let publisher = publishes(&world).await;
        let backup = world.shelf.backup();
        for _ in 0..missed {
            world.source.write(PERSON, "a", "next");
            settle(&publisher).await;
        }
        let seen = world.revision("a").unwrap();
        world.shelf.restore(backup);
        world.clock.advance(SEVEN_HOURS);
        settle(&publisher).await;
        assert_eq!(world.revision("a"), Some(seen + 1));
        assert_eq!(world.says("a"), Some(1 + missed));
        assert_eq!(world.version("a", missed as usize), b"next");
        let sent = world.shelf.parts_sent();
        world.clock.advance(SEVEN_HOURS);
        settle(&publisher).await;
        assert_eq!(world.shelf.parts_sent(), sent);
    }
}

#[tokio::test]
async fn an_entry_nobody_here_signed_is_replaced() {
    let world = World::new();
    world.source.write(PERSON, "a", "x");
    let publisher = publishes(&world).await;
    let mut entry = world.shelf.entry_at(DESK, "a").unwrap();
    entry.entry.contents.change = 2;
    world.shelf.put_back(DESK, "a", entry);
    world.source.write(PERSON, "a", "y");
    settle(&publisher).await;
    assert_eq!(world.revision("a"), Some(2), "it isn't taken for change 2");
    assert_eq!(world.version("a", 0), b"x");
}

#[tokio::test]
async fn each_device_has_its_own_entries() {
    let world = World::new();
    world.source.write(PERSON, "a", "x");
    let publisher = publishes(&world).await;
    let laptop = world.beside(LAPTOP);
    laptop.source.write(PERSON, "a", "x");
    publishes(&laptop).await;
    assert_eq!(world.shelf.held(), 2);
    crate::helpers::leaves(&publisher).await;
    assert!(world.shelf.entry_at(DESK, "a").is_none());
    assert!(world.shelf.entry_at(LAPTOP, "a").is_some());
}

#[tokio::test]
async fn a_removal_that_fails_is_recorded_once() {
    let world = World::new();
    world.source.write(PERSON, "a", "x");
    let publisher = publishes(&world).await;
    let before = world.causes().len();
    world.source.delete("a");
    world.shelf.faults.break_all(Fault::Refuse);
    for _ in 0..3 {
        publisher.work().await;
    }
    world.shelf.faults.heal();
    settle(&publisher).await;
    let expected = [Cause::Refused(Why::Shelf), Cause::NotWanted];
    assert_eq!(
        world.causes()[before..],
        expected.map(|cause| ("a".into(), cause))
    );
}

#[tokio::test(start_paused = true)]
async fn a_first_entry_that_arrives_during_its_removal_is_refused() {
    for nth in 0..6 {
        let world = World::new();
        let publisher = publishes(&world).await;
        world.source.write(PERSON, "a", "x");
        world.shelf.faults.break_from(nth, Fault::ArriveLate);
        publisher.work().await;
        world.shelf.faults.heal();
        world.source.delete("a");
        world.packing.faults.break_next(1, Fault::Wait);
        tokio::join!(settle(&publisher), async {
            a_moment().await;
            world.shelf.faults.late_calls_arrive();
            world.packing.faults.go_on();
        });
        world.packing.faults.go_on();
        assert_eq!(world.shelf.held(), 0, "{nth}");
    }
}

/// The write that says "sent" lands long after its answer was given up on.
#[tokio::test]
async fn a_late_write_never_replaces_a_newer_one() {
    let world = World::new();
    world.source.write(PERSON, "a", "x");
    let publisher = publishes(&world).await;
    let old = world.item("a").await;
    world.source.delete("a");
    settle(&publisher).await;
    let late = Changed {
        before: old.version,
        to: old.clone(),
        record: None,
        at_ms: 1,
    };
    let refused = world.store.write_item(&id(ME), RUN, late.clone()).await;
    assert!(refused.is_err());
    world.source.write(PERSON, "a", "y");
    settle(&publisher).await;
    let refused = world.store.write_item(&id(ME), RUN, late).await;
    assert!(refused.is_err());
    assert!(world.is_done("a").await);
}

#[tokio::test]
async fn a_clock_that_steps_back_changes_nothing() {
    let world = World::new();
    world.source.write(PERSON, "a", "x");
    let publisher = world.publisher();
    turn_on(&publisher, "on").await.unwrap();
    world.clock.step_back(Duration::from_millis(5));
    settle(&publisher).await;
    assert_eq!(world.says("a"), Some(1));
}

#[tokio::test(start_paused = true)]
async fn the_loop_follows_hints_but_never_cuts_a_wait_short() {
    let world = World::new();
    let publisher = publishes(&world).await;
    let running = runs(&publisher);
    a_moment().await;
    world.source.write(PERSON, "a", "x");
    publisher.source_changed();
    a_moment().await;
    assert_eq!(world.says("a"), Some(1));

    world.shelf.faults.break_all(Fault::Refuse);
    world.source.write(PERSON, "a", "y");
    publisher.source_changed();
    a_moment().await;
    let calls = world.shelf.faults.calls();
    publisher.source_changed();
    a_moment().await;
    assert_eq!(world.shelf.faults.calls(), calls);
    world.shelf.faults.heal();
    publisher.look_now();
    a_moment().await;
    assert_eq!(world.says("a"), Some(2));

    world.source.write(PERSON, "a", "z");
    tokio::time::sleep(Duration::from_secs(11 * 60)).await;
    assert_eq!(world.says("a"), Some(3), "it looks without a hint too");
    running.abort();
}

#[tokio::test]
async fn both_sides_are_shown_in_order() {
    let world = World::new();
    for name in ["b", "d"] {
        world.source.write(PERSON, name, "x");
    }
    let publisher = publishes(&world).await;
    world.source.write(PERSON, "a", "x");
    world.source.write(PERSON, "d", "y");
    world.source.delete("b");
    world.source.write(PERSON, "e", "x");
    let standing = publisher.standing(&id(ME)).await.unwrap();
    let sides = publisher.sides(&standing, None).await.unwrap();
    assert_eq!(sides.next, None);
    let shown: Vec<_> = sides
        .sides
        .iter()
        .map(|one| (one.item.id.as_str(), one.change, one.item.fact.says))
        .collect();
    assert_eq!(
        shown,
        [
            ("a", Some(1), None),
            ("b", None, Some(1)),
            ("d", Some(2), Some(1)),
            ("e", Some(1), None),
        ]
    );
}

#[tokio::test]
async fn an_item_can_be_left_out_for_one_account_alone() {
    let world = World::new();
    world.source.write(PERSON, "a", "one");
    world.source.write(PERSON, "b", "two");
    world.source.leave_out("somebody-else", "a");
    world.source.leave_out(ME, "b");
    let publisher = publishes(&world).await;
    assert_eq!((world.says("a"), world.says("b")), (Some(1), None));
    world.source.leave_out(ME, "a");
    let lost = world.shelf.entry_at(DESK, "a").unwrap().entry.key;
    let to = world.packing.new_version(&lost.name);
    let again = publisher.send_again(&place(DESK, "a"), &to).await;
    assert_eq!(again, Ok(false));
    settle(&publisher).await;
    assert_eq!(world.shelf.held(), 0);
}

#[tokio::test]
async fn a_new_change_is_sent_after_an_old_backup_was_sealed_again() {
    let desk = World::new();
    let laptop = desk.beside(LAPTOP);
    desk.source.write(PERSON, "a", "x");
    let publisher = publishes(&desk).await;
    let backup = desk.shelf.backup();
    desk.source.write(PERSON, "a", "y");
    settle(&publisher).await;
    assert_eq!(desk.says("a"), Some(2));
    desk.shelf.restore(backup);
    let other = laptop.publisher();
    let from = desk.shelf.entry_at(DESK, "a").unwrap().entry.key;
    let to = laptop.packing.new_version(&from.name);
    other.reseal(&place(DESK, "a"), &from, &to).await.unwrap();
    for _ in 0..3 {
        desk.clock.advance(SEVEN_HOURS);
        settle(&publisher).await;
    }
    assert_eq!(desk.says("a"), Some(2));
}

#[tokio::test]
async fn a_restored_shelf_that_names_the_old_run_again_is_followed() {
    let world = World::new();
    world.source.write(PERSON, "a", "x");
    let publisher = world.publisher();
    turn_on(&publisher, "ask-on").await.unwrap();
    world.shelf.faults.break_call(0, Fault::LoseAnswer);
    publisher.work().await;
    assert_eq!(world.phase().await, Phase::Starting);
    let backup = world.shelf.backup();
    world.shelf.restore(backup);
    settle(&publisher).await;
    assert_eq!((world.phase().await, world.says("a")), (Phase::On, Some(1)));
}
