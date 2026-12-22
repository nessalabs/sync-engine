//! Every call to every port goes wrong once, in every way, and each story still ends
//! with the shelf saying what the source says.

use crate::helpers::{by, is_at_rest, leaves, turn_off, turn_on, Publisher, SEVEN_HOURS};
use crate::toy::{World, DESK, PERSON};
use nessa_sync::broken::{Broken, Fault, EVERY_FAULT};
use nessa_sync::publishing::application::{Cause, Turn, Why};
use nessa_sync::publishing::domain::Phase;
use std::time::Duration;

const STUCK: Duration = Duration::from_secs(60 * 60);

struct Story {
    world: World,
    publisher: Publisher,
    label: String,
}

impl Story {
    /// The process ended while it waited, and began again from what was saved.
    fn begins_again(&mut self) {
        self.publisher = self.world.publisher();
    }

    async fn asks(&mut self, request: &str, on: bool) {
        for _ in 0..4 {
            let asked = async {
                if on {
                    turn_on(&self.publisher, request).await
                } else {
                    turn_off(&self.publisher, request).await
                }
            };
            match tokio::time::timeout(STUCK, asked).await {
                Err(_) => self.begins_again(),
                Ok(Ok(_)) => return,
                Ok(Err(Why::RequestReused)) => panic!("{}: reused", self.label),
                Ok(Err(_)) => {}
            }
        }
        panic!("{}: could not ask", self.label);
    }

    async fn settles(&mut self) {
        let mut rests = 0;
        for _ in 0..60 {
            match tokio::time::timeout(STUCK, self.publisher.work()).await {
                Err(_) => self.begins_again(),
                Ok(turn) if is_at_rest(turn) => rests += 1,
                Ok(_) => rests = 0,
            }
            if rests == 2 {
                return;
            }
        }
        panic!("{}: did not settle", self.label);
    }

    async fn is_caught_up(&mut self, items: &[(&str, Option<u64>)]) {
        self.settles().await;
        for faults in [
            &self.world.shelf.faults,
            &self.world.store.faults,
            &self.world.packing.faults,
        ] {
            faults.late_calls_arrive();
        }
        self.world.clock.advance(SEVEN_HOURS);
        self.settles().await;
        for (item, says) in items {
            assert_eq!(self.world.says(item), *says, "{}: {item}", self.label);
        }
    }
}

async fn story(on: impl Fn(&World) -> &Broken, nth: usize, fault: Fault) -> bool {
    let world = World::new();
    world.source.write(PERSON, "a", "first words");
    world.source.write(PERSON, "b", "other");
    on(&world).break_call(nth, fault);
    let mut story = Story {
        publisher: world.publisher(),
        world,
        label: format!("{fault:?} at call {nth}"),
    };
    story.asks("on", true).await;
    story.is_caught_up(&[("a", Some(1)), ("b", Some(1))]).await;
    story.world.source.write(PERSON, "a", "second");
    story.world.source.delete("b");
    story.is_caught_up(&[("a", Some(2)), ("b", None)]).await;
    story.world.source.write(PERSON, "a", "third");
    story.is_caught_up(&[("a", Some(3))]).await;
    let world = &story.world;
    let reached = on(world).calls() > nth;
    if reached {
        for (version, words) in ["first words", "second", "third"].iter().enumerate() {
            assert_eq!(
                world.version("a", version),
                words.as_bytes(),
                "{}",
                story.label
            );
        }
        assert_eq!(world.packing.keys_held(), 1, "{}", story.label);
        assert!(world.is_done("a").await, "{}", story.label);
        assert!(world.is_done("b").await, "{}", story.label);
    }
    world.source.write(PERSON, "a", "fourth");
    story.asks("off", false).await;
    story.is_caught_up(&[("a", None)]).await;
    assert!(!story.world.shelf.is_open(DESK), "{}", story.label);
    let calls = on(&story.world).calls();
    story.world.accounts.faults.heal();
    story.world.store.faults.heal();
    assert_eq!(story.world.phase().await, Phase::Off, "{}", story.label);
    calls > nth
}

async fn break_every_call(on: impl Fn(&World) -> &Broken) {
    for fault in EVERY_FAULT {
        let mut nth = 0;
        while story(&on, nth, fault).await {
            nth += 1;
        }
        assert!(nth > 10, "only {nth} calls were broken");
    }
}

#[tokio::test(start_paused = true)]
async fn every_call_to_the_shelf_can_break() {
    break_every_call(|world| &world.shelf.faults).await;
}

#[tokio::test(start_paused = true)]
async fn every_call_to_packing_can_break() {
    break_every_call(|world| &world.packing.faults).await;
}

#[tokio::test(start_paused = true)]
async fn every_read_of_the_source_can_break() {
    break_every_call(|world| &world.source.faults).await;
}

#[tokio::test(start_paused = true)]
async fn every_call_to_the_store_can_break() {
    break_every_call(|world| &world.store.faults).await;
}

#[tokio::test(start_paused = true)]
async fn every_question_of_who_is_signed_in_can_break() {
    break_every_call(|world| &world.accounts.faults).await;
}

/// Works a while before a sign-out, with one call to a port broken.
async fn sign_out_after(on: impl Fn(&World) -> &Broken, nth: usize, fault: Fault) -> bool {
    let label = format!("{fault:?} at call {nth}");
    let world = World::new();
    world.source.write(PERSON, "a", "first words");
    world.source.write(PERSON, "b", "other");
    let publisher = world.publisher();
    turn_on(&publisher, "on").await.unwrap();
    on(&world).break_call(nth, fault);
    for _ in 0..3 {
        let work = tokio::time::timeout(Duration::from_secs(60), publisher.work());
        if work.await.is_err() {
            break;
        }
    }
    let reached = on(&world).calls() > nth;
    world.signs_out(&publisher).await;
    world.shelf.faults.late_calls_arrive();
    world.store.faults.late_calls_arrive();
    assert!(matches!(publisher.work().await, Turn::Rest(_)), "{label}");
    assert_eq!(world.shelf.held(), 0, "{label}");
    assert!(!world.shelf.is_open(DESK), "{label}");
    assert_eq!(world.phase().await, Phase::Off, "{label}");
    reached
}

async fn sign_out_after_each(on: impl Fn(&World) -> &Broken) {
    for fault in EVERY_FAULT {
        let mut nth = 0;
        while sign_out_after(&on, nth, fault).await {
            nth += 1;
        }
        assert!(nth > 5, "only {nth} calls were broken");
    }
}

#[tokio::test(start_paused = true)]
async fn signing_out_at_any_call_to_the_shelf_leaves_nothing() {
    sign_out_after_each(|world| &world.shelf.faults).await;
}

#[tokio::test(start_paused = true)]
async fn signing_out_at_any_call_to_the_store_leaves_nothing() {
    sign_out_after_each(|world| &world.store.faults).await;
}

#[tokio::test(start_paused = true)]
async fn signing_out_at_any_call_to_packing_leaves_nothing() {
    sign_out_after_each(|world| &world.packing.faults).await;
}

/// Signs out while a call of the sign-out itself goes wrong.
#[tokio::test(start_paused = true)]
async fn one_broken_call_does_not_keep_a_sign_out_from_stopping() {
    for fault in EVERY_FAULT {
        for nth in 0..10 {
            for breaks_store in [false, true] {
                let label = format!("{fault:?} at call {nth}, store: {breaks_store}");
                let world = World::new();
                world.source.write(PERSON, "a", "words");
                let publisher = crate::helpers::publishes(&world).await;
                let faults = if breaks_store {
                    &world.store.faults
                } else {
                    &world.shelf.faults
                };
                faults.break_call(nth, fault);
                let before = tokio::time::Instant::now();
                leaves(&publisher).await;
                assert!(before.elapsed() <= Duration::from_secs(10), "{label}");
                world.signs_in(&publisher, None);
                assert_eq!(world.shelf.held(), 0, "{label}");
                faults.heal();
                faults.late_calls_arrive();
                publisher.work().await;
                assert_eq!(world.phase().await, Phase::Off, "{label}");
            }
        }
    }
}

/// What a person asked for is answered from the first time, whichever call broke.
#[tokio::test(start_paused = true)]
async fn asking_again_never_does_it_twice() {
    for fault in EVERY_FAULT {
        for nth in 0..12 {
            let world = World::new();
            let publisher = world.publisher();
            world.store.faults.break_call(nth, fault);
            for _ in 0..3 {
                let asked = turn_on(&publisher, "on");
                if matches!(tokio::time::timeout(STUCK, asked).await, Ok(Ok(_))) {
                    break;
                }
            }
            world.store.faults.heal();
            world.store.faults.late_calls_arrive();
            let events = world.store.events();
            let made = events.iter().filter(|one| one.cause == Cause::Asked);
            assert_eq!(made.count(), 1, "{fault:?} at call {nth}: {events:?}");
            assert!(events.iter().all(|one| one.by == Some(by())));
            assert_eq!(world.phase().await, Phase::Starting);
        }
    }
}
