use crate::helpers::{by, publishes, settle, turn_off, turn_on, until_called};
use crate::toy::{id, signed_in, World, DESK, ME, PERSON};
use nessa_sync::broken::Fault;
use nessa_sync::publishing::application::{
    Ask, Cause, PackingProblem, PublisherStore, Shelf, StoreProblem, WhoIsIn, Why,
};
use nessa_sync::publishing::domain::Phase;
use std::time::Duration;

const EIGHT_DAYS: Duration = Duration::from_secs(8 * 24 * 60 * 60);

#[tokio::test]
async fn every_change_is_recorded_with_its_cause() {
    let world = World::new();
    world.source.write(PERSON, "a", "x");
    let publisher = publishes(&world).await;
    assert_eq!(turn_off(&publisher, "off").await, Ok(Phase::Stopping));
    settle(&publisher).await;
    assert_eq!((world.phase().await, world.shelf.held()), (Phase::Off, 0));
    let expected = [
        (Cause::Asked, Some(by())),
        (Cause::ShelfAnswered, None),
        (Cause::Asked, Some(by())),
        (Cause::ShelfAnswered, None),
    ];
    let events = world.store.events().into_iter();
    let recorded: Vec<_> = events.map(|one| (one.cause, one.by)).collect();
    assert_eq!(recorded, expected);
}

#[tokio::test]
async fn the_same_request_gets_the_same_answer_and_a_reused_id_is_refused() {
    let world = World::new();
    let publisher = publishes(&world).await;
    let recorded = world.causes().len();
    assert_eq!(turn_on(&publisher, "ask-on").await, Ok(Phase::On));
    assert_eq!(world.causes().len(), recorded);
    let reused = turn_off(&publisher, "ask-on").await;
    assert_eq!(reused, Err(Why::RequestReused));
    assert_eq!(world.phase().await, Phase::On);
}

#[tokio::test]
async fn a_refusal_says_why_and_is_recorded_with_who_asked() {
    let world = World::new();
    let publisher = world.publisher();
    let locked = PackingProblem::NotNow("no_key");
    world.packing.answer_with(Some(locked));
    let refused = turn_on(&publisher, "r1").await;
    assert_eq!(refused, Err(Why::Host("no_key")));
    world.packing.answer_with(None);
    world.source.faults.break_next(1, Fault::Refuse);
    assert_eq!(turn_on(&publisher, "r1").await, Err(Why::Storage));
    world.accounts.set(WhoIsIn::Nobody);
    assert_eq!(turn_off(&publisher, "r1").await, Err(Why::SignIn));
    let recorded: Vec<_> = world
        .store
        .events()
        .into_iter()
        .map(|one| (one.account, one.cause, one.by, one.asked))
        .collect();
    let person = Some(by());
    let expected = [
        (
            Some(id(ME)),
            Cause::Refused(Why::Host("no_key")),
            person.clone(),
            Some(Ask::TurnOn),
        ),
        (
            Some(id(ME)),
            Cause::Refused(Why::Storage),
            person.clone(),
            Some(Ask::TurnOn),
        ),
        (
            None,
            Cause::Refused(Why::SignIn),
            person,
            Some(Ask::TurnOff),
        ),
    ];
    assert_eq!(recorded, expected);
    assert_eq!(world.phase().await, Phase::Off);
}

#[tokio::test]
async fn a_change_that_cannot_be_recorded_is_not_made() {
    let world = World::new();
    let publisher = world.publisher();
    world.store.faults.break_all(Fault::Refuse);
    assert_eq!(turn_on(&publisher, "on").await, Err(Why::Storage));
    world.store.faults.heal();
    assert_eq!((world.causes().len(), world.phase().await), (0, Phase::Off));
}

#[tokio::test(start_paused = true)]
async fn turning_off_drops_the_work_in_hand() {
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
    turn_off(&publisher, "off").await.unwrap();
    working.await.unwrap();
    settle(&publisher).await;
    assert_eq!(world.shelf.held(), 0);
}

#[tokio::test(start_paused = true)]
async fn turning_off_is_acted_on_when_its_answer_is_lost() {
    for fault in [Fault::LoseAnswer, Fault::HangAfter] {
        let world = World::new();
        world.source.write(PERSON, "a", "x");
        let publisher = publishes(&world).await;
        let running = crate::helpers::runs(&publisher);
        crate::helpers::a_moment().await;
        world.store.faults.break_call(2, fault);
        let asked = turn_off(&publisher, "off");
        let asked = tokio::time::timeout(Duration::from_secs(1), asked).await;
        assert!(!matches!(asked, Ok(Ok(_))));
        tokio::time::sleep(Duration::from_secs(5)).await;
        assert_eq!(world.shelf.held(), 0, "{fault:?}");
        running.abort();
    }
}

#[tokio::test]
async fn turning_on_again_while_stopping_stops_first() {
    let world = World::new();
    world.source.write(PERSON, "a", "x");
    let publisher = publishes(&world).await;
    turn_off(&publisher, "off").await.unwrap();
    assert_eq!(turn_on(&publisher, "again").await, Ok(Phase::Starting));
    assert_eq!(world.shelf.held(), 0);
    settle(&publisher).await;
    assert_eq!(world.says("a"), Some(1));
}

#[tokio::test]
async fn a_start_too_old_to_repeat_is_learned_from_the_shelf() {
    for stopped_elsewhere in [true, false] {
        let world = World::new();
        let publisher = world.publisher();
        turn_on(&publisher, "on").await.unwrap();
        world.shelf.faults.break_all(Fault::LoseAnswer);
        publisher.work().await;
        world.shelf.faults.heal();
        if stopped_elsewhere {
            let desk = signed_in(ME, DESK);
            world.shelf.stop(&desk, 1, &id("elsewhere")).await.unwrap();
        }
        world.clock.advance(Duration::from_secs(8 * 24 * 60 * 60));
        world.shelf.forget_requests();
        settle(&publisher).await;
        assert_eq!(world.shelf.is_open(DESK), !stopped_elsewhere);
        let phase = if stopped_elsewhere {
            Phase::Off
        } else {
            Phase::On
        };
        assert_eq!(world.phase().await, phase);
    }
}

#[tokio::test]
async fn a_start_that_fails_is_recorded_once() {
    let world = World::new();
    let publisher = world.publisher();
    turn_on(&publisher, "on").await.unwrap();
    world.shelf.faults.break_all(Fault::Refuse);
    for _ in 0..3 {
        publisher.work().await;
    }
    world.shelf.faults.heal();
    settle(&publisher).await;
    let causes = [
        Cause::Asked,
        Cause::Refused(Why::Shelf),
        Cause::ShelfAnswered,
    ];
    assert_eq!(world.causes(), causes.map(|cause| ("-".into(), cause)));
}

/// Two publishers over one store: only one change is made from each version.
#[tokio::test]
async fn a_change_made_from_an_older_standing_is_refused() {
    let world = World::new();
    let publisher = publishes(&world).await;
    let old = publisher.standing(&id(ME)).await.unwrap();
    turn_off(&publisher, "off").await.unwrap();
    let late = nessa_sync::publishing::application::Changed {
        before: old.version,
        to: old,
        record: None,
        at_ms: 1,
    };
    let keep = nessa_sync::publishing::application::Facts::Keep;
    let refused = world.store.change_standing(late, keep).await;
    assert_eq!(refused, Err(StoreProblem::Moved));
}

#[tokio::test]
async fn turning_on_again_after_a_week_offline_is_kept() {
    let world = World::new();
    world.source.write(PERSON, "a", "x");
    let publisher = world.publisher();
    turn_on(&publisher, "ask-on").await.unwrap();
    world.shelf.faults.break_all(Fault::Refuse);
    publisher.work().await;
    world.clock.advance(EIGHT_DAYS);
    world.shelf.faults.heal();
    let answer = turn_on(&publisher, "ask-on-again").await.unwrap();
    assert!(matches!(answer, Phase::Starting | Phase::On), "{answer:?}");
    settle(&publisher).await;
    assert_eq!((world.phase().await, world.says("a")), (Phase::On, Some(1)));
}
