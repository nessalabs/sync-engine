//! The decisions, over every state they can be asked about.

use crate::toy::id;
use nessa_sync::publishing::domain::{
    wait_after, Fact, Item, ItemStep, LastStart, Phase, Standing, StandingStep, There, Trouble,
    Waits, FIRST_WAIT, LONGEST_WAIT,
};
use std::collections::HashSet;
use std::time::Duration;

const CHANGES: [u64; 2] = [1, 2];

fn every_fact() -> Vec<Fact> {
    let says = [None, Some(1), Some(2)];
    let troubles = CHANGES
        .iter()
        .flat_map(|&change| [Trouble::Failed { change }, Trouble::Full { change }])
        .chain([Trouble::NotRemoved]);
    let troubles: Vec<_> = troubles.map(Some).chain([None]).collect();
    let mut all = Vec::new();
    for there in [There::No, There::Maybe, There::Leaving] {
        for says in says {
            for &trouble in &troubles {
                for again in [false, true] {
                    all.push(Fact {
                        there,
                        says,
                        trouble,
                        again,
                    });
                }
            }
        }
    }
    all
}

/// Every fact that the steps can lead to from knowing nothing.
fn reachable() -> HashSet<String> {
    let mut found: HashSet<String> = HashSet::new();
    let mut open = vec![Fact::default()];
    while let Some(fact) = open.pop() {
        if !found.insert(format!("{fact:?}")) {
            continue;
        }
        check_rules(fact);
        open.extend([
            fact.compared(true),
            fact.compared(false),
            fact.before_sending(),
        ]);
        if fact.next(None) == ItemStep::Remove {
            open.extend([
                fact.before_removing(),
                fact.before_removing().troubled(Trouble::NotRemoved),
                Fact::default(),
            ]);
        }
        for change in CHANGES {
            let sending = fact.before_sending();
            if matches!(fact.next(Some(change)), ItemStep::Send { .. }) {
                open.extend([
                    sending.sent(change),
                    sending.troubled(Trouble::Failed { change }),
                    sending.troubled(Trouble::Full { change }),
                    fact.troubled(Trouble::Failed { change }),
                ]);
            }
        }
    }
    found
}

fn check_rules(fact: Fact) {
    if fact.there == There::No {
        assert_eq!(fact.says, None, "nothing there says nothing: {fact:?}");
    }
    if fact.there == There::Leaving {
        assert_eq!(fact.says, None, "what leaves isn't trusted: {fact:?}");
    }
}

#[test]
fn nothing_is_called_published_that_may_not_be_there() {
    assert!(reachable().len() > 20);
}

#[test]
fn every_fact_leads_to_a_right_entry() {
    for fact in every_fact() {
        let gone = fact.next(None);
        assert_eq!(gone == ItemStep::Rest, fact.there == There::No, "{fact:?}");
        for change in CHANGES {
            let is_right = fact.says == Some(change);
            let tried = matches!(fact.trouble,
                Some(Trouble::Failed { change: tried } | Trouble::Full { change: tried })
                    if tried == change);
            let expected = if is_right || (tried && !fact.again) {
                ItemStep::Rest
            } else {
                ItemStep::Send {
                    trust_shelf: fact.there != There::Leaving,
                }
            };
            assert_eq!(fact.next(Some(change)), expected, "{fact:?} {change}");
            assert_eq!(fact.sent(change).next(Some(change)), ItemStep::Rest);
        }
        let begun = fact.before_sending().there;
        assert_eq!(begun == There::Leaving, fact.there == There::Leaving);
        assert_ne!(begun, There::No, "a send may make an entry: {fact:?}");
        let leaving = fact.before_removing();
        assert_eq!((leaving.there, leaving.says), (There::Leaving, None));
        assert_eq!(leaving.before_removing(), leaving, "{fact:?}");
        assert_ne!(fact.compared(true).there, There::No, "{fact:?}");
        assert_eq!(fact.compared(false).says, None, "{fact:?}");
        if fact.trouble.is_none() {
            assert!(!fact.compared(true).again);
        }
    }
}

#[test]
fn what_is_held_is_let_go_of_even_when_nothing_is_there() {
    let mut item = Item::unknown(id("a"));
    assert!(item.is_empty());
    assert_eq!(item.next(None), ItemStep::Rest);
    item.held = Some("a key's name");
    assert!(!item.is_empty());
    assert_eq!(item.next(None), ItemStep::Remove);
    assert_eq!(item.next(Some(1)), ItemStep::Send { trust_shelf: true });
}

const REMEMBERED: Duration = Duration::from_secs(60);
const OLD: u64 = 60_000;

fn next(standing: &Standing<&str>, signed_in: bool, now_ms: u64) -> StandingStep {
    standing.next(signed_in, now_ms, REMEMBERED)
}

fn starting() -> Standing<&'static str> {
    let off = Standing::off(id("me"));
    off.turned_on("owner", id("start"), 10, REMEMBERED).unwrap()
}

fn on(run: u64) -> Standing<&'static str> {
    starting().started(run)
}

#[test]
fn a_start_is_repeated_until_its_run_is_known() {
    assert_eq!(next(&starting(), true, 10), StandingStep::Start);
    assert_eq!(next(&starting(), true, 10 + OLD - 1), StandingStep::Start);
    assert_eq!(next(&starting(), true, 9), StandingStep::Start);
    assert_eq!(starting().start_request(), Some(&id("start")));
    assert_eq!(next(&on(4), true, 10), StandingStep::Follow { run: 4 });
    assert_eq!((on(4).run(), on(4).start_request()), (Some(4), None));
}

#[test]
fn a_start_the_shelf_may_have_forgotten_is_learned() {
    assert_eq!(next(&starting(), true, 10 + OLD), StandingStep::Learn);
    assert_eq!(starting().learned(Some(2)), on(2));
    assert_eq!(starting().learned(None).phase, Phase::Off);
}

#[test]
fn turning_off_while_starting_learns_the_run_before_stopping() {
    let stopping = starting().turned_off().unwrap();
    assert_eq!(next(&stopping, true, 11), StandingStep::Start);
    let known = stopping.clone().started(3);
    assert_eq!(known.phase, Phase::Stopping);
    assert_eq!(next(&known, true, 11), StandingStep::Stop);
    assert_eq!(known.stopped().phase, Phase::Off);
    assert_eq!(stopping.learned(None).phase, Phase::Off);
}

#[test]
fn another_accounts_publishing_becomes_a_stop_that_waits_for_it() {
    assert_eq!(next(&on(1), false, 0), StandingStep::BecomeOwed);
    let owed = on(1).turned_off().unwrap();
    assert_eq!(next(&owed, false, 0), StandingStep::Rest);
    assert_eq!(next(&owed, true, 0), StandingStep::Stop);
}

#[test]
fn a_refused_run_ends_here_only_when_the_shelf_has_none_open() {
    assert_eq!(on(1).refused(None, id("next"), 5).phase, Phase::Off);
    assert_eq!(on(1).refused(Some(1), id("next"), 5), on(1));
    let again = on(1).refused(Some(2), id("next"), 5);
    assert_eq!(again.phase, Phase::Starting);
    let start = LastStart::Unanswered {
        request: id("next"),
        asked_at_ms: 5,
    };
    assert_eq!(again.start, start);
    let stopping = on(1).turned_off().unwrap();
    assert_eq!(stopping.clone().refused(None, id("next"), 5), stopping);
}

#[test]
fn nothing_is_turned_on_or_off_twice() {
    let next = |from: Standing<_>, now_ms| from.turned_on("other", id("next"), now_ms, REMEMBERED);
    assert_eq!(next(on(1), 10 + OLD), None);
    assert_eq!(next(starting(), 10 + OLD - 1), None);
    assert_eq!(Standing::<&str>::off(id("me")).turned_off(), None);
    let stopping = on(1).turned_off().unwrap();
    assert_eq!(stopping.clone().turned_off(), None);
    assert_eq!(next(stopping, 10 + OLD), None);
}

#[test]
fn turning_on_again_renews_a_start_the_shelf_may_have_forgotten() {
    let next = starting().turned_on("other", id("next"), 10 + OLD, REMEMBERED);
    let next = next.unwrap();
    assert_eq!((next.phase, next.owner), (Phase::Starting, Some("other")));
    let start = LastStart::Unanswered {
        request: id("next"),
        asked_at_ms: 10 + OLD,
    };
    assert_eq!(next.start, start);
}

#[test]
fn waits_double_up_to_the_longest_and_start_over() {
    let mut waits = Waits::default();
    let mut last = Duration::ZERO;
    for failed in 0..200 {
        let wait = waits.failed();
        assert_eq!(wait, wait_after(failed));
        assert!(wait == LONGEST_WAIT || wait == FIRST_WAIT * 2u32.pow(failed));
        assert!(wait >= last && wait <= LONGEST_WAIT);
        last = wait;
    }
    assert_eq!(wait_after(u32::MAX), LONGEST_WAIT);
    waits.went_well();
    assert_eq!(waits.failed(), FIRST_WAIT);
}
