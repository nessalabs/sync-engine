use crate::helpers::{bytes, publishes, settle, Publisher, SEVEN_HOURS};
use crate::toy::{place, signed_in, Key, World, DESK, LAPTOP, ME, PERSON};
use nessa_sync::broken::{Fault, EVERY_FAULT};
use nessa_sync::publishing::application::{Place, WhoIsIn, Why};
use nessa_sync::publishing::domain::Trouble;
use std::sync::Arc;
use std::time::Duration;

const STUCK: Duration = Duration::from_secs(60 * 60);

async fn desk() -> (World, Arc<Publisher>) {
    let desk = World::new();
    desk.source.write(PERSON, "a", "three parts.");
    desk.source.write(PERSON, "a", "second");
    let publisher = publishes(&desk).await;
    (desk, publisher)
}

fn a() -> Place {
    place(DESK, "a")
}

impl World {
    fn sealed_with(&self) -> u32 {
        self.shelf.entry_at(DESK, "a").unwrap().entry.key.version
    }
}

#[tokio::test]
async fn another_device_seals_the_entries_again() {
    let (desk, publisher) = desk().await;
    let other = desk.beside(LAPTOP).publisher();
    let entries = other.entries().await.unwrap();
    let Key { name, version } = entries[0].summary.entry.key.clone();
    assert_eq!((entries.len(), &entries[0].place, version), (1, &a(), 1));
    let from = desk.shelf.entry_at(DESK, "a").unwrap().entry.key;
    let to = desk.packing.new_version(&name);
    for _ in 0..2 {
        assert_eq!(other.reseal(&a(), &from, &to).await, Ok(()));
        assert_eq!((desk.sealed_with(), desk.revision("a")), (2, Some(2)));
    }
    assert_eq!(desk.version("a", 0), b"three parts.");
    assert_eq!(desk.version("a", 1), b"second");
    desk.clock.advance(SEVEN_HOURS);
    settle(&publisher).await;
    assert_eq!(desk.revision("a"), Some(2), "it still says the same");
    desk.source.write(PERSON, "a", "third");
    settle(&publisher).await;
    assert_eq!(desk.version("a", 2), b"third");
}

#[tokio::test]
async fn with_the_same_key_it_is_only_signed_again() {
    let (desk, publisher) = desk().await;
    let key = desk.shelf.entry_at(DESK, "a").unwrap().entry.key;
    desk.packing.replace_account_key();
    let sent = desk.shelf.parts_sent();
    assert_eq!(publisher.reseal(&a(), &key, &key).await, Ok(()));
    assert_eq!(
        publisher.entries().await.unwrap()[0]
            .summary
            .entry
            .signed_by,
        1
    );
    assert_eq!(desk.shelf.parts_sent(), sent);
}

#[tokio::test]
async fn it_never_brings_a_removed_entry_back_or_touches_another_accounts() {
    let (desk, publisher) = desk().await;
    let from = desk.shelf.entry_at(DESK, "a").unwrap().entry.key;
    let to = desk.packing.new_version(&from.name);
    desk.source.delete("a");
    settle(&publisher).await;
    assert_eq!(publisher.reseal(&a(), &from, &to).await, Ok(()));
    assert_eq!(desk.shelf.held(), 0);
    let theirs = Place {
        account: crate::toy::id("somebody-else"),
        ..a()
    };
    let refused = publisher.reseal(&theirs, &from, &to).await;
    assert_eq!(refused, Err(Why::OtherAccount));
    desk.accounts.set(WhoIsIn::Nobody);
    assert_eq!(publisher.entries().await.err(), Some(Why::SignIn));
}

#[tokio::test]
async fn an_older_or_changed_entry_is_never_signed_as_the_newest() {
    let (desk, publisher) = desk().await;
    let backup = desk.shelf.backup();
    desk.source.write(PERSON, "a", "third");
    settle(&publisher).await;
    desk.shelf.restore(backup);
    let key = desk.shelf.entry_at(DESK, "a").unwrap().entry.key;
    let refused = publisher.reseal(&a(), &key, &key).await;
    assert_eq!(refused, Err(Why::Untrusted));

    let (desk, publisher) = self::desk().await;
    let mut entry = desk.shelf.entry_at(DESK, "a").unwrap();
    entry.entry.contents.change = 9;
    desk.shelf.put_back(DESK, "a", entry);
    let refused = publisher.reseal(&a(), &key, &key).await;
    assert_eq!(refused, Err(Why::Untrusted));
    assert_eq!(desk.revision("a"), Some(1));
}

#[tokio::test]
async fn a_full_shelf_can_still_be_sealed_again() {
    let (desk, publisher) = desk().await;
    desk.shelf.allow(Some(0));
    let from = desk.shelf.entry_at(DESK, "a").unwrap().entry.key;
    let to = desk.packing.new_version(&from.name);
    assert_eq!(publisher.reseal(&a(), &from, &to).await, Ok(()));
    assert_eq!(desk.sealed_with(), 2);
}

#[tokio::test(start_paused = true)]
async fn sealing_again_can_break_anywhere_and_be_repeated() {
    for fault in EVERY_FAULT {
        for on_store in [false, true] {
            for nth in 0.. {
                let (desk, publisher) = desk().await;
                let from = desk.shelf.entry_at(DESK, "a").unwrap().entry.key;
                let to = desk.packing.new_version(&from.name);
                let faults = if on_store {
                    &desk.store.faults
                } else {
                    &desk.shelf.faults
                };
                faults.break_call(nth, fault);
                for _ in 0..3 {
                    let there = a();
                    let again = publisher.reseal(&there, &from, &to);
                    if tokio::time::timeout(STUCK, again).await == Ok(Ok(())) {
                        break;
                    }
                }
                let reached = faults.calls() > nth;
                faults.heal();
                faults.late_calls_arrive();
                assert_eq!(desk.sealed_with(), 2, "{fault:?} at {nth}");
                assert_eq!(desk.version("a", 1), b"second", "{fault:?} at {nth}");
                desk.source.write(PERSON, "a", "third");
                settle(&publisher).await;
                assert_eq!(desk.version("a", 2), b"third", "{fault:?} at {nth}");
                if !reached {
                    assert!(nth >= 2);
                    break;
                }
            }
        }
    }
}

#[tokio::test]
async fn an_entry_nobody_can_open_is_sent_again_from_its_item() {
    let (desk, publisher) = desk().await;
    let lost = desk.shelf.entry_at(DESK, "a").unwrap().entry.key;
    let to = desk.packing.new_version(&lost.name);
    let laptop = desk.beside(LAPTOP);
    assert_eq!(laptop.publisher().send_again(&a(), &to).await, Ok(false));
    desk.source.write(PERSON, "a", "third");
    assert_eq!(publisher.send_again(&a(), &to).await, Ok(true));
    let sent = desk.shelf.parts_sent();
    assert_eq!(publisher.send_again(&a(), &to).await, Ok(true));
    settle(&publisher).await;
    assert_eq!((desk.shelf.parts_sent(), desk.sealed_with()), (sent, 2));
    assert_eq!(desk.version("a", 2), b"third");
    assert!(desk.is_done("a").await);

    let another = desk.packing.new_version("another");
    assert_eq!(publisher.send_again(&a(), &another).await, Ok(false));
    desk.source.delete("a");
    assert_eq!(publisher.send_again(&a(), &to).await, Ok(false));
    settle(&publisher).await;
    assert_eq!(publisher.send_again(&a(), &to).await, Ok(false));
    assert_eq!(desk.shelf.held(), 0);
}

#[tokio::test]
async fn one_that_does_not_fit_when_sent_again_rests() {
    let (desk, publisher) = desk().await;
    let lost = desk.shelf.entry_at(DESK, "a").unwrap().entry.key;
    let to = desk.packing.new_version(&lost.name);
    desk.shelf.allow(Some(0));
    desk.source.write(PERSON, "a", bytes(8, 60));
    assert_eq!(publisher.send_again(&a(), &to).await, Ok(false));
    let trouble = desk.item("a").await.fact.trouble;
    assert_eq!(trouble, Some(Trouble::Full { change: 3 }));
    assert_eq!(desk.sealed_with(), 1);
}

#[tokio::test(start_paused = true)]
async fn sending_again_can_break_anywhere_and_be_repeated() {
    for fault in EVERY_FAULT {
        for nth in 0.. {
            let (desk, publisher) = desk().await;
            let lost = desk.shelf.entry_at(DESK, "a").unwrap().entry.key;
            let to = desk.packing.new_version(&lost.name);
            desk.shelf.faults.break_call(nth, fault);
            for _ in 0..3 {
                let there = a();
                let again = publisher.send_again(&there, &to);
                if tokio::time::timeout(STUCK, again).await == Ok(Ok(true)) {
                    break;
                }
            }
            let reached = desk.shelf.faults.calls() > nth;
            desk.shelf.faults.heal();
            desk.shelf.faults.late_calls_arrive();
            settle(&publisher).await;
            assert_eq!(desk.sealed_with(), 2, "{fault:?} at {nth}");
            assert_eq!(desk.version("a", 1), b"second", "{fault:?} at {nth}");
            if !reached {
                assert!(nth > 2);
                break;
            }
        }
    }
}

#[tokio::test(start_paused = true)]
async fn sealing_many_again_ends_when_signing_out() {
    let (desk, publisher) = desk().await;
    let from = desk.shelf.entry_at(DESK, "a").unwrap().entry.key;
    let to = desk.packing.new_version(&from.name);
    desk.shelf.faults.break_next(1, Fault::HangBefore);
    let sealing = tokio::spawn({
        let publisher = publisher.clone();
        async move {
            let first = publisher.reseal(&a(), &from, &to).await;
            (first, publisher.reseal(&a(), &from, &to).await)
        }
    });
    crate::helpers::a_moment().await;
    publisher.leave(&signed_in(ME, DESK), None).await;
    let ended = Err(Why::SignIn);
    assert_eq!(sealing.await.unwrap(), (ended, ended));
    assert_eq!(desk.shelf.held(), 0);
}

#[tokio::test(start_paused = true)]
async fn a_list_of_entries_ends_when_somebody_else_signs_in() {
    for leaves in [true, false] {
        let (desk, publisher) = desk().await;
        desk.shelf.faults.break_next(1, Fault::HangBefore);
        let listing = tokio::spawn({
            let publisher = publisher.clone();
            async move { publisher.entries().await.map(|entries| entries.len()) }
        });
        crate::helpers::a_moment().await;
        if leaves {
            publisher.leave(&signed_in(ME, DESK), None).await;
        } else {
            desk.signs_in(&publisher, Some(signed_in("somebody-else", DESK)));
        }
        let ended = tokio::time::timeout(STUCK, listing).await;
        assert!(ended.expect("it ended").unwrap().is_err());
    }
}
