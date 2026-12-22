use crate::helpers::{a_moment, bytes, leaves, publishes, settle, until_called, Publisher};
use crate::toy::{id, signed_in, SignedIn, Toy, ToyPacking, World, DESK, LAPTOP, ME, PERSON};
use nessa_sync::broken::{Broken, Fault, EVERY_FAULT};
use nessa_sync::publishing::application::{
    OnShelf, Packing, PackingProblem, ReadProblem, ReadSettings, ShelfProblem, WhoIsIn, Why,
};
use std::sync::Arc;
use std::time::Duration;

type Reader = nessa_sync::publishing::application::ShelfReader<Toy, ToyPacking>;

const LONG: u8 = 19;

/// The desk publishes three notes. The first has a long version and a short one.
async fn desk() -> (World, Arc<Publisher>) {
    let desk = World::new();
    desk.source.write(PERSON, "a", bytes(1, LONG));
    desk.source.write(PERSON, "a", "short");
    desk.source.write(PERSON, "b", "of b");
    desk.source.write(PERSON, "c", "of c");
    let publisher = publishes(&desk).await;
    (desk, publisher)
}

async fn read(reader: &Reader, item: &str, version: usize) -> Result<Vec<u8>, ReadProblem> {
    let mut all = Vec::new();
    loop {
        let offset = all.len() as u64;
        let more = reader.read(&id(DESK), &id(item), &version, offset).await?;
        if more.is_empty() {
            return Ok(all);
        }
        all.extend(more);
    }
}

async fn first(reader: &Reader, item: &str, version: usize) -> Result<Vec<u8>, ReadProblem> {
    reader.read(&id(DESK), &id(item), &version, 0).await
}

/// The items and changes on every page, and what can't be read.
async fn list(reader: &Reader) -> Result<(Vec<(String, u64)>, Vec<String>), ReadProblem> {
    let (mut rows, mut unreadable) = (Vec::new(), Vec::new());
    let mut after = None;
    loop {
        let page = reader.list(&id(DESK), after.as_deref()).await?;
        let of = |id: &nessa_sync::publishing::domain::Id| id.as_str().to_owned();
        rows.extend(page.rows.iter().map(|one| (of(&one.0.place.item), one.1)));
        unreadable.extend(page.unreadable.iter().map(of));
        after = page.next;
        if after.is_none() {
            return Ok((rows, unreadable));
        }
    }
}

#[tokio::test]
async fn another_device_lists_and_reads_what_is_published() {
    let (desk, _publisher) = desk().await;
    let laptop = desk.beside(LAPTOP);
    let reader = laptop.reader();
    let devices = reader.devices(None).await.unwrap();
    assert_eq!((devices.items.len(), devices.next), (1, None));
    assert_eq!(devices.items[0].device, id(DESK));
    assert_eq!(devices.items[0].entries, 3);
    let own = desk.reader().devices(None).await.unwrap();
    assert!(own.items.is_empty(), "a device doesn't list itself");
    let first_page = reader.list(&id(DESK), None).await.unwrap();
    assert_eq!(first_page.rows.len(), 2);
    assert!(first_page.next.is_some());
    let (rows, unreadable) = list(&reader).await.unwrap();
    let names: Vec<_> = rows.iter().map(|one| one.0.as_str()).collect();
    assert_eq!((names, unreadable.len()), (vec!["a", "b", "c"], 0));
    assert_eq!(read(&reader, "a", 0).await.unwrap(), bytes(1, LONG));
    assert_eq!(read(&reader, "a", 1).await.unwrap(), b"short");
    assert_eq!(read(&reader, "b", 0).await.unwrap(), b"of b");
}

#[tokio::test]
async fn any_range_of_a_file_is_read() {
    let (desk, _publisher) = desk().await;
    let laptop = desk.beside(LAPTOP);
    let whole = bytes(1, LONG);
    for most_bytes in 1..=usize::from(LONG) + 1 {
        let reader = laptop.reader_with(ReadSettings {
            most_bytes,
            ..ReadSettings::default()
        });
        for offset in 0..=usize::from(LONG) {
            let piece = reader.read(&id(DESK), &id("a"), &0, offset as u64).await;
            let end = whole.len().min(offset + most_bytes);
            assert_eq!(piece.unwrap(), whole[offset..end], "{offset} {most_bytes}");
        }
    }
    let reader = laptop.reader();
    for offset in [u64::from(LONG) + 1, u64::MAX] {
        let past = reader.read(&id(DESK), &id("a"), &0, offset).await;
        assert_eq!(past, Err(ReadProblem::PastTheEnd));
    }
}

#[tokio::test]
async fn what_is_missing_has_its_own_answer() {
    let (desk, publisher) = desk().await;
    let laptop = desk.beside(LAPTOP);
    let reader = laptop.reader();
    assert_eq!(first(&reader, "a", 2).await, Err(ReadProblem::NoFile));
    assert_eq!(first(&reader, "d", 0).await, Err(ReadProblem::NoEntry));
    let nobody = reader.list(&id("nobody"), None).await;
    assert_eq!(nobody.err(), Some(ReadProblem::NoDevice));
    for item in ["a", "b", "c"] {
        desk.source.delete(item);
    }
    settle(&publisher).await;
    assert_eq!(list(&reader).await.unwrap(), (vec![], vec![]));
    leaves(&publisher).await;
    assert_eq!(list(&reader).await, Err(ReadProblem::NoDevice));
    laptop.accounts.set(WhoIsIn::Nobody);
    let signed_out = Err(ReadProblem::Not(Why::SignIn));
    assert_eq!(list(&reader).await, signed_out);
    laptop.accounts.set(WhoIsIn::CantTell(Why::Host("locked")));
    let locked = Err(ReadProblem::Not(Why::Host("locked")));
    assert_eq!(list(&reader).await, locked);
}

#[tokio::test]
async fn an_entry_that_was_changed_is_not_shown_and_the_others_are() {
    let (desk, _publisher) = desk().await;
    let whole = desk.shelf.entry_at(DESK, "a").unwrap();
    let another = desk.shelf.entry_at(DESK, "b").unwrap();
    let mut wrong = vec![another];
    for change in 0..4 {
        let mut one = whole.clone();
        match change {
            0 => one.revision += 1,
            1 => one.entry.parts.truncate(1),
            2 => one.entry.contents.change += 1,
            _ => one.entry.signed_by += 1,
        }
        wrong.push(one);
    }
    for one in wrong {
        desk.shelf.put_back(DESK, "a", one);
        let laptop = desk.beside(LAPTOP);
        let reader = laptop.reader();
        assert_eq!(first(&reader, "a", 1).await, Err(ReadProblem::Unreadable));
        let (rows, unreadable) = list(&reader).await.unwrap();
        assert_eq!((rows.len(), unreadable), (2, vec!["a".to_owned()]));
        desk.shelf.put_back(DESK, "a", whole.clone());
        assert_eq!(first(&reader, "a", 1).await.unwrap(), b"short");
        let (rows, _) = list(&reader).await.unwrap();
        assert_eq!(rows.len(), 3, "what was refused isn't remembered");
    }
    desk.shelf.change_part(DESK, "a", 0);
    let reader = desk.beside(LAPTOP).reader();
    assert_eq!(first(&reader, "a", 0).await, Err(ReadProblem::Unreadable));
}

#[tokio::test]
async fn an_entry_older_than_one_seen_is_not_shown() {
    let (desk, publisher) = desk().await;
    let backup = desk.shelf.backup();
    desk.source.write(PERSON, "a", "newest");
    settle(&publisher).await;
    let laptop = desk.beside(LAPTOP);
    assert_eq!(first(&laptop.reader(), "a", 2).await.unwrap(), b"newest");
    desk.shelf.restore(backup);
    let reader = laptop.reader();
    assert_eq!(first(&reader, "a", 1).await, Err(ReadProblem::Unreadable));
    assert_eq!(list(&reader).await.unwrap().1, ["a"]);
}

#[tokio::test]
async fn a_list_from_another_device_or_account_is_refused() {
    let (desk, _publisher) = desk().await;
    let laptop = desk.beside(LAPTOP);
    let reader = laptop.reader();
    for (account, device) in [(ME, "tower"), ("another", DESK)] {
        desk.shelf.list_as(Some(signed_in(account, device)));
        let shelf = ReadProblem::Not(Why::Shelf);
        assert_eq!(list(&reader).await, Err(shelf));
    }
}

#[tokio::test]
async fn a_file_reads_the_same_while_its_entry_is_replaced() {
    let (desk, publisher) = desk().await;
    let laptop = desk.beside(LAPTOP);
    let reader = laptop.reader();
    let mut all = first(&reader, "a", 0).await.unwrap();
    desk.source.write(PERSON, "a", "newest");
    settle(&publisher).await;
    while all.len() < usize::from(LONG) {
        let offset = all.len() as u64;
        let more = reader.read(&id(DESK), &id("a"), &0, offset).await;
        all.extend(more.unwrap());
    }
    assert_eq!(all, bytes(1, LONG));
    let new = first(&reader, "a", 2).await.unwrap();
    assert_eq!(new, b"newest", "it isn't in the entry that is held");
}

#[tokio::test]
async fn a_read_goes_on_when_the_entry_is_sealed_again() {
    let (desk, publisher) = desk().await;
    let laptop = desk.beside(LAPTOP);
    let reader = laptop.reader();
    first(&reader, "a", 0).await.unwrap();
    let from = desk.shelf.entry_at(DESK, "a").unwrap().entry.key;
    let to = desk.packing.new_version(&from.name);
    let place = crate::toy::place(DESK, "a");
    publisher.reseal(&place, &from, &to).await.unwrap();
    let rest = reader.read(&id(DESK), &id("a"), &0, 12).await;
    assert_eq!(rest.unwrap(), bytes(1, LONG)[12..18], "the held parts went");
}

fn calls(world: &World) -> [usize; 2] {
    [world.shelf.faults.calls(), world.packing.faults.calls()]
}

#[tokio::test]
async fn an_entry_and_its_key_are_asked_for_once() {
    let (desk, _publisher) = desk().await;
    let laptop = desk.beside(LAPTOP);
    let reader = laptop.reader();
    let before = calls(&laptop);
    assert_eq!(read(&reader, "a", 0).await.unwrap(), bytes(1, LONG));
    let after = calls(&laptop);
    assert_eq!(after[0] - before[0], 1 + 5, "the entry and its parts");
    assert_eq!(after[1] - before[1], 1, "its key");
    list(&reader).await.unwrap();
    assert_eq!(calls(&laptop)[1] - after[1], 2, "the keys of the others");
    let shelf_calls = || laptop.shelf.faults.calls();
    for (wait, back, asks) in [(9_999, 0, 0), (1, 0, 1), (0, 5, 1), (0, 0, 0)] {
        laptop.clock.advance(Duration::from_millis(wait));
        laptop.clock.step_back(Duration::from_millis(back));
        let before = shelf_calls();
        let last = reader.read(&id(DESK), &id("a"), &0, 18).await;
        assert_eq!(last.unwrap().len(), 1);
        assert_eq!(shelf_calls() - before, asks, "after {wait}, back {back}");
    }
}

#[tokio::test]
async fn only_so_many_keys_are_held() {
    let (desk, _publisher) = desk().await;
    let laptop = desk.beside(LAPTOP);
    for (most_keys, asks) in [(0, 6), (2, 6), (3, 3)] {
        let reader = laptop.reader_with(ReadSettings {
            most_keys,
            ..ReadSettings::default()
        });
        let before = calls(&laptop)[1];
        for _ in 0..2 {
            assert_eq!(list(&reader).await.unwrap().0.len(), 3);
        }
        assert_eq!(calls(&laptop)[1] - before, asks, "{most_keys}");
        for _ in 0..3 {
            laptop.clock.advance(ReadSettings::default().entry_lasts);
            first(&reader, "a", 0).await.unwrap();
        }
        let before = calls(&laptop)[1];
        list(&reader).await.unwrap();
        let is_held = most_keys == 3;
        assert_eq!(calls(&laptop)[1] == before, is_held, "a key is held once");
    }
}

#[tokio::test]
async fn a_read_under_way_puts_nothing_back_after_forgetting() {
    let (desk, _publisher) = desk().await;
    let laptop = desk.beside(LAPTOP);
    for nth in 0..3 {
        let reader = Arc::new(laptop.reader());
        let faults = [&laptop.shelf.faults, &laptop.packing.faults][usize::from(nth == 1)];
        let nth_there = nth.min(1) * usize::from(nth != 1);
        faults.break_call(nth_there, Fault::Wait);
        let reading = tokio::spawn({
            let reader = reader.clone();
            async move { first(&reader, "b", 0).await }
        });
        until_called(faults, nth_there).await;
        reader.forget();
        faults.go_on();
        assert_eq!(reading.await.unwrap().unwrap(), b"of b");
        for asks in [[2, 1], [0, 0]] {
            let before = calls(&laptop);
            first(&reader, "b", 0).await.unwrap();
            let after = calls(&laptop);
            let made = [after[0] - before[0], after[1] - before[1]];
            assert_eq!(made, asks, "forgotten in call {nth}");
        }
    }
}

#[tokio::test]
async fn forgetting_also_counts_while_a_read_begins() {
    let (desk, _publisher) = desk().await;
    let laptop = desk.beside(LAPTOP);
    let reader = Arc::new(laptop.reader());
    laptop.accounts.faults.break_call(0, Fault::Wait);
    let reading = tokio::spawn({
        let reader = reader.clone();
        async move { first(&reader, "b", 0).await }
    });
    until_called(&laptop.accounts.faults, 0).await;
    reader.forget();
    laptop.accounts.faults.go_on();
    assert_eq!(reading.await.unwrap().unwrap(), b"of b");
    let before = calls(&laptop);
    first(&reader, "b", 0).await.unwrap();
    assert_eq!(calls(&laptop), [before[0] + 2, before[1] + 1]);
}

fn again(sign_in: u64, vault: u64) -> WhoIsIn<SignedIn> {
    WhoIsIn::SignedIn(SignedIn {
        sign_in,
        vault,
        ..signed_in(ME, LAPTOP)
    })
}

/// What a device can turn into while it reads, and what the read answers then.
fn turns() -> [(WhoIsIn<SignedIn>, Why); 6] {
    let locked = Why::Host("vault_locked");
    [
        (WhoIsIn::Nobody, Why::SignIn),
        (WhoIsIn::CantTell(locked), locked),
        (WhoIsIn::SignedIn(signed_in("another", LAPTOP)), Why::SignIn),
        (WhoIsIn::SignedIn(signed_in(ME, "tower")), Why::SignIn),
        (again(1, 0), Why::SignIn),
        (again(0, 1), locked),
    ]
}

#[tokio::test]
async fn nothing_is_shown_once_the_session_changed() {
    for (now, why) in turns() {
        for what in ["devices", "list", "read"] {
            let (desk, _publisher) = desk().await;
            let laptop = desk.beside(LAPTOP);
            let reader = Arc::new(laptop.reader());
            desk.shelf.faults.break_call(0, Fault::Wait);
            let asking = tokio::spawn({
                let reader = reader.clone();
                async move {
                    match what {
                        "devices" => reader.devices(None).await.err(),
                        "list" => reader.list(&id(DESK), None).await.err(),
                        _ => first(&reader, "a", 0).await.err(),
                    }
                }
            });
            until_called(&desk.shelf.faults, 0).await;
            laptop.accounts.set(now.clone());
            desk.shelf.faults.go_on();
            let answer = asking.await.unwrap();
            assert_eq!(answer, Some(ReadProblem::Not(why)), "{what} {now:?}");
        }
    }
}

#[tokio::test]
async fn nothing_from_an_earlier_session_is_used_again() {
    for now in [again(1, 0), again(0, 1)] {
        let (desk, _publisher) = desk().await;
        let laptop = desk.beside(LAPTOP);
        let reader = Arc::new(laptop.reader());
        first(&reader, "b", 0).await.unwrap();
        laptop.shelf.faults.break_call(0, Fault::Wait);
        let late = tokio::spawn({
            let reader = reader.clone();
            async move { first(&reader, "c", 0).await }
        });
        until_called(&laptop.shelf.faults, 0).await;
        laptop.accounts.set(now);
        let before = calls(&laptop);
        first(&reader, "b", 0).await.unwrap();
        let after = calls(&laptop);
        assert_eq!([after[0] - before[0], after[1] - before[1]], [2, 1]);
        laptop.shelf.faults.go_on();
        assert!(late.await.unwrap().is_err());
        let before = calls(&laptop);
        first(&reader, "c", 0).await.unwrap();
        let after = calls(&laptop);
        let made = [after[0] - before[0], after[1] - before[1]];
        assert_eq!(made, [2, 1], "the late read left nothing");
    }
}

#[tokio::test]
async fn a_key_that_cannot_be_opened_now_is_no_fault_of_the_entry() {
    let (desk, _publisher) = desk().await;
    let laptop = desk.beside(LAPTOP);
    let reader = laptop.reader();
    for (problem, answer) in [
        (
            PackingProblem::NotNow("locked"),
            ReadProblem::Not(Why::Host("locked")),
        ),
        (PackingProblem::SignedOut, ReadProblem::Not(Why::SignIn)),
        (
            PackingProblem::SlowDown(Duration::from_secs(1)),
            ReadProblem::Not(Why::Shelf),
        ),
    ] {
        laptop.packing.answer_with(Some(problem));
        assert_eq!(first(&reader, "a", 0).await, Err(answer));
        assert_eq!(list(&reader).await, Err(answer));
    }
    laptop
        .packing
        .answer_with(Some(PackingProblem::Refused("not_mine")));
    assert_eq!(first(&reader, "a", 0).await, Err(ReadProblem::Unreadable));
    assert_eq!(list(&reader).await.unwrap().1.len(), 3);
    laptop.packing.answer_with(Some(PackingProblem::Changed));
    let changed = ReadProblem::Not(Why::Changed);
    assert_eq!(first(&reader, "a", 0).await, Err(changed));
}

#[tokio::test]
async fn what_the_shelf_refuses_has_its_answer() {
    let (desk, _publisher) = desk().await;
    let laptop = desk.beside(LAPTOP);
    let reader = laptop.reader();
    let not = ReadProblem::Not;
    let wait = Duration::from_secs(1);
    for (problem, of_a_list, of_a_file) in [
        (ShelfProblem::Unreachable, not(Why::Shelf), not(Why::Shelf)),
        (
            ShelfProblem::SlowDown(wait),
            not(Why::Shelf),
            not(Why::Shelf),
        ),
        (ShelfProblem::SignedOut, not(Why::SignIn), not(Why::SignIn)),
        (
            ShelfProblem::Changed,
            ReadProblem::ListMoved,
            not(Why::Changed),
        ),
        (
            ShelfProblem::NotThere,
            not(Why::Shelf),
            ReadProblem::NoEntry,
        ),
    ] {
        laptop.shelf.answer_with(Some(problem));
        assert_eq!(reader.devices(None).await, Err(of_a_list), "{problem:?}");
        assert_eq!(list(&reader).await, Err(of_a_list), "{problem:?}");
        let file = first(&reader, "a", 0).await;
        assert_eq!(file, Err(of_a_file), "{problem:?}");
    }
}

#[tokio::test]
async fn a_file_whose_size_does_not_fit_its_parts_is_not_shown() {
    let (desk, _publisher) = desk().await;
    let there = desk.shelf.entry_at(DESK, "b").unwrap();
    let place = crate::toy::place(DESK, "b");
    let (key, parts) = (&there.entry.key, &there.entry.parts);
    for (bytes, is_shown) in [(3, false), (4, true), (5, false), (40, false)] {
        let mut contents = there.entry.contents.clone();
        contents.versions[0].1 = bytes;
        let sealed = desk.packing.seal_entry(key, &place, 1, &contents, parts);
        let entry = OnShelf {
            revision: 1,
            entry: sealed.await.unwrap(),
        };
        desk.shelf.put_back(DESK, "b", entry);
        let shown = read(&desk.beside(LAPTOP).reader(), "b", 0).await;
        if is_shown {
            assert_eq!(shown.unwrap(), b"of b");
        } else {
            assert_eq!(shown, Err(ReadProblem::Unreadable), "{bytes}");
        }
    }
}

#[tokio::test(start_paused = true)]
async fn every_call_can_break_and_what_is_shown_is_right() {
    let long = bytes(1, LONG);
    for fault in EVERY_FAULT {
        for side in 0..4 {
            for nth in 0.. {
                let (desk, _publisher) = desk().await;
                let laptop = desk.beside(LAPTOP);
                let reader = laptop.reader();
                let faults: &Broken = match side {
                    0 => &laptop.shelf.faults,
                    1 => &laptop.packing.faults,
                    2 => &laptop.store.faults,
                    _ => &laptop.accounts.faults,
                };
                faults.break_call(nth, fault);
                let at = format!("{fault:?} at {nth} of side {side}");
                let hour = Duration::from_secs(3600);
                let is_now = |problem| matches!(problem, ReadProblem::Not(_));
                let mut failed = 0;
                match tokio::time::timeout(hour, reader.devices(None)).await {
                    Ok(Ok(devices)) => assert_eq!(devices.items.len(), 1, "{at}"),
                    Ok(Err(problem)) => failed += usize::from(is_now(problem)),
                    Err(_) => failed += 1,
                }
                match tokio::time::timeout(hour, list(&reader)).await {
                    Ok(Ok((rows, unreadable))) => {
                        assert_eq!((rows.len(), unreadable.len()), (3, 0), "{at}");
                    }
                    Ok(Err(problem)) => failed += usize::from(is_now(problem)),
                    Err(_) => failed += 1,
                }
                match tokio::time::timeout(hour, read(&reader, "a", 0)).await {
                    Ok(Ok(all)) => assert_eq!(all, long, "{at}"),
                    Ok(Err(problem)) => failed += usize::from(is_now(problem)),
                    Err(_) => failed += 1,
                }
                let reached = faults.calls() > nth;
                assert_eq!(failed, usize::from(reached), "{at}");
                faults.heal();
                faults.late_calls_arrive();
                a_moment().await;
                assert_eq!(read(&reader, "a", 0).await.unwrap(), long, "{at}");
                assert_eq!(list(&reader).await.unwrap().0.len(), 3, "{at}");
                if !reached {
                    assert!(nth >= 3, "{at}");
                    break;
                }
            }
        }
    }
}
