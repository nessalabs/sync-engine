use crate::world::{edit, yjs, TestDoc, TestMerge, BODY};
use nessa_sync::shared_log::application::{Merge, MergeProblem, Merged};
use nessa_sync::shared_log::domain::{TextEdit, WriterId};
use nessa_sync::shared_log::infrastructure::{PlainMerge, YrsMerge};
use yrs::{Doc, Map, ReadTxn, StateVector, Text, Transact};

fn writer(number: u32) -> WriterId {
    WriterId::new(number)
}

fn a_merge_does_what_a_merge_must(merge: &impl TestMerge) {
    let mut a = merge.open(writer(1)).unwrap();
    let mut b = merge.open(writer(2)).unwrap();
    let first = a.edit(&[edit(0, 0, "a\u{1F600}c")]).unwrap().unwrap();
    let seen = b.inspect(&first).unwrap();
    assert_eq!((seen.writers, seen.adds.content), (vec![writer(1)], 6));
    assert!(!a.same_content(&b));
    assert!(b.merge(&first).unwrap().is_some());
    assert!(a.same_content(&b));
    assert_eq!(a.content_bytes(), 6);
    assert_eq!(b.merge(&first).unwrap(), None);
    assert_eq!(b.inspect(&first).unwrap().writers, []);
    assert_eq!(b.edit(&[]).unwrap(), None);
    assert_eq!(b.edit(&[edit(1, 0, "")]).unwrap(), None);

    let from_a = a.edit(&[edit(5, 1, "")]).unwrap().unwrap();
    let from_b = b.edit(&[edit(1, 0, "\u{e9}")]).unwrap().unwrap();
    let more = b.edit(&[edit(3, 0, "f")]).unwrap().unwrap();
    assert_eq!(a.merge(&more), Err(MergeProblem::MissingChanges));
    a.merge(&from_b).unwrap();
    a.merge(&more).unwrap();
    b.merge(&from_a).unwrap();
    assert_eq!(a.body(), "a\u{e9}f\u{1F600}");
    assert_eq!(b.body(), a.body());

    let mut late = merge.open(writer(3)).unwrap();
    late.merge(&first).unwrap();
    let missing = a.lacking(Some(&late.state())).unwrap();
    assert!(!late.inspect(&missing).unwrap().writers.contains(&writer(1)));
    late.merge(&missing).unwrap();
    assert_eq!(late.body(), a.body());
    assert_eq!(late.merge(&a.lacking(None).unwrap()).unwrap(), None);
    let to_late = a.missing_in(&late).unwrap();
    assert_eq!((to_late, late.missing_in(&a)), (None, Ok(None)));
    let mut behind = merge.open(writer(4)).unwrap();
    behind.merge(&first).unwrap();
    let cut = a.edit(&[edit(0, 1, "")]).unwrap().unwrap();
    late.merge(&a.missing_in(&late).unwrap().unwrap()).unwrap();
    assert_eq!(a.missing_in(&late), Ok(None), "a deletion alone is missed");
    assert!(late.merge(&cut).unwrap().is_none());
    behind
        .merge(&a.missing_in(&behind).unwrap().unwrap())
        .unwrap();
    assert_eq!(behind.body(), a.body());
    assert_eq!(behind.missing_in(&a), Ok(None));
    a.edit(&[edit(0, 0, "a")]).unwrap();
    late.merge(&a.missing_in(&late).unwrap().unwrap()).unwrap();
    for wrong in [&[0x80, 0x80, 0x80, 0x80, 0x01][..], b"\xff"] {
        assert_eq!(a.lacking(Some(wrong)), Err(MergeProblem::Malformed));
    }
    assert_eq!(a.merge(b"\xff"), Err(MergeProblem::Malformed));
    assert_eq!(a.body(), "a\u{e9}f\u{1F600}");
}

#[test]
fn both_merges_do_what_a_merge_must() {
    a_merge_does_what_a_merge_must(&PlainMerge);
    a_merge_does_what_a_merge_must(&yjs());
}

fn what_is_missing_stays_small(merge: &impl TestMerge) {
    let mut log = merge.open(writer(1)).unwrap();
    let mut room = merge.open(writer(2)).unwrap();
    log.edit(&[edit(0, 0, "ab")]).unwrap();
    let mut largest = [0, 0];
    for round in 0..200 {
        log.edit(&[edit(1, 0, "x")]).unwrap();
        log.edit(&[edit(0, 1, ""), edit(1, 0, "y")]).unwrap();
        let missing = log.missing_in(&room).unwrap().unwrap();
        room.merge(&missing).unwrap();
        assert!(room.same_content(&log));
        largest[round / 100] = largest[round / 100].max(missing.len());
    }
    let whole = log.lacking(Some(&room.state())).unwrap().len();
    assert!(largest[1] <= largest[0] + 24, "{largest:?}");
    assert!(largest[1] * 5 < whole, "{largest:?} {whole}");
}

#[test]
fn what_is_missing_does_not_grow_with_what_was_deleted() {
    what_is_missing_stays_small(&PlainMerge);
    what_is_missing_stays_small(&yjs());
}

fn growth_is_never_guessed_too_small(merge: &impl TestMerge) {
    let mut doc = merge.open(writer(4_000_000_000)).unwrap();
    let mut server = merge.open(writer(1)).unwrap();
    let edits = [
        vec![edit(0, 0, "abcdefghij")],
        vec![edit(10, 0, "\u{1F600}"), edit(0, 1, "")],
        (0..4).map(|at| edit(at, 1, "")).collect(),
        (0..4).map(|at| edit(at * 3, 0, "\u{e9}")).collect(),
    ];
    for edits in edits {
        grows_no_more_than_guessed(&mut doc, &mut server, &edits);
    }
}

fn grows_no_more_than_guessed(
    doc: &mut impl TestDoc,
    server: &mut impl TestDoc,
    edits: &[TextEdit],
) {
    let before = weigh(doc);
    let most = size_of(doc, edits);
    let change = doc.edit(edits).unwrap().unwrap();
    let after = weigh(doc);
    assert!(after.0 <= before.0 + most.0, "{edits:?}");
    assert!(after.1 <= before.1 + most.1, "{edits:?}");
    let seen = server.inspect(&change).unwrap().adds;
    let before = weigh(server);
    server.merge(&change).unwrap();
    let after = weigh(server);
    assert!(after.0 <= before.0 + seen.content, "{edits:?}");
    assert!(after.1 <= before.1 + seen.state, "{edits:?}");
}

/// Each letter is another writer's, so a deletion has a range for each.
fn a_deletion_of_many_writers_is_not_guessed_too_small(merge: &impl TestMerge) {
    for (each, cut) in [(1, 100), (3, 1), (3, 40), (3, 300)] {
        let mut doc = merge.open(writer(4_000_000_000)).unwrap();
        for more in 0..100 {
            let mut one = merge.open(writer(4_100_000_000 + more)).unwrap();
            one.merge(&doc.lacking(None).unwrap()).unwrap();
            let at = one.body().len() / 2;
            let typed = one.edit(&[edit(at, 0, &"x".repeat(each))]).unwrap();
            doc.merge(&typed.unwrap()).unwrap();
        }
        let mut server = merge.open(writer(1)).unwrap();
        server.merge(&doc.lacking(None).unwrap()).unwrap();
        while !doc.body().is_empty() {
            let cut = cut.min(doc.body().len());
            let at = (doc.body().len() - cut) / 2;
            grows_no_more_than_guessed(&mut doc, &mut server, &[edit(at, cut, "")]);
        }
    }
}

#[test]
fn a_long_name_of_a_text_is_not_forgotten_in_the_guess() {
    let name = "n".repeat(1_024);
    let merge = YrsMerge::new([name.as_str()]);
    let mut doc = merge.open(writer(4_000_000_000)).unwrap();
    let before = weigh(&doc);
    let first = TextEdit {
        text: name,
        ..edit(0, 0, "a")
    };
    let most = size_of(&doc, std::slice::from_ref(&first));
    let change = doc.edit(&[first]).unwrap().unwrap();
    assert!(weigh(&doc).1 <= before.1 + most.1);
    let mut server = merge.open(writer(1)).unwrap();
    let seen = server.inspect(&change).unwrap().adds;
    let before = weigh(&server);
    server.merge(&change).unwrap();
    assert!(weigh(&server).1 <= before.1 + seen.state);
}

fn weigh(doc: &impl Merged) -> (usize, usize) {
    (doc.content_bytes(), doc.lacking(None).unwrap().len())
}

fn size_of<D: Merged<Edit = TextEdit>>(_: &D, edits: &[TextEdit]) -> (usize, usize) {
    let growth = D::size_of(edits);
    (growth.content, growth.state)
}

#[test]
fn neither_merge_guesses_growth_too_small() {
    growth_is_never_guessed_too_small(&PlainMerge);
    growth_is_never_guessed_too_small(&yjs());
    a_deletion_of_many_writers_is_not_guessed_too_small(&PlainMerge);
    a_deletion_of_many_writers_is_not_guessed_too_small(&yjs());
}

fn unhex(text: &str) -> Vec<u8> {
    let pairs = (0..text.len()).step_by(2);
    let byte = |at| u8::from_str_radix(&text[at..at + 2], 16).unwrap();
    pairs.map(byte).collect()
}

/// Each line is one run of `fixtures/yjs-edits.mjs`: changes as Yjs made them, the
/// text they make after `=`, and after `+` all of them in one.
#[test]
fn changes_that_yjs_made_are_read_alike() {
    let yjs = YrsMerge::new(["markdown"]);
    let runs = include_str!("fixtures/yjs-edits.txt").lines();
    for (run, line) in runs.enumerate() {
        let mut one_by_one = yjs.open(writer(1)).unwrap();
        let mut at_once = yjs.open(writer(2)).unwrap();
        let mut text = String::new();
        for part in line.split(' ') {
            if let Some(expected) = part.strip_prefix('=') {
                text = String::from_utf8(unhex(expected)).unwrap();
            } else if let Some(whole) = part.strip_prefix('+') {
                at_once.merge(&unhex(whole)).unwrap();
            } else {
                one_by_one.merge(&unhex(part)).unwrap();
            }
        }
        assert!(!text.is_empty() || run > 0);
        let mut copy = yjs.open(writer(3)).unwrap();
        copy.merge(&one_by_one.lacking(None).unwrap()).unwrap();
        for doc in [&one_by_one, &at_once, &copy] {
            assert_eq!(doc.text("markdown").as_ref(), Some(&text), "run {run}");
        }
    }
}

#[test]
fn deleted_words_are_not_in_a_saved_copy() {
    let mut doc = yjs().open(writer(1)).unwrap();
    let typed = doc.edit(&[edit(0, 0, "keep secret keep")]).unwrap();
    doc.edit(&[edit(4, 7, "")]).unwrap();
    let holds = |bytes: &[u8]| bytes.windows(6).any(|part| part == b"secret");
    assert!(holds(&typed.unwrap()));
    let copy = doc.lacking(None).unwrap();
    assert!(!holds(&copy));
    let mut server = yjs().open(writer(2)).unwrap();
    server.merge(&copy).unwrap();
    assert_eq!(server.body(), "keep keep");
}

#[test]
fn only_plain_text_under_the_fixed_names_is_let_in() {
    let everything = |doc: &Doc| {
        let all = StateVector::default();
        doc.transact().encode_state_as_update_v1(&all)
    };
    let elsewhere = Doc::with_client_id(3);
    let text = elsewhere.get_or_insert_text("elsewhere");
    text.insert(&mut elsewhere.transact_mut(), 0, "hidden");
    let styled = Doc::with_client_id(3);
    let text = styled.get_or_insert_text(BODY);
    let bold = [("bold".into(), true.into())].into();
    text.insert_with_attributes(&mut styled.transact_mut(), 0, "bold", bold);
    let keyed = Doc::with_client_id(3);
    let map = keyed.get_or_insert_map(BODY);
    map.insert(&mut keyed.transact_mut(), "key", "value");
    let embedded = Doc::with_client_id(3);
    let text = embedded.get_or_insert_text(BODY);
    text.insert_embed(&mut embedded.transact_mut(), 0, 7);
    for wrong in [elsewhere, styled, keyed, embedded] {
        let mut doc = yjs().open(writer(1)).unwrap();
        let refused = doc.merge(&everything(&wrong));
        assert_eq!(refused, Err(MergeProblem::OtherContent));
        assert_eq!(doc.lacking(None).unwrap(), [0, 0]);
    }
}

#[test]
fn a_document_can_have_several_texts() {
    let merge = YrsMerge::new(["html", "css"]);
    let mut a = merge.open(writer(1)).unwrap();
    let on = |text: &str, insert: &str| TextEdit {
        text: text.into(),
        ..edit(0, 0, insert)
    };
    let change = a.edit(&[on("css", "p{}"), on("html", "<p>")]).unwrap();
    let mut b = merge.open(writer(2)).unwrap();
    b.merge(&change.unwrap()).unwrap();
    assert_eq!(b.text("html").as_deref(), Some("<p>"));
    assert_eq!(b.text("css").as_deref(), Some("p{}"));
    assert_eq!((b.text("js"), b.content_bytes()), (None, 6));
    assert!(a.same_content(&b));
    b.edit(&[on("css", " ")]).unwrap();
    assert!(!a.same_content(&b));
    assert_eq!(a.edit(&[on("js", "x")]), Err(MergeProblem::Malformed));
}

/// The second change rests on no letter of the first, only on its author's count.
#[test]
fn a_change_after_a_missing_one_is_refused() {
    let merge = YrsMerge::new(["html", "css"]);
    let mut a = merge.open(writer(1)).unwrap();
    let on = |text: &str| TextEdit {
        text: text.into(),
        ..edit(0, 0, "x")
    };
    let first = a.edit(&[on("html")]).unwrap().unwrap();
    let second = a.edit(&[on("css")]).unwrap().unwrap();
    let mut b = merge.open(writer(2)).unwrap();
    assert_eq!(b.merge(&second), Err(MergeProblem::MissingChanges));
    b.merge(&first).unwrap();
    b.merge(&second).unwrap();
    assert!(a.same_content(&b));
}

/// Changes one byte at a time, and cuts the change at every place.
#[test]
fn no_bytes_break_yjs() {
    let mut window = yjs().open(writer(7)).unwrap();
    let first = window.edit(&[edit(0, 0, "hello \u{1F600}")]);
    let first = first.unwrap().unwrap();
    let second = window.edit(&[edit(3, 0, "\u{e9}"), edit(0, 1, "")]);
    let second = second.unwrap().unwrap();
    for change in [&first, &second] {
        let server = || {
            let mut server = yjs().open(writer(1)).unwrap();
            if std::ptr::eq(change, &second) {
                server.merge(&first).unwrap();
            }
            server
        };
        for at in 0..change.len() {
            for byte in 0..=u8::MAX {
                let mut bent = change.clone();
                bent[at] = byte;
                let mut server = server();
                let before = server.body();
                match server.merge(&bent) {
                    Ok(_) => {
                        server.lacking(None).unwrap();
                    }
                    Err(refusal) => {
                        assert_ne!(refusal, MergeProblem::Broken, "{at} {byte}");
                        assert_eq!(server.body(), before);
                    }
                }
            }
            assert!(server().merge(&change[..at]).is_err());
        }
    }
}
