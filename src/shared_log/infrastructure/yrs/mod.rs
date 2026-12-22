//! Yjs documents, merged by Yrs.

mod scan;

use crate::shared_log::application::{Inspected, Merge, MergeProblem, Merged};
use crate::shared_log::domain::{Growth, TextEdit, WriterId};
use ::yrs::block::ClientID;
use ::yrs::updates::decoder::Decode;
use ::yrs::updates::encoder::Encode;
use ::yrs::{
    Doc, GetString, OffsetKind, Options, ReadTxn, StateVector, Text, TextRef, Transact,
    TransactionMut, Update,
};
use scan::{scan, scan_state};
use std::panic::{catch_unwind, AssertUnwindSafe};

/// How an update begins that brings no items: it counts their writers first.
const NO_ITEMS: &[u8] = &[0];
const MOST_STATE_PER_CHANGE_BYTE: usize = 16;
/// The new item and up to two that it splits, a deleted range, and the writer. The first
/// item in a text holds its name too.
const MOST_STATE_PER_EDIT: usize = 160;
/// Every letter may be another writer's, and each is a range of its own then.
const MOST_STATE_PER_DELETED_BYTE: usize = 20;

/// Makes Yjs documents that hold plain texts under fixed names, and nothing else. A
/// change to anything else is refused, since the others would never see it.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct YrsMerge {
    texts: Vec<String>,
}

impl YrsMerge {
    /// The names of the texts a document has.
    pub fn new(texts: impl IntoIterator<Item = impl Into<String>>) -> Self {
        Self {
            texts: texts.into_iter().map(Into::into).collect(),
        }
    }
}

impl Merge for YrsMerge {
    type Doc = YrsDoc;

    fn open(&self, writer: WriterId) -> Result<YrsDoc, MergeProblem> {
        let doc = Doc::with_options(Options {
            client_id: ClientID::new(u64::from(writer.get())),
            offset_kind: OffsetKind::Utf16,
            ..Options::default()
        });
        let texts = self.texts.iter();
        let texts = texts.map(|name| (name.clone(), doc.get_or_insert_text(name.as_str())));
        Ok(YrsDoc {
            texts: texts.collect(),
            doc,
        })
    }
}

/// A document of [`YrsMerge`].
#[derive(Debug)]
pub struct YrsDoc {
    doc: Doc,
    texts: Vec<(String, TextRef)>,
}

struct Step<'a> {
    text: &'a TextRef,
    at: u32,
    delete: u32,
    insert: &'a str,
}

impl YrsDoc {
    /// One of its texts. `None` when it has none with this name.
    pub fn text(&self, name: &str) -> Option<String> {
        self.place_of(name).map(|at| self.shown(at))
    }

    fn place_of(&self, name: &str) -> Option<usize> {
        self.texts.iter().position(|one| one.0 == name)
    }

    fn shown(&self, at: usize) -> String {
        self.texts[at].1.get_string(&self.doc.transact())
    }

    fn all(&self) -> Vec<String> {
        (0..self.texts.len()).map(|at| self.shown(at)).collect()
    }

    /// Counts in UTF-16 like Yjs, and finds an edit that doesn't fit before any is done.
    fn steps<'a>(&'a self, edits: &'a [TextEdit]) -> Result<Vec<Step<'a>>, MergeProblem> {
        let mut now = self.all();
        let step = |edit: &'a TextEdit| {
            let place = self.place_of(&edit.text)?;
            let text = &mut now[place];
            let at = units(text.get(..edit.at)?)?;
            let end = edit.at.checked_add(edit.delete)?;
            let delete = units(text.get(edit.at..end)?)?;
            edit.apply(text)?;
            Some(Step {
                text: &self.texts[place].1,
                at,
                delete,
                insert: &edit.insert,
            })
        };
        let steps: Option<Vec<_>> = edits.iter().map(step).collect();
        steps.ok_or(MergeProblem::Malformed)
    }
}

impl Merged for YrsDoc {
    type Edit = TextEdit;

    fn content_bytes(&self) -> usize {
        self.all().iter().map(String::len).sum()
    }

    fn state(&self) -> Vec<u8> {
        self.doc.transact().state_vector().encode_v1()
    }

    fn lacking(&self, have: Option<&[u8]>) -> Result<Vec<u8>, MergeProblem> {
        let have = match have {
            Some(have) => {
                scan_state(have)?;
                held(|| StateVector::decode_v1(have))?.map_err(|_| MergeProblem::Malformed)?
            }
            None => StateVector::default(),
        };
        held(|| self.doc.transact().encode_state_as_update_v1(&have))
    }

    fn missing_in(&self, other: &Self) -> Result<Option<Vec<u8>>, MergeProblem> {
        held(|| {
            let theirs = other.doc.transact().snapshot();
            let txn = self.doc.transact();
            let ours = txn.snapshot();
            let mut change = txn.encode_state_as_update_v1(&theirs.state_map);
            // An update ends with every deletion of the document, whatever the state says.
            let deletions = ours.delete_set.encode_v1();
            if !change.ends_with(&deletions) {
                return Err(MergeProblem::Broken);
            }
            change.truncate(change.len() - deletions.len());
            let fresh = ours.delete_set.diff(&theirs.delete_set);
            let is_same = change == NO_ITEMS && fresh.is_empty();
            change.extend(fresh.encode_v1());
            Ok((!is_same).then_some(change))
        })?
    }

    fn inspect(&self, change: &[u8]) -> Result<Inspected, MergeProblem> {
        let state = self.doc.transact().state_vector();
        let is_allowed = |name: &str| self.place_of(name).is_some();
        let known = |client| state.get(&ClientID::new(u64::from(client)));
        let mut seen = scan(change, is_allowed, known)?;
        seen.adds.state = change.len().saturating_mul(MOST_STATE_PER_CHANGE_BYTE);
        Ok(seen)
    }

    fn merge(&mut self, change: &[u8]) -> Result<Option<Vec<u8>>, MergeProblem> {
        self.inspect(change)?;
        held(|| {
            let update = Update::decode_v1(change).map_err(|_| MergeProblem::Malformed)?;
            let mut txn = self.doc.transact_mut();
            txn.apply_update(update).map_err(|_| MergeProblem::Broken)?;
            if txn.store().pending_update().is_some() || txn.store().pending_ds().is_some() {
                return Err(MergeProblem::Broken);
            }
            Ok(added(&txn))
        })?
    }

    fn edit(&mut self, edits: &[TextEdit]) -> Result<Option<Vec<u8>>, MergeProblem> {
        let steps = self.steps(edits)?;
        held(|| {
            let mut txn = self.doc.transact_mut();
            for step in steps {
                if step.delete > 0 {
                    step.text.remove_range(&mut txn, step.at, step.delete);
                }
                if !step.insert.is_empty() {
                    step.text.insert(&mut txn, step.at, step.insert);
                }
            }
            added(&txn)
        })
    }

    fn size_of(edits: &[TextEdit]) -> Growth {
        let content: usize = edits.iter().map(|edit| edit.insert.len()).sum();
        let deleted = edits.iter().map(|edit| edit.delete);
        let deleted = deleted.fold(0, usize::saturating_add);
        let around = edits.iter().map(|edit| edit.text.len());
        let around = around.fold(0, usize::saturating_add);
        let around = around.saturating_add(edits.len().saturating_mul(MOST_STATE_PER_EDIT));
        let ranges = deleted.saturating_mul(MOST_STATE_PER_DELETED_BYTE);
        Growth {
            content,
            state: content.saturating_add(around).saturating_add(ranges),
        }
    }

    fn same_content(&self, other: &Self) -> bool {
        let names = |doc: &Self| {
            doc.texts
                .iter()
                .map(|one| one.0.clone())
                .collect::<Vec<_>>()
        };
        names(self) == names(other) && self.all() == other.all()
    }
}

fn added(txn: &TransactionMut<'_>) -> Option<Vec<u8>> {
    let changed = txn.before_state() != &txn.state_vector() || !txn.delete_set().is_empty();
    changed.then(|| txn.encode_update_v1())
}

fn units(text: &str) -> Option<u32> {
    u32::try_from(text.encode_utf16().count()).ok()
}

/// Yrs can panic. The document may be half changed then, so it is broken.
fn held<T>(step: impl FnOnce() -> T) -> Result<T, MergeProblem> {
    catch_unwind(AssertUnwindSafe(step)).map_err(|_| MergeProblem::Broken)
}
