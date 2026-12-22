//! A merge simple enough to read, for tests. Its changes are lines of text.

use crate::shared_log::application::{Inspected, Merge, MergeProblem, Merged};
use crate::shared_log::domain::{Growth, TextEdit, WriterId};
use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write;

const HEADER: &str = "plain";
const LONGEST_LINE: usize = 72;

type LetterId = (u32, u32);

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct Letter {
    id: LetterId,
    stamp: u32,
    after: Option<LetterId>,
    letter: char,
}

#[derive(Default)]
struct Change {
    letters: Vec<Letter>,
    deleted: Vec<LetterId>,
}

/// Makes documents with one text and no name for it: a [`TextEdit`] may name it
/// anything. It is slow, and keeps every letter that was deleted.
#[derive(Clone, Copy, Debug, Default)]
pub struct PlainMerge;

impl Merge for PlainMerge {
    type Doc = PlainDoc;

    fn open(&self, writer: WriterId) -> Result<PlainDoc, MergeProblem> {
        Ok(PlainDoc {
            writer: writer.get(),
            letters: Vec::new(),
            deleted: BTreeSet::new(),
            next: BTreeMap::new(),
            stamp: 0,
        })
    }
}

/// A document of [`PlainMerge`].
#[derive(Debug)]
pub struct PlainDoc {
    writer: u32,
    letters: Vec<Letter>,
    deleted: BTreeSet<LetterId>,
    next: BTreeMap<u32, u32>,
    stamp: u32,
}

impl PlainDoc {
    /// The text.
    pub fn text(&self) -> String {
        self.shown().map(|letter| letter.letter).collect()
    }

    fn reached(&self, writer: u32) -> u32 {
        self.next.get(&writer).copied().unwrap_or_default()
    }

    fn check(&self, change: &Change) -> Result<BTreeMap<u32, u32>, MergeProblem> {
        let mut next = self.next.clone();
        for letter in &change.letters {
            let reached = next.entry(letter.id.0).or_default();
            if letter.id.1 > *reached {
                return Err(MergeProblem::MissingChanges);
            }
            *reached = (*reached).max(letter.id.1 + 1);
            if letter.after.is_some_and(|id| !is_in(&next, id)) {
                return Err(MergeProblem::MissingChanges);
            }
        }
        if change.deleted.iter().any(|id| !is_in(&next, *id)) {
            return Err(MergeProblem::MissingChanges);
        }
        Ok(next)
    }

    fn place(&mut self, letter: Letter) {
        let mut at = match letter.after {
            None => 0,
            Some(id) => self
                .letters
                .iter()
                .position(|other| other.id == id)
                .map_or(self.letters.len(), |at| at + 1),
        };
        while self
            .letters
            .get(at)
            .is_some_and(|other| (other.stamp, other.id.0) > (letter.stamp, letter.id.0))
        {
            at += 1;
        }
        self.letters.insert(at, letter);
        self.stamp = self.stamp.max(letter.stamp);
        self.next.insert(letter.id.0, letter.id.1 + 1);
    }

    fn take(&mut self, change: Change) -> Option<Vec<u8>> {
        let mut fresh = Change::default();
        for letter in change.letters {
            if letter.id.1 >= self.reached(letter.id.0) {
                self.place(letter);
                fresh.letters.push(letter);
            }
        }
        for id in change.deleted {
            if self.deleted.insert(id) {
                fresh.deleted.push(id);
            }
        }
        (!fresh.letters.is_empty() || !fresh.deleted.is_empty()).then(|| encode(&fresh))
    }

    fn shown(&self) -> impl Iterator<Item = &Letter> {
        self.letters
            .iter()
            .filter(|letter| !self.deleted.contains(&letter.id))
    }
}

impl Merged for PlainDoc {
    type Edit = TextEdit;

    fn content_bytes(&self) -> usize {
        self.shown().map(|letter| letter.letter.len_utf8()).sum()
    }

    fn state(&self) -> Vec<u8> {
        let mut state = String::from(HEADER);
        for (writer, next) in &self.next {
            let _written = write!(state, "\n{writer} {next}");
        }
        state.into_bytes()
    }

    fn lacking(&self, have: Option<&[u8]>) -> Result<Vec<u8>, MergeProblem> {
        let have = have.map(decode_state).transpose()?.unwrap_or_default();
        let mut letters: Vec<Letter> = self
            .letters
            .iter()
            .filter(|letter| letter.id.1 >= have.get(&letter.id.0).copied().unwrap_or_default())
            .copied()
            .collect();
        letters.sort_by_key(|letter| (letter.stamp, letter.id));
        Ok(encode(&Change {
            letters,
            deleted: self.deleted.iter().copied().collect(),
        }))
    }

    fn missing_in(&self, other: &Self) -> Result<Option<Vec<u8>>, MergeProblem> {
        let mut change = decode(&self.lacking(Some(&other.state()))?)?;
        change.deleted.retain(|id| !other.deleted.contains(id));
        let is_same = change.letters.is_empty() && change.deleted.is_empty();
        Ok((!is_same).then(|| encode(&change)))
    }

    fn inspect(&self, bytes: &[u8]) -> Result<Inspected, MergeProblem> {
        let change = decode(bytes)?;
        self.check(&change)?;
        let fresh = change
            .letters
            .iter()
            .filter(|letter| letter.id.1 >= self.reached(letter.id.0));
        let writers: BTreeSet<u32> = fresh.clone().map(|letter| letter.id.0).collect();
        Ok(Inspected {
            writers: writers.into_iter().map(WriterId::new).collect(),
            adds: Growth {
                content: fresh.map(|letter| letter.letter.len_utf8()).sum(),
                state: bytes.len(),
            },
        })
    }

    fn merge(&mut self, change: &[u8]) -> Result<Option<Vec<u8>>, MergeProblem> {
        let change = decode(change)?;
        self.check(&change)?;
        Ok(self.take(change))
    }

    fn edit(&mut self, edits: &[TextEdit]) -> Result<Option<Vec<u8>>, MergeProblem> {
        let mut text = self.text();
        for edit in edits {
            edit.apply(&mut text).ok_or(MergeProblem::Malformed)?;
        }
        let mut all = Change::default();
        for edit in edits {
            let mut at = 0;
            let mut before = None;
            let mut deleted = Vec::new();
            for letter in self.shown() {
                if at < edit.at {
                    before = Some(letter.id);
                } else if at < edit.at + edit.delete {
                    deleted.push(letter.id);
                } else {
                    break;
                }
                at += letter.letter.len_utf8();
            }
            for id in deleted {
                self.deleted.insert(id);
                all.deleted.push(id);
            }
            for letter in edit.insert.chars() {
                let letter = Letter {
                    id: (self.writer, self.reached(self.writer)),
                    stamp: self.stamp + 1,
                    after: before,
                    letter,
                };
                self.place(letter);
                all.letters.push(letter);
                before = Some(letter.id);
            }
        }
        Ok((!all.letters.is_empty() || !all.deleted.is_empty()).then(|| encode(&all)))
    }

    fn size_of(edits: &[TextEdit]) -> Growth {
        let content: usize = edits.iter().map(|edit| edit.insert.len()).sum();
        let deleted = edits.iter().map(|edit| edit.delete);
        let deleted = deleted.fold(0, usize::saturating_add);
        Growth {
            content,
            state: content.saturating_add(deleted).saturating_mul(LONGEST_LINE),
        }
    }

    fn same_content(&self, other: &Self) -> bool {
        self.text() == other.text()
    }
}

fn is_in(next: &BTreeMap<u32, u32>, (writer, clock): LetterId) -> bool {
    next.get(&writer).is_some_and(|reached| clock < *reached)
}

fn encode(change: &Change) -> Vec<u8> {
    let mut text = String::from(HEADER);
    for letter in &change.letters {
        let Letter { id, stamp, .. } = letter;
        let code = u32::from(letter.letter);
        let _written = write!(text, "\n+ {} {} {stamp} {code}", id.0, id.1);
        if let Some(after) = letter.after {
            let _written = write!(text, " {} {}", after.0, after.1);
        }
    }
    for id in &change.deleted {
        let _written = write!(text, "\n- {} {}", id.0, id.1);
    }
    text.into_bytes()
}

fn lines(bytes: &[u8]) -> Result<impl Iterator<Item = &str>, MergeProblem> {
    let text = std::str::from_utf8(bytes).map_err(|_| MergeProblem::Malformed)?;
    let mut lines = text.split('\n');
    if lines.next() != Some(HEADER) {
        return Err(MergeProblem::Malformed);
    }
    Ok(lines)
}

fn numbers(line: &str) -> Result<Vec<u32>, MergeProblem> {
    line.split(' ')
        .map(|number| number.parse().map_err(|_| MergeProblem::Malformed))
        .collect()
}

fn decode_state(bytes: &[u8]) -> Result<BTreeMap<u32, u32>, MergeProblem> {
    lines(bytes)?
        .map(|line| match numbers(line)?.as_slice() {
            [writer, next] => Ok((*writer, *next)),
            _ => Err(MergeProblem::Malformed),
        })
        .collect()
}

fn decode(bytes: &[u8]) -> Result<Change, MergeProblem> {
    let mut change = Change::default();
    for line in lines(bytes)? {
        let (kind, rest) = line.split_once(' ').ok_or(MergeProblem::Malformed)?;
        let numbers = numbers(rest)?;
        match (kind, numbers.as_slice()) {
            ("+", [writer, clock, stamp, code, after @ ..])
                if *clock < u32::MAX && matches!(after, [] | [_, _]) =>
            {
                change.letters.push(Letter {
                    id: (*writer, *clock),
                    stamp: *stamp,
                    after: after.first().copied().zip(after.get(1).copied()),
                    letter: char::from_u32(*code).ok_or(MergeProblem::Malformed)?,
                });
            }
            ("-", [writer, clock]) => change.deleted.push((*writer, *clock)),
            ("*", _) => return Err(MergeProblem::OtherContent),
            _ => return Err(MergeProblem::Malformed),
        }
    }
    Ok(change)
}
