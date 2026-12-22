use super::ports::Host;
use crate::shared_log::domain::{Ended, Pieces, WriterId};
use std::collections::{BTreeMap, VecDeque};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use tokio::sync::{mpsc, watch};

/// What a connection is told, in order.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Event<Author> {
    /// A change was saved.
    Changed {
        /// Its place in the log.
        place: u64,
        /// Its bytes, for the merge.
        change: Arc<[u8]>,
        /// Who made it.
        by: Option<Author>,
    },
    /// Somebody is here, moved, or left.
    Presence {
        /// Under which number.
        writer: WriterId,
        /// Who.
        by: Author,
        /// Whether they are still here.
        here: bool,
        /// What they show of themselves.
        data: Option<Vec<u8>>,
    },
    /// The connection is over. Nothing follows.
    Ended(Ended),
}

/// Somebody elsewhere whom a connection shows.
pub(super) struct Outsider<Author> {
    pub(super) author: Author,
    pub(super) data: Vec<u8>,
}

pub(super) struct Connection<H: Host> {
    pub(super) caller: H::Caller,
    pub(super) person: H::Person,
    pub(super) author: H::Author,
    pub(super) writer: WriterId,
    pub(super) can_write: bool,
    pub(super) is_shown: bool,
    pub(super) presence: Option<Vec<u8>>,
    pub(super) shows: BTreeMap<WriterId, Outsider<H::Author>>,
    pub(super) pieces: Pieces,
    pub(super) out: Out<H::Author>,
}

impl<H: Host> Connection<H> {
    pub(super) fn here(&self) -> Event<H::Author> {
        self.presence_event(true, self.presence.clone())
    }

    /// Everybody the others see through this connection.
    pub(super) fn everybody_here(&self) -> impl Iterator<Item = Event<H::Author>> + '_ {
        let outside = self.shows.iter().map(|(writer, one)| Event::Presence {
            writer: *writer,
            by: one.author.clone(),
            here: true,
            data: Some(one.data.clone()),
        });
        self.is_shown
            .then(|| self.here())
            .into_iter()
            .chain(outside)
    }

    pub(super) fn gone(&self) -> Event<H::Author> {
        self.presence_event(false, None)
    }

    fn presence_event(&self, here: bool, data: Option<Vec<u8>>) -> Event<H::Author> {
        Event::Presence {
            writer: self.writer,
            by: self.author.clone(),
            here,
            data,
        }
    }
}

/// Who came, moved and left, one after the other. It counts as one event that waits,
/// so that many people who come or go at once don't leave a reader behind. `None` once
/// it was read.
type People<Author> = Arc<Mutex<Option<Vec<Event<Author>>>>>;

fn lock<Author>(people: &People<Author>) -> MutexGuard<'_, Option<Vec<Event<Author>>>> {
    people.lock().unwrap_or_else(PoisonError::into_inner)
}

#[derive(Debug)]
enum Waiting<Author> {
    One(Event<Author>),
    People(People<Author>),
}

pub(super) struct Out<Author> {
    events: mpsc::Sender<Waiting<Author>>,
    /// The people at the end of what waits, while nothing else came after them.
    last: Option<People<Author>>,
    ended: watch::Sender<Option<Ended>>,
    most: usize,
}

impl<Author> Out<Author> {
    /// `first` is told before anything else and doesn't count as waiting.
    pub(super) fn open(most: usize, first: VecDeque<Event<Author>>) -> (Self, Events<Author>) {
        let most = most.max(1);
        let (sender, receiver) = mpsc::channel(most);
        let (ended, end) = watch::channel(None);
        let out = Self {
            events: sender,
            last: None,
            ended,
            most,
        };
        let events = Events {
            first,
            events: receiver,
            end: WhenEnded(end),
            is_told: false,
        };
        (out, events)
    }

    /// False when it is too far behind.
    pub(super) fn send(&mut self, event: Event<Author>) -> bool {
        let Event::Presence { .. } = event else {
            self.last = None;
            return self.events.try_send(Waiting::One(event)).is_ok();
        };
        let Some(event) = self.join_last(event) else {
            return true;
        };
        let people = Arc::new(Mutex::new(Some(vec![event])));
        self.last = Some(people.clone());
        self.events.try_send(Waiting::People(people)).is_ok()
    }

    /// Puts it with the people who wait at the end, or gives it back when there are
    /// none, or already as many as events may wait. What somebody shows takes the place
    /// of what they showed before.
    fn join_last(&self, event: Event<Author>) -> Option<Event<Author>> {
        let Some(last) = &self.last else {
            return Some(event);
        };
        let mut last = lock(last);
        let Some(people) = last.as_mut() else {
            return Some(event);
        };
        if let Event::Presence {
            writer, here: true, ..
        } = &event
        {
            let same = people.iter_mut().rev().find(
                |one| matches!(one, Event::Presence { writer: other, .. } if other == writer),
            );
            if let Some(same @ Event::Presence { here: true, .. }) = same {
                *same = event;
                return None;
            }
        }
        if people.len() >= self.most {
            return Some(event);
        }
        people.push(event);
        None
    }

    /// For what somebody shows of themselves. It is skipped when much is waiting: the
    /// next one says it better. Who comes and goes is sent, since nothing says it again.
    pub(super) fn show(&mut self, event: Event<Author>) {
        if self.events.capacity() > self.most / 2 {
            let _ = self.send(event);
        }
    }

    pub(super) fn is_closed(&self) -> bool {
        self.events.is_closed()
    }

    pub(super) fn end(self, why: Ended) {
        self.ended.send_replace(Some(why));
    }
}

/// What one connection is told. Dropping it leaves.
#[derive(Debug)]
pub struct Events<Author> {
    first: VecDeque<Event<Author>>,
    events: mpsc::Receiver<Waiting<Author>>,
    end: WhenEnded,
    is_told: bool,
}

/// Tells when a connection is over, also while nobody reads its events.
#[derive(Clone, Debug)]
pub struct WhenEnded(watch::Receiver<Option<Ended>>);

impl WhenEnded {
    /// Why it is over, if it is.
    pub fn ended(&self) -> Option<Ended> {
        let is_dropped = self.0.has_changed().is_err();
        let why = *self.0.borrow();
        why.or(is_dropped.then_some(Ended::Reload))
    }

    /// Returns once it is over.
    pub async fn wait(&mut self) {
        let _ = self.0.wait_for(Option::is_some).await;
    }
}

impl<Author> Events<Author> {
    /// Tells when it is over, apart from the events.
    pub fn end(&self) -> WhenEnded {
        self.end.clone()
    }

    /// The next event. After the end nothing that was still waiting is told, since a
    /// part of it would leave a gap. `None` after [`Event::Ended`].
    pub async fn next(&mut self) -> Option<Event<Author>> {
        if self.is_told {
            return None;
        }
        while self.end.ended().is_none() {
            if let Some(event) = self.first.pop_front() {
                return Some(event);
            }
            match self.events.recv().await {
                Some(Waiting::One(event)) => self.first.push_back(event),
                Some(Waiting::People(people)) => {
                    self.first.extend(lock(&people).take().unwrap_or_default());
                }
                None => break,
            }
        }
        self.is_told = true;
        Some(Event::Ended(self.end.ended().unwrap_or(Ended::Reload)))
    }
}
