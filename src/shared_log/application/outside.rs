//! Changes that one connection brings for people elsewhere.

use super::connection::{Event, Outsider};
use super::ports::{Host, LogStore, Merged};
use super::session::{LogSession, Refusal};
use crate::shared_log::domain::WriterId;

/// Whose writer numbers a change from outside may use.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Outside<Person> {
    /// One person's change. It may only use numbers from outside. New ones become
    /// theirs, and nobody else's are allowed.
    One(Person),
    /// Changes of several people that can't be told apart: a saved copy, or what this
    /// log sent out itself. No number becomes anybody's. It may hold our own text that
    /// the log lost when it was put back to an earlier moment, so all numbers are
    /// allowed but the ones given out in this session. Nothing leaves a session before
    /// the log has it, so something new under those can't be ours.
    Several,
}

/// Somebody elsewhere, as one connection shows them.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ShownOutside<Author> {
    /// Who.
    pub author: Author,
    /// Under which number.
    pub writer: WriterId,
    /// What they show of themselves. `None` when they left.
    pub data: Option<Vec<u8>>,
}

impl<H: Host> LogSession<H> {
    /// Takes a change that this connection brings for somebody else. Access is asked for
    /// the connection, and `author` is who is saved. [`Outside`] says which numbers its
    /// new parts may be under. What the log already has doesn't count, so a copy that
    /// holds our own changes too is let in.
    ///
    /// # Errors
    /// Like [`change`](Self::change).
    pub async fn change_for(
        &mut self,
        connection: WriterId,
        outside: &Outside<H::Person>,
        author: H::Author,
        change: &[u8],
        fact: H::Fact,
    ) -> Result<Option<u64>, Refusal> {
        self.check_writer(connection).await?;
        self.check_size(change)?;
        let inspected = self.document.doc().inspect(change);
        let inspected = inspected.map_err(|problem| self.refuse(problem))?;
        let is_allowed = |writer: &WriterId| match outside {
            Outside::One(_) => writer.is_outside(),
            Outside::Several => !self.given.contains(writer),
        };
        if !inspected.writers.iter().all(is_allowed) {
            return Err(Refusal::Invalid);
        }
        let new = match outside {
            Outside::One(person) => self.new_numbers(person, &inspected.writers).await?,
            Outside::Several => Vec::new(),
        };
        self.make_room(inspected.adds, |trial| trial.merge(change))?;
        if let Outside::One(person) = outside {
            self.hold(person, &new).await?;
        }
        self.take(connection, change, author, fact).await
    }

    async fn new_numbers(
        &mut self,
        person: &H::Person,
        writers: &[WriterId],
    ) -> Result<Vec<WriterId>, Refusal> {
        let mut new = Vec::new();
        for writer in writers {
            match self.holder(*writer).await? {
                None => new.push(*writer),
                Some(holder) if holder == *person => {}
                Some(_) => return Err(Refusal::Invalid),
            }
        }
        if new.len() > self.limits.new_outside_writers {
            return Err(Refusal::Invalid);
        }
        Ok(new)
    }

    async fn hold(&mut self, person: &H::Person, writers: &[WriterId]) -> Result<(), Refusal> {
        for writer in writers {
            let store = &self.ports.store;
            let held = store.hold_writer(&self.log, self.number, *writer, person);
            let holder = held.await.map_err(|problem| self.fail(problem))?;
            let is_theirs = holder == *person;
            self.holders.insert(*writer, holder);
            if !is_theirs {
                return Err(Refusal::Invalid);
            }
        }
        Ok(())
    }

    /// Shows the others somebody who is elsewhere, also those who join later. They leave
    /// with this connection.
    ///
    /// # Errors
    /// When the number isn't from outside, or it is too much.
    pub fn show_outside(
        &mut self,
        connection: WriterId,
        shown: ShownOutside<H::Author>,
    ) -> Result<(), Refusal> {
        self.ready()?;
        self.check_presence(shown.data.as_deref())?;
        let most = self.limits.shown_outside;
        let one = self.connections.get_mut(&connection);
        let one = one.ok_or(Refusal::Ended)?;
        let ShownOutside {
            author,
            writer,
            data,
        } = shown;
        if !writer.is_outside() {
            return Err(Refusal::Invalid);
        }
        let Some(data) = data else {
            if one.shows.remove(&writer).is_some() {
                self.tell_outside_left(connection, writer, author);
            }
            return Ok(());
        };
        if one.shows.len() >= most && !one.shows.contains_key(&writer) {
            return Err(Refusal::TooLarge);
        }
        let outsider = Outsider {
            author: author.clone(),
            data: data.clone(),
        };
        let is_new = !self.is_shown_outside(writer);
        if let Some(one) = self.connections.get_mut(&connection) {
            one.shows.insert(writer, outsider);
        }
        let event = Event::Presence {
            writer,
            by: author,
            here: true,
            data: Some(data),
        };
        if is_new {
            self.tell(&event, Some(connection));
        } else {
            self.show_presence(connection, &event);
        }
        Ok(())
    }

    fn is_shown_outside(&self, writer: WriterId) -> bool {
        let mut all = self.connections.values();
        all.any(|one| one.shows.contains_key(&writer))
    }

    /// Tells the others, unless another connection shows them still.
    pub(super) fn tell_outside_left(&mut self, by: WriterId, writer: WriterId, author: H::Author) {
        if self.is_shown_outside(writer) {
            return;
        }
        let left = Event::Presence {
            writer,
            by: author,
            here: false,
            data: None,
        };
        self.tell(&left, Some(by));
    }
}
