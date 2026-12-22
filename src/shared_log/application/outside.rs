//! Changes that one connection brings for people elsewhere.

use super::connection::{Connection, Event, Outsider};
use super::ports::{Host, LogStore, Merged};
use super::session::{LogSession, Refusal};
use crate::shared_log::domain::WriterId;

/// Whose writer numbers a change from outside may use.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Outside<Person> {
    /// One person's change. New numbers in it become theirs, and nobody else's are
    /// allowed.
    One(Person),
    /// Changes of several people that can't be told apart, such as a saved copy. No
    /// number becomes anybody's.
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
    /// the connection, and `author` is who is saved. New parts may only be under numbers
    /// from outside. What the log already has doesn't count, so a copy that holds our own
    /// changes too is let in.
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
        if !inspected.writers.iter().all(|writer| writer.is_outside()) {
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
        if data.is_none() {
            one.shows.remove(&writer);
        } else if one.shows.len() < most || one.shows.contains_key(&writer) {
            let outsider = Outsider {
                author: author.clone(),
                data: data.clone(),
            };
            one.shows.insert(writer, outsider);
        } else {
            return Err(Refusal::TooLarge);
        }
        let event = Event::Presence {
            writer,
            by: author,
            here: data.is_some(),
            data,
        };
        self.show_presence(connection, &event);
        Ok(())
    }

    pub(super) fn outside_left(&self, gone: &Connection<H>) {
        for (writer, outsider) in &gone.shows {
            let left = Event::Presence {
                writer: *writer,
                by: outsider.author.clone(),
                here: false,
                data: None,
            };
            self.show_presence(gone.writer, &left);
        }
    }
}
