//! Who is connected, and the changes they make.

use super::connection::{Connection, Event, Events, Out};
use super::ports::{Ask, Host, LogStore, Merged};
use super::session::{LogSession, Refusal, Save};
use crate::shared_log::domain::{Ended, Piece, Pieces, WriterId};
use std::collections::BTreeMap;

/// Somebody who joins.
pub struct Joiner<H: Host> {
    /// Whose access is asked for, now and with every change.
    pub caller: H::Caller,
    /// Who will hold the writer number.
    pub person: H::Person,
    /// How their changes are saved and shown.
    pub author: H::Author,
    /// Whether the others see that they are here. False for a connection that only
    /// carries for people elsewhere.
    pub is_shown: bool,
}

/// A new connection. Everything after `place` comes as events.
#[derive(Debug)]
pub struct Joined<Author> {
    /// Names the connection, and is the number its changes are made under.
    pub writer: WriterId,
    /// Whether it may change the document. The connection ends when that changes.
    pub can_write: bool,
    /// The end of the log as they joined.
    pub place: u64,
    /// What they lacked there.
    pub lacking: Vec<u8>,
    /// What happens from then on.
    pub events: Events<Author>,
}

/// One connection.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Member<'a, Caller, Person> {
    /// Its number.
    pub writer: WriterId,
    /// Whose access is asked for.
    pub caller: &'a Caller,
    /// Whose it is.
    pub person: &'a Person,
    /// Whether it may change the document.
    pub can_write: bool,
    /// Whether the others see that it is here, as it said when it [joined](Joiner).
    pub is_shown: bool,
}

impl<H: Host> LogSession<H> {
    /// Lets somebody in who has the state `have`, or nothing.
    ///
    /// # Errors
    /// When they may not see the document, or no more fit.
    pub async fn join(
        &mut self,
        joiner: Joiner<H>,
        have: Option<&[u8]>,
    ) -> Result<Joined<H::Author>, Refusal> {
        self.ready()?;
        self.let_go();
        if !self.may(&joiner.caller, Ask::Read).await? {
            return Err(Refusal::NoAccess);
        }
        let can_write = self.may(&joiner.caller, Ask::Write).await?;
        if self.connections.len() >= self.limits.connections {
            return Err(Refusal::Full);
        }
        let lacking = self.document.doc().lacking(have);
        let lacking = lacking.map_err(|problem| self.refuse(problem))?;
        let store = &self.ports.store;
        let writer = store.new_writer(&self.log, self.number, &joiner.person);
        let writer = writer.await.map_err(|problem| self.fail(problem))?;
        self.given.insert(writer);
        self.holders.insert(writer, joiner.person.clone());
        if joiner.is_shown {
            let arrived = Event::Presence {
                writer,
                by: joiner.author.clone(),
                here: true,
                data: None,
            };
            self.tell(&arrived, None);
        }
        let others = self.connections.values();
        let here = others.flat_map(Connection::everybody_here);
        let (out, events) = Out::open(self.limits.waiting_events, here.collect());
        let connection = Connection {
            caller: joiner.caller,
            person: joiner.person,
            author: joiner.author,
            writer,
            can_write,
            is_shown: joiner.is_shown,
            presence: None,
            shows: BTreeMap::new(),
            pieces: Pieces::default(),
            out,
        };
        self.connections.insert(writer, connection);
        Ok(Joined {
            writer,
            can_write,
            place: self.progress.place(),
            lacking,
            events,
        })
    }

    /// Everybody who is connected.
    pub fn members(&self) -> impl Iterator<Item = Member<'_, H::Caller, H::Person>> {
        self.connections.values().map(|one| Member {
            writer: one.writer,
            caller: &one.caller,
            person: &one.person,
            can_write: one.can_write,
            is_shown: one.is_shown,
        })
    }

    /// Whether this connection may change the document now. Access is asked again, and
    /// a connection for which the answer changed ends.
    ///
    /// # Errors
    /// When it may not, or is over.
    pub async fn check_writer(&mut self, connection: WriterId) -> Result<(), Refusal> {
        self.ready()?;
        let one = self.connections.get(&connection).ok_or(Refusal::Ended)?;
        if !one.can_write {
            return Err(Refusal::ReadOnly);
        }
        let caller = one.caller.clone();
        if !self.may(&caller, Ask::Write).await? {
            self.ask_connection(connection).await;
            self.ready()?;
            return Err(Refusal::ReadOnly);
        }
        Ok(())
    }

    /// Takes one piece of a change. Returns the change once it is whole.
    ///
    /// # Errors
    /// When one is missing or the change is too large. It starts over then.
    pub fn add_piece(
        &mut self,
        connection: WriterId,
        piece: Piece<'_>,
    ) -> Result<Option<Vec<u8>>, Refusal> {
        self.ready()?;
        let one = self
            .connections
            .get_mut(&connection)
            .ok_or(Refusal::Ended)?;
        if !one.can_write {
            return Err(Refusal::ReadOnly);
        }
        Ok(one.pieces.add(piece, self.limits.change_bytes)?)
    }

    /// Checks a change, merges it, saves it with the host's fact, and then shows it to
    /// the others. Returns its place, or `None` when the log had all of it already.
    ///
    /// # Errors
    /// When it isn't taken. After [`Refusal::Ended`] it may have been saved, and joining
    /// again tells.
    pub async fn change(
        &mut self,
        connection: WriterId,
        change: &[u8],
        fact: H::Fact,
    ) -> Result<Option<u64>, Refusal> {
        self.check_writer(connection).await?;
        self.check_size(change)?;
        let one = self.connections.get(&connection).ok_or(Refusal::Ended)?;
        let (person, author) = (one.person.clone(), one.author.clone());
        let inspected = self.document.doc().inspect(change);
        let inspected = inspected.map_err(|problem| self.refuse(problem))?;
        for writer in inspected.writers {
            if self.holder(writer).await?.as_ref() != Some(&person) {
                return Err(Refusal::Invalid);
            }
        }
        self.make_room(inspected.adds, |trial| trial.merge(change))?;
        self.take(connection, change, author, fact).await
    }

    pub(super) fn check_size(&self, change: &[u8]) -> Result<(), Refusal> {
        if change.len() > self.limits.change_bytes {
            return Err(Refusal::TooLarge);
        }
        Ok(())
    }

    pub(super) async fn take(
        &mut self,
        from: WriterId,
        change: &[u8],
        author: H::Author,
        fact: H::Fact,
    ) -> Result<Option<u64>, Refusal> {
        self.next_place()?;
        let new = self.document.doc_mut().merge(change);
        let Some(new) = new.map_err(|problem| self.refuse(problem))? else {
            return Ok(None);
        };
        let save = Save {
            change: Some(new.clone()),
            author: Some(author.clone()),
            answers: None,
            fact,
        };
        let place = self.save(save).await?;
        self.show(place, new, Some(author), Some(from));
        Ok(Some(place))
    }

    pub(super) async fn holder(&mut self, writer: WriterId) -> Result<Option<H::Person>, Refusal> {
        if let Some(holder) = self.holders.get(&writer) {
            return Ok(Some(holder.clone()));
        }
        let holder = self.ports.store.holder(&self.log, writer).await;
        let holder = holder.map_err(|_| Refusal::Unavailable)?;
        if let Some(holder) = &holder {
            self.holders.insert(writer, holder.clone());
        }
        Ok(holder)
    }

    /// Shows the others what this connection shows of itself, such as a cursor. It is
    /// never saved.
    ///
    /// # Errors
    /// When it is too large, or the connection is over.
    pub fn show_self(
        &mut self,
        connection: WriterId,
        data: Option<Vec<u8>>,
    ) -> Result<(), Refusal> {
        self.ready()?;
        self.check_presence(data.as_deref())?;
        let one = self.connections.get_mut(&connection);
        let one = one.ok_or(Refusal::Ended)?;
        one.presence = data;
        if one.is_shown {
            let event = one.here();
            self.show_presence(connection, &event);
        }
        Ok(())
    }

    pub(super) fn check_presence(&self, data: Option<&[u8]>) -> Result<(), Refusal> {
        if data.is_some_and(|data| data.len() > self.limits.presence_bytes) {
            return Err(Refusal::TooLarge);
        }
        Ok(())
    }

    /// Asks access again for these people. A connection ends when its person may not
    /// see the document any more. All of them end when the log is gone. It has to join again when it may now do more or less,
    /// or when it can't be told.
    pub async fn ask_again(&mut self, who: impl Fn(&H::Person) -> bool) {
        let asked = self.members().filter(|one| who(one.person));
        let asked: Vec<WriterId> = asked.map(|one| one.writer).collect();
        for connection in asked {
            self.ask_connection(connection).await;
        }
    }

    async fn ask_connection(&mut self, connection: WriterId) {
        let Some(one) = self.connections.get(&connection) else {
            return;
        };
        let (caller, could_write) = (one.caller.clone(), one.can_write);
        let reads = self.may(&caller, Ask::Read).await;
        if reads == Err(Refusal::Removed) {
            return;
        }
        let writes = self.may(&caller, Ask::Write).await;
        match (reads, writes) {
            (Ok(false), _) => self.disconnect(connection, Ended::AccessEnded),
            (Ok(true), Ok(writes)) if writes == could_write => {}
            _ => self.disconnect(connection, Ended::Reload),
        }
    }

    /// Ends one connection and tells the others.
    pub fn disconnect(&mut self, connection: WriterId, why: Ended) {
        let Some(gone) = self.connections.remove(&connection) else {
            return;
        };
        let left = gone.is_shown.then(|| gone.gone());
        gone.out.end(why);
        if let Some(left) = left {
            self.tell(&left, None);
        }
        for (writer, outsider) in gone.shows {
            self.tell_outside_left(connection, writer, outsider.author);
        }
    }

    /// Ends every connection. The session goes on.
    pub fn disconnect_all(&mut self, why: Ended) {
        for one in std::mem::take(&mut self.connections).into_values() {
            one.out.end(why);
        }
    }

    /// Lets go of connections whose events nobody reads any more.
    pub fn let_go(&mut self) {
        let gone = self.connections.values().filter(|one| one.out.is_closed());
        let gone: Vec<WriterId> = gone.map(|one| one.writer).collect();
        for connection in gone {
            self.disconnect(connection, Ended::Left);
        }
    }
}
