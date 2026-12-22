//! A room elsewhere that numbers changes and can't read them, the desk that carries a
//! log to it, and people who reach only the room.

use crate::world::{edit, id, joiner, text, Fact, Session, TestDoc, TestMerge, World};
use nessa_sync::shared_log::application::{
    Carry, Content, Copy, Joined, Joiner, Made, Merged, Outside, Refusal, Replacement, TurnedDown,
};
use nessa_sync::shared_log::domain::{
    Id, Next, RoomPlace, Start, Welcome, WhyReplace, WriterId, FIRST_OUTSIDE_WRITER,
};
use std::collections::VecDeque;

#[derive(Clone)]
pub struct Posted {
    pub request: Option<Id>,
    pub by: &'static str,
    pub bytes: Vec<u8>,
}

pub struct Room {
    pub generation: u64,
    base: u64,
    changes: Vec<Posted>,
    pub saved: Option<Copy>,
    pub most_bytes: usize,
    pub replaced: usize,
}

impl Room {
    pub fn new() -> Self {
        Self {
            generation: 1,
            base: 0,
            changes: Vec::new(),
            saved: None,
            most_bytes: 1 << 20,
            replaced: 0,
        }
    }

    pub fn head(&self) -> u64 {
        self.base + self.changes.len() as u64
    }

    pub fn welcome(&self, held: Option<RoomPlace>) -> Welcome {
        let counts = held.filter(|held| held.generation == self.generation);
        let saved = self.saved.as_ref().map(|copy| copy.through);
        let after = match counts {
            Some(held) => held.order,
            None => saved.unwrap_or(self.base),
        };
        Welcome {
            generation: self.generation,
            start_over: counts.is_none(),
            saved: saved.filter(|_| counts.is_none()),
            after,
            head: self.head(),
        }
    }

    pub fn at(&self, order: u64) -> Option<&Posted> {
        let at = order.checked_sub(self.base + 1)?;
        self.changes.get(usize::try_from(at).unwrap())
    }

    /// Takes a change once for each request.
    pub fn post(&mut self, posted: Posted) -> Result<u64, TurnedDown> {
        if posted.bytes.len() > self.most_bytes {
            return Err(TurnedDown::TooLarge);
        }
        if let Some(request) = &posted.request {
            let is_same = |one: &Posted| one.request.as_ref() == Some(request);
            if let Some(at) = self.changes.iter().position(is_same) {
                return Ok(self.base + at as u64 + 1);
            }
        }
        self.changes.push(posted);
        Ok(self.head())
    }

    pub fn replace(&mut self, with: &Replacement) -> bool {
        let here = RoomPlace {
            generation: self.generation,
            order: self.head(),
        };
        if with.at != here {
            return false;
        }
        self.replaced += 1;
        self.generation += 1;
        self.base = self.head() + 1;
        self.changes.clear();
        self.saved = Some(Copy {
            through: self.base,
            bytes: with.content.clone(),
        });
        true
    }

    /// What it hadn't saved is gone, and its numbers go on.
    pub fn puts_back(&mut self) {
        let through = self.saved.as_ref().map_or(self.base, |copy| copy.through);
        self.base = self.head().max(through) + 1;
        self.changes.clear();
        self.generation += 1;
        if let Some(copy) = &mut self.saved {
            copy.through = self.base;
        }
    }
}

/// Where the desk's connection breaks next.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Cut {
    BeforeTaking,
    AfterTheLogTook,
    BeforePosting,
    AfterPosting,
    BeforeReplacing,
    AfterReplacing,
}

pub const EVERY_CUT: [Cut; 6] = [
    Cut::BeforeTaking,
    Cut::AfterTheLogTook,
    Cut::BeforePosting,
    Cut::AfterPosting,
    Cut::BeforeReplacing,
    Cut::AfterReplacing,
];

pub struct Desk<M: TestMerge> {
    pub carry: Carry<M>,
    merge: std::sync::Arc<M>,
    log: Joined<&'static str>,
    requests: u32,
    pub most_bytes: usize,
    pub cuts: VecDeque<Cut>,
    pub why: Vec<WhyReplace>,
}

#[derive(Debug)]
pub struct Away;

impl<M: TestMerge> Desk<M> {
    pub async fn sit(world: &World<M>, session: &mut Session<M>) -> Self {
        let joiner = Joiner {
            is_shown: false,
            ..joiner("ana")
        };
        let merge = world.ports.merge.clone();
        Self {
            carry: Carry::new(merge.clone()).unwrap(),
            merge,
            log: session.join(joiner, None).await.unwrap(),
            requests: 0,
            most_bytes: 1 << 20,
            cuts: VecDeque::new(),
            why: Vec::new(),
        }
    }

    /// Stops and starts again, with nothing kept.
    pub fn restart(&mut self) {
        self.carry = Carry::new(self.merge.clone()).unwrap();
        self.requests += 1_000;
    }

    fn cut(&mut self, here: Cut) -> Result<(), Away> {
        if self.cuts.front() == Some(&here) {
            self.cuts.pop_front();
            return Err(Away);
        }
        Ok(())
    }

    /// Works until both sides are the same.
    pub async fn settle(&mut self, session: &mut Session<M>, room: &mut Room) {
        for _ in 0..40 {
            let done = self.stay(session, room).await;
            self.carry.left();
            if done.is_ok() {
                assert_eq!(self.cuts, [], "never got there");
                return;
            }
        }
        panic!("it doesn't settle");
    }

    async fn stay(&mut self, session: &mut Session<M>, room: &mut Room) -> Result<(), Away> {
        self.join(session, room).await?;
        loop {
            self.read(session, room).await?;
            let request = self.new_request();
            let (_, log) = session.read().unwrap();
            let made = self.carry.make(log, request, self.most_bytes).unwrap();
            if made == Made::Same {
                return Ok(());
            }
            if let Some(with) = self.carry.replacement(log).unwrap() {
                self.why.push(with.why);
                self.cut(Cut::BeforeReplacing)?;
                room.replace(&with);
                let _ = self.cut(Cut::AfterReplacing);
                return Err(Away);
            }
            self.post(room)?;
        }
    }

    fn new_request(&mut self) -> Id {
        self.requests += 1;
        id(&format!("ours-{}", self.requests))
    }

    pub async fn join(&mut self, session: &mut Session<M>, room: &Room) -> Result<(), Away> {
        let start = self.carry.joined(room.welcome(self.carry.place()));
        if start.unwrap() == Start::Load {
            let copy = room.saved.as_ref().unwrap();
            let several = Outside::Several;
            let taken = self.gives(session, &several, "room", &copy.bytes).await;
            self.cut(Cut::AfterTheLogTook)?;
            let copy = taken.then_some(copy.bytes.as_slice());
            self.carry.loaded(copy).unwrap();
        }
        Ok(())
    }

    /// Whether the log took it.
    async fn gives(
        &self,
        session: &mut Session<M>,
        whose: &Outside<&'static str>,
        author: &'static str,
        change: &[u8],
    ) -> bool {
        let fact = Fact::Typed;
        let given = session.change_for(self.log.writer, whose, author, change, fact);
        match given.await {
            Ok(_) => true,
            Err(Refusal::Invalid | Refusal::MissingChanges | Refusal::TooLarge) => false,
            Err(refused) => panic!("{refused:?}"),
        }
    }

    pub async fn read(&mut self, session: &mut Session<M>, room: &Room) -> Result<(), Away> {
        let mut order = self.carry.place().unwrap().order;
        while let Some(posted) = room.at(order + 1).cloned() {
            order += 1;
            self.cut(Cut::BeforeTaking)?;
            if let Some(request) = &posted.request {
                if posted.by == "desk" && self.carry.is_ours(request) {
                    assert_eq!(self.carry.placed(order, request), Next::Take);
                    continue;
                }
            }
            assert_eq!(self.carry.next(order), Next::Take);
            let whose = Outside::One(posted.by);
            // The desk's own from before a restart come back too.
            let whose = if posted.by == "desk" {
                Outside::Several
            } else {
                whose
            };
            let taken = self.gives(session, &whose, posted.by, &posted.bytes).await;
            self.cut(Cut::AfterTheLogTook)?;
            let content = if taken {
                Content::Taken(&posted.bytes)
            } else {
                Content::Unfit
            };
            self.carry.took(order, content).unwrap();
            assert_eq!(self.carry.next(order), Next::Known);
        }
        Ok(())
    }

    pub fn post(&mut self, room: &mut Room) -> Result<(), Away> {
        let Some((request, change)) = self.carry.send() else {
            return Ok(());
        };
        let request = request.clone();
        let posted = Posted {
            request: Some(request.clone()),
            by: "desk",
            bytes: change.to_vec(),
        };
        assert!(self.carry.send().is_none(), "it is on its way");
        self.cut(Cut::BeforePosting)?;
        let answer = room.post(posted);
        self.cut(Cut::AfterPosting)?;
        match answer {
            Ok(order) => match self.carry.placed(order, &request) {
                Next::Take | Next::Known => Ok(()),
                Next::Gap => Err(Away),
            },
            Err(why) => {
                self.carry.turned_down(&request, why);
                Ok(())
            }
        }
    }
}

/// Somebody who reaches only the room, and sends their own changes again when it starts
/// over.
pub struct Friend<M: TestMerge> {
    pub name: &'static str,
    pub doc: M::Doc,
    at: Option<RoomPlace>,
    own: Vec<Vec<u8>>,
}

impl<M: TestMerge> Friend<M> {
    pub fn new(world: &World<M>, name: &'static str, number: u32) -> Self {
        let writer = WriterId::new(FIRST_OUTSIDE_WRITER + number);
        Self {
            name,
            doc: world.ports.merge.open(writer).unwrap(),
            at: None,
            own: Vec::new(),
        }
    }

    pub fn reads(&mut self, room: &mut Room) {
        let generation = room.generation;
        let held = self.at.filter(|at| at.generation == generation);
        let mut order = held.map_or(room.welcome(None).after, |at| at.order);
        if held.is_none() {
            if let Some(copy) = &room.saved {
                let _ = self.doc.merge(&copy.bytes);
            }
        }
        while let Some(posted) = room.at(order + 1) {
            let _ = self.doc.merge(&posted.bytes);
            order += 1;
        }
        self.at = Some(RoomPlace { generation, order });
        if held.is_none() {
            for change in self.own.clone() {
                self.posts(room, change);
            }
        }
    }

    pub fn posts(&mut self, room: &mut Room, bytes: Vec<u8>) {
        let posted = Posted {
            request: None,
            by: self.name,
            bytes,
        };
        assert!(room.post(posted).is_ok());
    }

    pub fn edits(&mut self, room: &mut Room, at: usize, delete: usize, insert: &str) {
        self.reads(room);
        if let Some(change) = self.doc.edit(&[edit(at, delete, insert)]).unwrap() {
            self.own.push(change.clone());
            self.posts(room, change);
        }
    }

    pub fn adds(&mut self, room: &mut Room, more: &str) {
        self.reads(room);
        let end = self.doc.body().len();
        self.edits(room, end, 0, more);
    }
}

/// The log, everybody outside, and somebody who only now comes to the room.
pub fn all_the_same<M: TestMerge>(
    world: &World<M>,
    session: &mut Session<M>,
    room: &mut Room,
    friends: &mut [&mut Friend<M>],
) -> String {
    let end = text(session);
    for friend in friends {
        friend.reads(room);
        assert_eq!(friend.doc.body(), end, "{}", friend.name);
    }
    let mut late = Friend::new(world, "late", 99);
    late.reads(room);
    assert_eq!(late.doc.body(), end, "late");
    end
}
