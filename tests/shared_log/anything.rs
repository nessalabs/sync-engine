//! Four people, somebody outside and the host write to one log while calls fail, sessions
//! are replaced and access changes. Every letter is different, so each can be counted.

use crate::random::{every_seed, Dice};
use crate::world::{
    asked, edit, id, next_now, yjs, Fact, Session, TestDoc, TestMerge, Window, World,
};
use nessa_sync::broken::EVERY_FAULT;
use nessa_sync::shared_log::application::{
    Appended, Ask, Event, Merged, Outside, Permission, Refusal, Written,
};
use nessa_sync::shared_log::domain::{WriterId, FIRST_OUTSIDE_WRITER};
use nessa_sync::shared_log::infrastructure::PlainMerge;
use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::time::Duration;

const PEOPLE: [&str; 4] = ["ana", "ben", "cam", "dee"];

/// Waits no longer than a host would. A call that never answers is given up on then.
async fn soon<T>(work: impl Future<Output = T>) -> Option<T> {
    tokio::time::timeout(Duration::from_secs(5), work)
        .await
        .ok()
}

/// Somebody's window: what they have, whether they are connected, and what isn't sent.
struct Seat<M: TestMerge> {
    window: Window<M>,
    is_here: bool,
    unsent: Vec<Vec<u8>>,
}

struct Request {
    letter: char,
    place: Option<u64>,
}

struct Run<M: TestMerge> {
    world: World<M>,
    dice: Dice,
    session: Session<M>,
    replaced: Option<Session<M>>,
    seats: [Option<Seat<M>>; 4],
    guest: M::Doc,
    requests: BTreeMap<String, Request>,
    typed: BTreeSet<char>,
    cut: BTreeSet<char>,
    confirmed: BTreeSet<char>,
}

impl<M: TestMerge> Run<M> {
    async fn new(merge: M, mut dice: Dice) -> Self {
        let guest = merge.open(WriterId::new(FIRST_OUTSIDE_WRITER + 5)).unwrap();
        let mut world = World::new(merge);
        world.limits.waiting_events = *dice.pick(&[2, 6, 256]);
        Self {
            session: world.open().await,
            world,
            dice,
            replaced: None,
            seats: [None, None, None, None],
            guest,
            requests: BTreeMap::new(),
            typed: BTreeSet::new(),
            cut: BTreeSet::new(),
            confirmed: BTreeSet::new(),
        }
    }

    /// A new letter. Some take two units in UTF-16.
    fn letter(&mut self) -> char {
        let many = u32::try_from(self.typed.len()).unwrap();
        let first = if many % 3 == 0 { 0x1F000 } else { 0x4E00 };
        let letter = char::from_u32(first + many).unwrap();
        self.typed.insert(letter);
        letter
    }

    fn spot(&mut self, text: &str) -> usize {
        let letters = text.char_indices().map(|one| one.0);
        let spots: Vec<usize> = letters.chain([text.len()]).collect();
        *self.dice.pick(&spots)
    }

    /// Nothing is there twice or from nowhere, and nothing that was confirmed is gone.
    fn check(&self, text: &str) {
        let seen: BTreeSet<char> = text.chars().collect();
        assert_eq!(seen.len(), text.chars().count(), "twice in {text}");
        assert!(seen.is_subset(&self.typed), "from nowhere in {text}");
        let mut gone = self.confirmed.difference(&seen);
        let gone = gone.find(|one| !self.cut.contains(one));
        assert_eq!(gone, None, "gone from {text}");
    }

    async fn opens_again(&mut self) -> bool {
        let Some(Ok(next)) = soon(self.world.try_open()).await else {
            return false;
        };
        self.replaced = Some(std::mem::replace(&mut self.session, next));
        let text = crate::world::text(&mut self.session);
        self.check(&text);
        true
    }

    async fn joins(&mut self, who: usize) {
        let session = &mut self.session;
        if let Some(seat) = &mut self.seats[who] {
            let done = soon(self.world.rejoin(session, &mut seat.window)).await;
            println!("  {done:?}");
            seat.is_here = done == Some(Ok(()));
            seat.unsent.clear();
        } else if let Some(Ok(window)) = soon(self.world.try_join(session, PEOPLE[who])).await {
            self.seats[who] = Some(Seat {
                window,
                is_here: true,
                unsent: Vec::new(),
            });
        }
    }

    async fn types(&mut self, who: usize) {
        let Some(mut seat) = self.seats[who].take() else {
            return self.joins(who).await;
        };
        let (letter, text) = (self.letter(), seat.window.doc.body());
        let at = self.spot(&text);
        let many = if self.dice.one_in(3) {
            1 + self.dice.roll(3)
        } else {
            0
        };
        let cut: String = text[at..].chars().take(many).collect();
        self.cut.extend(cut.chars());
        let change = seat.window.edits(at, cut.len(), &letter.to_string());
        seat.unsent.push(change);
        if seat.is_here && !self.dice.one_in(4) {
            for change in std::mem::take(&mut seat.unsent) {
                let sent = soon(seat.window.sends(&mut self.session, &change)).await;
                println!("  {letter} {sent:?}");
                let refused = sent.and_then(Result::err);
                let is_honest = !matches!(refused, Some(Refusal::Invalid | Refusal::TooLarge));
                assert!(is_honest, "{refused:?}");
                seat.is_here = matches!(sent, Some(Ok(Some(_))));
                assert_ne!(sent, Some(Ok(None)), "a new letter is something new");
                if !seat.is_here {
                    break;
                }
            }
            if seat.is_here {
                self.confirmed.insert(letter);
            }
        }
        self.seats[who] = Some(seat);
    }

    async fn hears(&mut self, who: usize) {
        let Some(seat) = &mut self.seats[who] else {
            return;
        };
        for _ in 0..self.dice.roll(6) {
            match next_now(&mut seat.window.joined.events).await {
                Some(Event::Changed { change, .. }) => {
                    seat.window.doc.merge(&change).unwrap();
                }
                Some(Event::Presence { .. }) => {}
                Some(Event::Ended(_)) => seat.is_here = false,
                None => return,
            }
        }
    }

    async fn breaks(&mut self) {
        let fault = *self.dice.pick(&EVERY_FAULT);
        let ports = &self.world.ports;
        let faults = if self.dice.one_in(3) {
            &ports.access.faults
        } else {
            &ports.store.faults
        };
        faults.break_call(self.dice.roll(8), fault);
        println!("  {fault:?}");
    }

    fn heals(&self) {
        let ports = &self.world.ports;
        ports.store.faults.heal();
        ports.access.faults.heal();
        ports.store.faults.late_calls_arrive();
    }

    async fn access_changes(&mut self, who: usize) {
        let most = [Some(Ask::Write), Some(Ask::Write), Some(Ask::Read), None];
        let most = *self.dice.pick(&most);
        let name = PEOPLE[who];
        self.world.ports.access.allow(name, most);
        let is_told = soon(self.session.ask_again(|one| *one == name)).await;
        let is_here = self.session.members().any(|one| *one.person == name);
        let is_shut_out = is_told.is_some() && most.is_none();
        assert!(!(is_shut_out && is_here), "{name} still sees it");
    }

    /// An agent asks, maybe for something it asked before, or a session that is over.
    async fn agent_asks(&mut self) {
        let names: Vec<String> = self.requests.keys().cloned().collect();
        let name = if !names.is_empty() && self.dice.one_in(3) {
            self.dice.pick(&names).clone()
        } else {
            let letter = self.letter();
            let name = format!("ask-{}", self.typed.len());
            let place = None;
            self.requests
                .insert(name.clone(), Request { letter, place });
            name
        };
        let is_late = self.replaced.is_some() && self.dice.one_in(4);
        self.asks(&name, is_late).await;
    }

    async fn asks(&mut self, name: &str, is_late: bool) -> Option<Appended> {
        let letter = self.requests[name].letter;
        let text = match self.session_for(is_late).read() {
            Ok((_, doc)) => doc.body(),
            Err(_) => return None,
        };
        let at = self.spot(&text);
        let session = self.session_for(is_late);
        let written = Written {
            seen: session.read().unwrap().0,
            edits: vec![edit(at, 0, &letter.to_string())],
            author: None,
            fact: Fact::Typed,
        };
        let request = id(name);
        let asked = Some(asked(&request, name));
        let done = soon(session.append(asked, Permission::Held, written)).await;
        println!("  {name} {letter} {done:?}");
        let done = done?.ok()?;
        let known = self.requests.get_mut(name).unwrap();
        if let Some(place) = known.place {
            assert_eq!((done.place, done.was_there), (place, true), "{name}");
        }
        known.place = Some(done.place);
        self.confirmed.insert(letter);
        Some(done)
    }

    fn session_for(&mut self, is_late: bool) -> &mut Session<M> {
        match &mut self.replaced {
            Some(replaced) if is_late => replaced,
            _ => &mut self.session,
        }
    }

    /// Somebody outside writes, and `who` brings all that they have.
    async fn guest_writes(&mut self, who: usize) {
        let connection = match &self.seats[who] {
            Some(seat) if seat.is_here => seat.window.writer(),
            _ => return,
        };
        if self.dice.one_in(2) {
            if let Ok(more) = self.session.lacking(&self.guest.state()) {
                self.guest.merge(&more).unwrap();
            }
        }
        let (letter, text) = (self.letter(), self.guest.body());
        let at = self.spot(&text);
        self.guest
            .edit(&[edit(at, 0, &letter.to_string())])
            .unwrap();
        let all = self.guest.lacking(None).unwrap();
        let (guest, fact) = (Outside::One("guest"), Fact::Typed);
        let brings = self
            .session
            .change_for(connection, &guest, "guest", &all, fact);
        let done = soon(brings).await;
        println!("  {letter} {done:?}");
        let seat = self.seats[who].as_mut().unwrap();
        match done {
            Some(Ok(_)) => {
                seat.window.doc.merge(&all).unwrap();
                self.confirmed.insert(letter);
            }
            Some(Err(refused)) => {
                assert_ne!(refused, Refusal::Invalid);
                seat.is_here = false;
            }
            None => seat.is_here = false,
        }
    }

    async fn step(&mut self) {
        if self.session.ready().is_err() && !self.opens_again().await {
            return self.heals();
        }
        let (who, what) = (self.dice.roll(4), self.dice.roll(24));
        println!("{who} {what}");
        match what {
            0..=8 => self.types(who).await,
            9..=12 => self.hears(who).await,
            13 => self.joins(who).await,
            14 => drop(soon(self.session.save_copy(Fact::Copied)).await),
            15 => drop(self.opens_again().await),
            16 | 17 => self.breaks().await,
            18 => self.heals(),
            19 => self.access_changes(who).await,
            20 | 21 => self.agent_asks().await,
            _ => self.guest_writes(who).await,
        }
    }

    async fn ends_well(mut self) {
        self.heals();
        for name in PEOPLE {
            self.world.ports.access.allow(name, Some(Ask::Write));
        }
        assert!(self.opens_again().await);
        for name in self.requests.keys().cloned().collect::<Vec<_>>() {
            assert!(self.asks(&name, false).await.is_some(), "{name}");
        }
        for seat in self.seats.iter_mut().flatten() {
            let back = self.world.rejoin(&mut self.session, &mut seat.window).await;
            assert_eq!(back, Ok(()), "{}", seat.window.name);
        }
        let text = crate::world::text(&mut self.session);
        self.check(&text);
        for seat in self.seats.iter_mut().flatten() {
            if seat.window.catch_up().await.is_some() {
                let back = self.world.rejoin(&mut self.session, &mut seat.window).await;
                assert_eq!(back, Ok(()), "{}", seat.window.name);
            }
            assert_eq!(seat.window.doc.body(), text, "{}", seat.window.name);
        }
        assert!(self.opens_again().await);
        assert_eq!(crate::world::text(&mut self.session), text);
    }
}

async fn run<M: TestMerge>(merge: M, seed: u64, dice: Dice) {
    let mut run = Run::new(merge, dice).await;
    for _ in 0..30 + seed % 4 * 50 {
        run.step().await;
    }
    run.ends_well().await;
}

#[test]
fn whatever_people_do_everybody_ends_up_with_the_same_text() {
    every_seed(|seed, dice| run(yjs(), seed, dice));
    every_seed(|seed, dice| run(PlainMerge, seed, dice));
}
