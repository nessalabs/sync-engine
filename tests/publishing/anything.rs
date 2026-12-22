//! Two devices of one account do whatever a person, the network and the disk can do, in
//! any order. Once all is well again the shelf says what each device wants.

use crate::helpers::{is_at_rest, turn_off, turn_on, Publisher};
use crate::random::{every_seed, Dice};
use crate::toy::{id, place, signed_in, World, DESK, LAPTOP, ME, PERSON};
use nessa_sync::broken::{Broken, EVERY_FAULT};
use nessa_sync::publishing::application::{Packing, WhoIsIn, Why};
use nessa_sync::publishing::domain::Phase;
use std::future::Future;
use std::time::Duration;

const ITEMS: [&str; 5] = ["a", "b", "c", "d", "e"];
const EIGHT_DAYS: u64 = 8 * 24 * 60 * 60;
const SEVEN_HOURS: Duration = Duration::from_secs(7 * 60 * 60);

/// Waits no longer than somebody would. A call that never answers is given up on then.
async fn soon<T>(work: impl Future<Output = T>) -> Option<T> {
    tokio::time::timeout(Duration::from_secs(40), work)
        .await
        .ok()
}

struct Device {
    name: &'static str,
    world: World,
    publisher: Publisher,
    is_in: bool,
    /// What a person was last told. `None` when they can't know.
    is_on: Option<bool>,
    /// It was starting for so long that the shelf forgot, and it may turn off.
    waited_too_long: bool,
    /// A sign-out that couldn't be saved is only in memory.
    may_owe: bool,
}

impl Device {
    fn new(name: &'static str, world: World) -> Self {
        Self {
            name,
            publisher: world.publisher(),
            world,
            is_in: true,
            is_on: Some(false),
            waited_too_long: false,
            may_owe: false,
        }
    }

    fn faults(&self) -> [&Broken; 5] {
        let world = &self.world;
        [
            &world.store.faults,
            &world.shelf.faults,
            &world.packing.faults,
            &world.source.faults,
            &world.accounts.faults,
        ]
    }

    fn has(&self, item: &str) -> bool {
        self.world
            .source
            .kept
            .lock()
            .unwrap()
            .contains_key(&id(item))
    }

    async fn turns(&mut self, on: bool, request: &str) {
        let done = if on {
            soon(turn_on(&self.publisher, request)).await
        } else {
            soon(turn_off(&self.publisher, request)).await
        };
        println!("  {on} {done:?}");
        match done {
            Some(Ok(phase)) => {
                assert_eq!(on, matches!(phase, Phase::Starting | Phase::On));
                self.is_on = Some(on);
                self.waited_too_long = false;
            }
            Some(Err(Why::SignIn)) if !self.is_in => {}
            _ if self.is_on == Some(on) => {}
            _ => self.is_on = None,
        }
    }

    async fn leaves(&mut self) {
        let (session, by) = (signed_in(ME, self.name), crate::helpers::by());
        let left = soon(self.publisher.leave(&session, Some(&by))).await;
        println!("  {:?}", left.expect("a sign-out always ends"));
        self.world.accounts.set(WhoIsIn::Nobody);
        self.publisher.sign_in_changed();
        self.is_in = false;
        self.may_owe = true;
        self.is_on = Some(false);
    }

    fn enters(&mut self) {
        let session = signed_in(ME, self.name);
        self.world.accounts.set(WhoIsIn::SignedIn(session));
        self.publisher.sign_in_changed();
        self.is_in = true;
    }

    fn restarts(&mut self) {
        self.publisher = self.world.publisher();
        if self.may_owe && self.is_on == Some(false) {
            self.is_on = None;
        }
    }

    async fn works(&mut self) {
        let turn = soon(self.publisher.work()).await;
        println!("  {turn:?}");
        if turn.is_some_and(is_at_rest) {
            self.may_owe = false;
        }
    }

    async fn breaks(&self, dice: &mut Dice) {
        let port = if dice.one_in(2) {
            dice.roll(5)
        } else {
            dice.roll(2)
        };
        let fault = *dice.pick(&EVERY_FAULT);
        let faults = self.faults()[port];
        if dice.one_in(3) {
            faults.break_next(1 + dice.roll(5), fault);
        } else {
            faults.break_call(dice.roll(12), fault);
        }
        println!("  {port} {fault:?}");
    }

    async fn seals_one_again(&self, dice: &mut Dice) {
        let Some(Ok(entries)) = soon(self.publisher.entries()).await else {
            return;
        };
        if !entries.is_empty() {
            let one = dice.pick(&entries);
            let from = &one.summary.entry.key;
            let to = self.world.packing.new_version(&from.name);
            let done = soon(self.publisher.reseal(&one.place, from, &to)).await;
            println!("  {:?} {done:?}", one.place);
        }
    }

    fn heals(&mut self) {
        for faults in self.faults() {
            faults.heal();
            faults.late_calls_arrive();
        }
        if !self.is_in {
            self.enters();
        }
    }

    async fn finishes(&mut self) {
        crate::helpers::settle(&self.publisher).await;
        self.world.clock.advance(SEVEN_HOURS);
    }

    async fn is_right(&self, was_put_back: bool) {
        match self.world.phase().await {
            Phase::Off => self.has_nothing_there(was_put_back),
            Phase::On => self.says_all(),
            other => panic!("{} ends {other:?}", self.name),
        }
    }

    /// A shelf that is put back can have what was stopped since, or no run at all.
    fn has_nothing_there(&self, was_put_back: bool) {
        if was_put_back {
            return;
        }
        assert!(
            self.is_on != Some(true) || self.waited_too_long,
            "{}",
            self.name
        );
        let shelf = &self.world.shelf;
        assert!(!shelf.is_open(self.name), "{}", self.name);
        for item in ITEMS {
            assert!(shelf.entry_at(self.name, item).is_none(), "{item}");
        }
    }

    fn says_all(&self) {
        assert_ne!(self.is_on, Some(false), "{}", self.name);
        let (shelf, packing) = (&self.world.shelf, &self.world.packing);
        for item in ITEMS {
            let kept = self.world.source.kept.lock().unwrap();
            let note = kept.get(&id(item)).filter(|note| note.owner == PERSON);
            let entry = shelf.entry_at(self.name, item);
            let says = entry.map(|one| one.entry.contents.change);
            let change = note.map(|note| note.change);
            assert_eq!(says, change, "{} {item}", self.name);
            let versions = note.map_or(&[][..], |note| &note.versions);
            for (number, wanted) in versions.iter().enumerate() {
                let mut found = Vec::new();
                for (part, sealed) in shelf.sealed_version(self.name, item, number) {
                    let at = place(self.name, item);
                    found.extend(packing.open_part(&part.key, &at, &part, &sealed).unwrap());
                }
                assert_eq!(found, *wanted, "{} {item} {number}", self.name);
            }
        }
    }
}

async fn time_passes(devices: &mut [Device; 2], dice: &mut Dice) {
    let seconds = *dice.pick(&[5, 700, 30_000, EIGHT_DAYS]);
    for one in devices {
        if seconds == EIGHT_DAYS {
            one.world.shelf.faults.late_calls_arrive();
            one.world.shelf.forget_requests();
            one.world.store.faults.heal();
            one.waited_too_long |= one.world.phase().await == Phase::Starting;
        }
        one.world.clock.advance(Duration::from_secs(seconds));
    }
}

async fn run(seed: u64, mut dice: Dice) {
    let desk = World::new();
    let laptop = desk.beside(LAPTOP);
    let mut devices = [Device::new(DESK, desk), Device::new(LAPTOP, laptop)];
    let loses_things = dice.one_in(3);
    let mut backup = None;
    let mut was_put_back = false;
    for step in 0..20 + seed % 4 * 40 {
        let (who, what) = (dice.roll(2), dice.roll(24));
        println!("{who} {what}");
        let device = &mut devices[who];
        let item = *dice.pick(&ITEMS);
        let request = format!("ask-{step}");
        match what {
            0..=2 => {
                let bytes = (0..=dice.roll(12)).map(|_| u8::try_from(dice.roll(256)).unwrap());
                let bytes: Vec<u8> = bytes.collect();
                device.world.source.write(PERSON, item, bytes);
            }
            3 | 4 if device.has(item) => {
                let owner = *dice.pick(&["else", "else", "else", PERSON]);
                device.world.source.give(item, owner);
            }
            5 | 6 => device.turns(true, &request).await,
            7 => device.turns(false, &request).await,
            8 => device.leaves().await,
            9 | 10 if !device.is_in => device.enters(),
            11 => device.restarts(),
            12 | 13 => device.breaks(&mut dice).await,
            14 => device.faults().into_iter().for_each(Broken::heal),
            15 => device.faults()[dice.roll(2)].late_calls_arrive(),
            16 => device.seals_one_again(&mut dice).await,
            17 => time_passes(&mut devices, &mut dice).await,
            18 if loses_things => match backup.take() {
                None => backup = Some(device.world.shelf.backup()),
                Some(kept) => {
                    device.world.shelf.restore(kept);
                    was_put_back = true;
                }
            },
            19 if loses_things => device.world.shelf.lose(device.name, item),
            3 | 4 | 9 | 10 | 18 | 19 => {}
            _ => device.works().await,
        }
    }
    devices.iter_mut().for_each(Device::heals);
    for _ in 0..3 {
        for device in &mut devices {
            device.finishes().await;
        }
    }
    for device in &devices {
        device.is_right(was_put_back).await;
    }
}

#[test]
fn whatever_two_devices_do_the_shelf_ends_up_right() {
    every_seed(run);
}
