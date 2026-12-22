//! A small host: notes with several versions, a shelf in memory, and a lock that is
//! only good enough for tests.
#![allow(dead_code)]

mod notes;
mod packing;
mod shelf;

pub use notes::Notes;
pub use packing::{Entry, Key, Part, ToyPacking};
pub use shelf::ToyShelf;

use nessa_sync::broken::Broken;
use nessa_sync::clock::Clock;
use nessa_sync::publishing::application::{
    Accounts, Host, Place, Ports, Publisher, ReadSettings, Requests, Session, Settings,
    ShelfReader, WhoIsIn, Why,
};
use nessa_sync::publishing::domain::Id;
use nessa_sync::publishing::infrastructure::MemoryStore;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

pub const ME: &str = "account-me";
pub const DESK: &str = "desk";
pub const LAPTOP: &str = "laptop";
pub const PERSON: &str = "person";

pub fn id(text: &str) -> Id {
    Id::new(text).unwrap()
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SignedIn {
    pub account: Id,
    pub device: Id,
    /// Counts sign-ins on this device.
    pub sign_in: u64,
    /// Counts how often what locks the keys was opened.
    pub vault: u64,
}

impl Session for SignedIn {
    fn account(&self) -> &Id {
        &self.account
    }

    fn device(&self) -> &Id {
        &self.device
    }
}

pub fn signed_in(account: &str, device: &str) -> SignedIn {
    SignedIn {
        account: id(account),
        device: id(device),
        sign_in: 0,
        vault: 0,
    }
}

pub fn place(device: &str, item: &str) -> Place {
    Place {
        account: id(ME),
        device: id(device),
        item: id(item),
    }
}

pub struct Toy;

impl Host for Toy {
    type Session = SignedIn;
    type Owner = String;
    type By = String;
    type Held = String;
    type Key = Key;
    type Contents = packing::Contents;
    type Piece = packing::Piece;
    type Part = Part;
    type Entry = Entry;
    type Summary = packing::Summary;
    type Accounts = ToyAccounts;
    type Source = Notes;
    type Shelf = ToyShelf;
    type Packing = ToyPacking;
    type Store = MemoryStore<Toy>;
    type Requests = Counted;
    type Clock = ToyClock;
}

pub struct ToyAccounts {
    pub faults: Broken,
    now: Mutex<WhoIsIn<SignedIn>>,
}

impl ToyAccounts {
    pub fn set(&self, now: WhoIsIn<SignedIn>) {
        *self.now.lock().unwrap() = now;
    }
}

impl Accounts<Toy> for ToyAccounts {
    async fn current(&self) -> WhoIsIn<SignedIn> {
        let now = self.now.lock().unwrap().clone();
        let broken = Why::Host("unreadable");
        let answer = self.faults.call(broken, broken, || Ok(now)).await;
        answer.unwrap_or_else(WhoIsIn::CantTell)
    }
}

#[derive(Default)]
pub struct Counted {
    device: String,
    next: AtomicU64,
}

impl Requests for Counted {
    fn new_id(&self) -> Option<Id> {
        let next = self.next.fetch_add(1, Ordering::SeqCst);
        Id::new(format!("{}-{next}", self.device)).ok()
    }
}

/// Its time is moved by hand, and its waits follow tokio's.
pub struct ToyClock(AtomicU64);

impl ToyClock {
    pub fn advance(&self, by: Duration) {
        self.0.fetch_add(by.as_millis() as u64, Ordering::SeqCst);
    }

    pub fn step_back(&self, by: Duration) {
        self.0.fetch_sub(by.as_millis() as u64, Ordering::SeqCst);
    }
}

impl Clock for ToyClock {
    fn now_ms(&self) -> u64 {
        self.0.load(Ordering::SeqCst)
    }

    async fn sleep(&self, wait: Duration) {
        tokio::time::sleep(wait).await;
    }
}

/// One device with its own store and notes, before a shelf that others share.
pub struct World {
    pub ports: Ports<Toy>,
}

impl std::ops::Deref for World {
    type Target = Ports<Toy>;

    fn deref(&self) -> &Ports<Toy> {
        &self.ports
    }
}

impl World {
    pub fn new() -> Self {
        let notes = Arc::new(Notes::default());
        let packing = Arc::new(ToyPacking::new(notes.clone()));
        let shelf = Arc::new(ToyShelf::new(ME, packing.locks()));
        Self::on(DESK, shelf, notes, packing)
    }

    /// Another device of the same account.
    pub fn beside(&self, device: &str) -> Self {
        let notes = Arc::new(Notes::default());
        let packing = Arc::new(self.packing.beside(notes.clone()));
        Self::on(device, self.shelf.clone(), notes, packing)
    }

    fn on(
        device: &str,
        shelf: Arc<ToyShelf>,
        source: Arc<Notes>,
        packing: Arc<ToyPacking>,
    ) -> Self {
        let accounts = ToyAccounts {
            faults: Broken::default(),
            now: Mutex::new(WhoIsIn::SignedIn(signed_in(ME, device))),
        };
        let requests = Counted {
            device: device.to_owned(),
            next: AtomicU64::default(),
        };
        Self {
            ports: Ports {
                accounts: Arc::new(accounts),
                source,
                shelf,
                packing,
                store: Arc::new(MemoryStore::default()),
                requests: Arc::new(requests),
                clock: Arc::new(ToyClock(AtomicU64::new(1_000))),
            },
        }
    }

    pub fn publisher(&self) -> Publisher<Toy> {
        Publisher::new(self.ports.clone(), Settings::default())
    }

    pub fn reader(&self) -> ShelfReader<Toy, ToyPacking> {
        self.reader_with(ReadSettings {
            most_bytes: 6,
            ..ReadSettings::default()
        })
    }

    pub fn reader_with(&self, settings: ReadSettings) -> ShelfReader<Toy, ToyPacking> {
        ShelfReader::new(self.ports.clone(), self.packing.clone(), settings)
    }
}
