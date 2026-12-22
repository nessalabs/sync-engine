use crate::toy::{id, signed_in, SignedIn, Toy, World, DESK, ME, PERSON};
use nessa_sync::broken::Fault;
use nessa_sync::publishing::application::{
    Cause, ItemSource, Left, Packing, PublisherStore, Turn, WhoIsIn, Why,
};
use nessa_sync::publishing::domain::{Item, ItemStep, Phase};
use std::sync::Arc;
use std::time::Duration;
use tokio::task::JoinHandle;

pub type Publisher = nessa_sync::publishing::application::Publisher<Toy>;

pub const SEVEN_HOURS: Duration = Duration::from_secs(7 * 60 * 60);

pub fn by() -> String {
    "somebody".into()
}

impl World {
    /// The change this device's entry says.
    pub fn says(&self, item: &str) -> Option<u64> {
        let entry = self.shelf.entry_at(DESK, item);
        entry.map(|one| one.entry.contents.change)
    }

    pub fn revision(&self, item: &str) -> Option<u64> {
        self.shelf.entry_at(DESK, item).map(|one| one.revision)
    }

    /// Opens one version as another device of the account does.
    pub fn version(&self, item: &str, version: usize) -> Vec<u8> {
        let place = crate::toy::place(DESK, item);
        let parts = self.shelf.sealed_version(DESK, item, version);
        let open = |(part, sealed): (crate::toy::Part, Vec<u8>)| {
            self.packing.open_part(&part.key, &place, &part, &sealed)
        };
        parts
            .into_iter()
            .flat_map(|one| open(one).unwrap())
            .collect()
    }

    pub async fn phase(&self) -> Phase {
        let standings = self.store.standings().await.unwrap();
        let mine = standings.iter().find(|one| one.account == id(ME));
        mine.map_or(Phase::Off, |one| one.phase)
    }

    pub async fn item(&self, item: &str) -> Item<String> {
        self.store.item(&id(ME), &id(item)).await.unwrap()
    }

    /// Whether nothing is left to do for an item.
    pub async fn is_done(&self, item: &str) -> bool {
        let owner = PERSON.to_owned();
        let change = self
            .source
            .change_of(&id(ME), &owner, &id(item))
            .await
            .unwrap();
        let kept = self.item(item).await;
        kept.next(change) == ItemStep::Rest && kept.fact.trouble.is_none()
    }

    /// What is on record, as "item cause", with "-" for a standing.
    pub fn causes(&self) -> Vec<(String, Cause)> {
        let events = self.store.events().into_iter();
        events
            .map(|one| {
                let item = one.item.map_or("-".into(), |item| item.as_str().to_owned());
                (item, one.cause)
            })
            .collect()
    }

    pub fn signs_in(&self, publisher: &Publisher, session: Option<SignedIn>) {
        let now = session.map_or(WhoIsIn::Nobody, WhoIsIn::SignedIn);
        self.accounts.set(now);
        publisher.sign_in_changed();
    }

    pub async fn signs_out(&self, publisher: &Publisher) -> Left {
        let left = leaves(publisher).await;
        self.signs_in(publisher, None);
        left
    }
}

pub async fn leaves(publisher: &Publisher) -> Left {
    publisher.leave(&signed_in(ME, DESK), Some(&by())).await
}

pub async fn turn_on(publisher: &Publisher, request: &str) -> Result<Phase, Why> {
    let owner = PERSON.to_owned();
    publisher.turn_on(&by(), &id(request), &owner).await
}

pub async fn turn_off(publisher: &Publisher, request: &str) -> Result<Phase, Why> {
    publisher.turn_off(&by(), &id(request)).await
}

pub fn is_at_rest(turn: Turn) -> bool {
    matches!(turn, Turn::Rest(rest) if rest > Duration::ZERO)
}

pub async fn settle(publisher: &Publisher) {
    for _ in 0..40 {
        if is_at_rest(publisher.work().await) {
            return;
        }
    }
    panic!("the publisher did not settle");
}

pub async fn publishes(world: &World) -> Arc<Publisher> {
    let publisher = Arc::new(world.publisher());
    turn_on(&publisher, "ask-on").await.unwrap();
    settle(&publisher).await;
    publisher
}

pub fn runs(publisher: &Arc<Publisher>) -> JoinHandle<()> {
    let publisher = publisher.clone();
    tokio::spawn(async move { publisher.run().await })
}

pub async fn a_moment() {
    tokio::time::sleep(Duration::from_millis(100)).await;
}

/// Waits until a stand-in was called more than `calls` times.
pub async fn until_called(faults: &nessa_sync::broken::Broken, calls: usize) {
    while faults.calls() <= calls {
        tokio::task::yield_now().await;
    }
}

pub const LOST: [Fault; 3] = [Fault::Refuse, Fault::LoseAnswer, Fault::ArriveLate];

/// Bytes whose parts are all different, also from those of another `kind`.
pub fn bytes(kind: u8, many: u8) -> Vec<u8> {
    (0..many)
        .map(|at| kind.wrapping_mul(61).wrapping_add(at))
        .collect()
}
