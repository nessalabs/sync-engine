//! Checks a host's store against what the publisher rests on.

use crate::publishing::application::{
    Ask, Asked, Cause, Changed, Facts, Host, Place, PublisherStore, Record, Refused, StoreProblem,
    Why,
};
use crate::publishing::domain::{Fact, Id, Item, Phase, Standing, There, Trouble};
use std::fmt::Debug;
use std::time::Duration;

const REMEMBERED: Duration = Duration::from_secs(60);

/// Values of the host's own types to check its store with.
#[derive(Clone, Debug)]
pub struct StoreSamples<H: Host> {
    /// Whose items.
    pub owner: H::Owner,
    /// Who asks.
    pub by: H::By,
    /// Something held for an item.
    pub held: H::Held,
}

fn id(text: &str) -> Id {
    Id::new(text).expect("a short id")
}

#[track_caller]
fn same<T: Debug + PartialEq>(what: &str, left: T, right: T) {
    assert_eq!(left, right, "{what}");
}

struct Check<'a, H: Host> {
    store: &'a H::Store,
    samples: &'a StoreSamples<H>,
}

type Saved = Result<u64, StoreProblem>;

impl<H: Host> Check<'_, H> {
    fn asked(&self, request: &str, account: &str, what: Ask) -> Asked<H::By> {
        Asked {
            by: self.samples.by.clone(),
            request: id(request),
            account: id(account),
            what,
        }
    }

    async fn standing(&self, account: &str) -> Standing<H::Owner> {
        let all = self.store.standings().await.expect("standings");
        all.into_iter()
            .find(|one| one.account == id(account))
            .unwrap_or_else(|| Standing::off(id(account)))
    }

    async fn item(&self, account: &str, item: &str) -> Item<H::Held> {
        let read = self.store.item(&id(account), &id(item)).await;
        read.expect("an item")
    }

    async fn stand(
        &self,
        before: u64,
        to: Standing<H::Owner>,
        facts: Facts,
        asked: Option<Asked<H::By>>,
    ) -> Saved {
        let record = Record {
            cause: Cause::Asked,
            by: Some(self.samples.by.clone()),
            asked,
        };
        let change = Changed {
            before,
            to,
            record: Some(record),
            at_ms: 1_000,
        };
        self.store.change_standing(change, facts).await
    }

    async fn write(&self, account: &str, run: u64, before: u64, to: Item<H::Held>) -> Saved {
        let change = Changed {
            before,
            to,
            record: None,
            at_ms: 1_000,
        };
        self.store.write_item(&id(account), run, change).await
    }

    /// Writes an item that isn't there yet, under run 1.
    async fn add(&self, account: &str, to: Item<H::Held>) -> u64 {
        let before = self.item(account, to.id.as_str()).await;
        assert!(before.is_empty(), "it isn't there yet");
        let version = self.write(account, 1, before.version, to).await;
        version.expect("an item")
    }

    fn maybe(&self, item: &str) -> Item<H::Held> {
        Item {
            held: Some(self.samples.held.clone()),
            fact: Fact::default().before_sending(),
            ..Item::unknown(id(item))
        }
    }

    /// Turns an account on under this run.
    async fn turn_on(&self, account: &str, run: u64) {
        let off = self.standing(account).await;
        let before = off.version;
        let on = off
            .turned_on(self.samples.owner.clone(), id("start"), 5, REMEMBERED)
            .expect("it is off")
            .started(run);
        self.stand(before, on, Facts::ForgetWhatTheySay, None)
            .await
            .expect("turned on");
    }

    async fn turn_off(&self, account: &str) {
        let on = self.standing(account).await;
        let before = on.version;
        self.stand(before, on.stopped(), Facts::ForgetEntries, None)
            .await
            .expect("turned off");
    }

    async fn standings_are_kept_whole(&self) {
        same(
            "nobody published yet",
            self.store.standings().await,
            Ok(vec![]),
        );
        let off = Standing::off(id("one"));
        let owner = self.samples.owner.clone();
        let starting = off
            .turned_on(owner, id("start"), 5, REMEMBERED)
            .expect("it is off");
        let asked = self.asked("ask-1", "one", Ask::TurnOn);
        same(
            "a new request",
            self.store.was_asked(&asked).await,
            Ok(false),
        );
        let first = self
            .stand(0, starting.clone(), Facts::Keep, Some(asked.clone()))
            .await
            .expect("a first standing");
        let kept = Standing {
            version: first,
            ..starting.clone()
        };
        same("every field comes back", self.standing("one").await, kept);
        same(
            "the request is saved with it",
            self.store.was_asked(&asked).await,
            Ok(true),
        );
        let other = self.asked("ask-1", "one", Ask::TurnOff);
        same(
            "its id for something else",
            self.store.was_asked(&other).await,
            Err(StoreProblem::RequestReused),
        );
        let late = self.asked("ask-2", "one", Ask::TurnOff);
        same(
            "a change made from an older version",
            self.stand(0, starting.clone(), Facts::Keep, Some(late.clone()))
                .await,
            Err(StoreProblem::Moved),
        );
        same(
            "its request isn't saved either",
            self.store.was_asked(&late).await,
            Ok(false),
        );
        let reused = self
            .stand(first, starting.clone().started(4), Facts::Keep, Some(other))
            .await;
        assert!(reused.is_err(), "a reused id changes nothing");
        same("nothing changed", self.standing("one").await.version, first);
        let on = starting.started(4);
        for phase in [Phase::On, Phase::Stopping] {
            let from = self.standing("one").await;
            let to = Standing {
                phase,
                ..on.clone()
            };
            let version = self
                .stand(from.version, to.clone(), Facts::Keep, None)
                .await;
            let version = version.expect("a next standing");
            assert!(version > from.version, "versions go up");
            same(
                "it comes back",
                self.standing("one").await,
                Standing { version, ..to },
            );
        }
    }

    async fn items_are_written_over_what_was_read(&self) {
        same(
            "not known",
            self.item("two", "a").await,
            Item::unknown(id("a")),
        );
        same(
            "nothing is written while publishing is off",
            self.write("two", 1, 0, self.maybe("a")).await,
            Err(StoreProblem::Moved),
        );
        self.turn_on("two", 7).await;
        same(
            "nor under another run",
            self.write("two", 6, 0, self.maybe("a")).await,
            Err(StoreProblem::Moved),
        );
        let trouble = Some(Trouble::Full { change: 9 });
        let facts = [
            self.maybe("a").fact,
            self.maybe("a").fact,
            Fact::default().sent(3),
            Fact::default()
                .sent(3)
                .before_removing()
                .troubled(Trouble::NotRemoved),
            Fact::default().troubled(Trouble::Failed { change: 4 }),
            Fact {
                there: There::Leaving,
                says: Some(2),
                trouble,
                again: true,
            },
        ];
        let first = self.item("two", "a").await.version;
        let mut before = first;
        for fact in facts {
            let to = Item {
                fact,
                ..self.maybe("a")
            };
            let version = self.write("two", 7, before, to.clone()).await;
            let version = version.expect("an item");
            assert!(version > before, "a write that says the same counts too");
            same(
                "every field comes back",
                self.item("two", "a").await,
                Item { version, ..to },
            );
            same(
                "the version before is over",
                self.write("two", 7, before, self.maybe("a")).await,
                Err(StoreProblem::Moved),
            );
            before = version;
        }
        let gone = self.write("two", 7, before, Item::unknown(id("a"))).await;
        let gone = gone.expect("forgotten");
        assert!(gone > before, "forgetting counts too");
        same(
            "nothing is known",
            self.item("two", "a").await.is_empty(),
            true,
        );
        same(
            "a late write made before it was forgotten",
            self.write("two", 7, before, self.maybe("a")).await,
            Err(StoreProblem::Moved),
        );
        same(
            "a late write made before it was ever known",
            self.write("two", 7, first, self.maybe("a")).await,
            Err(StoreProblem::Moved),
        );
        let now = self.item("two", "a").await.version;
        let back = self.write("two", 7, now, self.maybe("a")).await;
        assert!(
            back.expect("known again") > gone,
            "versions never start over"
        );
    }

    async fn pages_are_in_order(&self) {
        self.turn_on("three", 1).await;
        self.turn_on("three-more", 1).await;
        for name in ["b", "a-b", "B", "é", "a", "a b"] {
            for account in ["three", "three-more"] {
                self.add(account, self.maybe(name)).await;
            }
        }
        let mut sorted: Vec<Id> = ["b", "a-b", "B", "é", "a", "a b"].map(id).to_vec();
        sorted.sort();
        let mut after = None;
        for expected in sorted.chunks(4) {
            let page = self.store.items(&id("three"), after.as_ref(), 4).await;
            let ids: Vec<Id> = page
                .expect("a page")
                .into_iter()
                .map(|one| one.id)
                .collect();
            same("a page in the order of ids", ids.as_slice(), expected);
            after = ids.last().cloned();
        }
    }

    async fn standings_change_their_items(&self) {
        self.turn_on("four", 1).await;
        self.turn_on("five", 1).await;
        let said = Fact::default()
            .sent(3)
            .troubled(Trouble::Full { change: 4 });
        let with_held = Item {
            fact: said,
            ..self.maybe("a")
        };
        let with_nothing = Item {
            held: None,
            ..with_held.clone()
        };
        let version = self.add("four", with_held.clone()).await;
        let other = self.add("five", with_held.clone()).await;
        let on = self.standing("four").await;
        self.stand(on.version, on.clone(), Facts::Keep, None)
            .await
            .expect("kept");
        same("kept", self.item("four", "a").await.fact, said);
        let on = self.standing("four").await;
        self.stand(on.version, on.clone(), Facts::ForgetWhatTheySay, None)
            .await
            .expect("forgotten");
        let after = self.item("four", "a").await;
        same("it may still be there", after.fact, self.maybe("a").fact);
        same("what is held stays", &after.held, &with_held.held);
        same(
            "a write from before",
            self.write("four", 1, version, with_held.clone()).await,
            Err(StoreProblem::Moved),
        );
        let another = Item {
            id: id("b"),
            ..with_nothing
        };
        self.add("four", another).await;
        self.turn_off("four").await;
        let after = self.item("four", "a").await;
        same("nothing is there", after.fact, Fact::default());
        same(
            "what is held outlives it",
            after.held,
            with_held.held.clone(),
        );
        same(
            "nothing is left of the other",
            self.item("four", "b").await.is_empty(),
            true,
        );
        same(
            "another account's",
            self.item("five", "a").await,
            Item {
                version: other,
                ..with_held
            },
        );
    }

    async fn what_was_seen_never_goes_back(&self) {
        let place = |account: &str, device: &str| Place {
            account: id(account),
            device: id(device),
            item: id("a"),
        };
        let mine = place("six", "desk");
        for (revision, newest) in [(3, true), (3, true), (2, false), (5, true), (4, false)] {
            let saw = self.store.saw(&mine, revision).await;
            same("whether it is the newest", saw, Ok(newest));
        }
        self.turn_on("six", 1).await;
        self.turn_off("six").await;
        let ids = [id("a"), id("b")];
        let seen = self.store.seen(&mine.account, &mine.device, &ids).await;
        same("the newest of each", seen, Ok(vec![(id("a"), 5)]));
        for other in [place("six", "laptop"), place("seven", "desk")] {
            let seen = self.store.seen(&other.account, &other.device, &ids).await;
            same("another place", seen, Ok(vec![]));
        }
    }

    async fn refusals_are_taken(&self) {
        for asked in [None, Some((self.samples.by.clone(), Ask::TurnOn))] {
            for account in [None, Some(id("eight"))] {
                let refused = Refused {
                    account,
                    asked: asked.clone(),
                    why: Why::Host("vault_locked"),
                    at_ms: 1_000,
                };
                same("a refusal", self.store.refused(refused).await, Ok(()));
            }
        }
    }
}

/// Runs a host's store through everything that [`PublisherStore`] asks of it. The
/// store has to be new and empty. How the host shows its records is its own to test.
///
/// # Panics
/// At the first thing that isn't so.
pub async fn check_store<H: Host>(store: &H::Store, samples: &StoreSamples<H>) {
    let check = Check { store, samples };
    check.standings_are_kept_whole().await;
    check.items_are_written_over_what_was_read().await;
    check.pages_are_in_order().await;
    check.standings_change_their_items().await;
    check.what_was_seen_never_goes_back().await;
    check.refusals_are_taken().await;
}
