//! A desk publishes its notes to a shelf that only sees sealed bytes. The first
//! answer is lost, a note changes, another goes, a laptop seals the rest with a new
//! key and reads it, and the desk signs out. Prints one JSON line.

#[path = "../tests/publishing/toy/mod.rs"]
mod toy;

use nessa_sync::broken::Fault;
use nessa_sync::publishing::application::{Left, Turn};
use std::time::Duration;
use toy::{id, place, signed_in, World, DESK, LAPTOP, ME, PERSON};

type Publisher = nessa_sync::publishing::application::Publisher<toy::Toy>;

/// Works until nothing is left. Returns how often it had to come back.
async fn settle(publisher: &Publisher) -> usize {
    let mut came_back = 0;
    while !matches!(publisher.work().await, Turn::Rest(rest) if rest > Duration::ZERO) {
        came_back += 1;
    }
    came_back
}

fn says(world: &World, note: &str) -> Option<u64> {
    let entry = world.shelf.entry_at(DESK, note)?;
    Some(entry.entry.contents.change)
}

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let desk = World::new();
    let publisher = desk.publisher();
    let by = "a person".to_owned();
    desk.source.write(PERSON, "plan", "first");
    desk.source.write(PERSON, "draft", "words");
    publisher
        .turn_on(&by, &id("turn-on"), &PERSON.to_owned())
        .await
        .expect("turned on");
    desk.shelf.faults.break_next(1, Fault::LoseAnswer);
    let came_back = settle(&publisher).await;
    let published = desk.shelf.held();

    desk.source.write(PERSON, "plan", "second");
    desk.source.delete("draft");
    settle(&publisher).await;
    let plan = says(&desk, "plan").expect("the plan is there");
    let draft_is_there = says(&desk, "draft").is_some();

    let other = desk.beside(LAPTOP);
    let laptop = other.publisher();
    let before = desk.shelf.entry_at(DESK, "plan").expect("an entry").entry;
    let newer = desk.packing.new_version(&before.key.name);
    laptop
        .reseal(&place(DESK, "plan"), &before.key, &newer)
        .await
        .expect("sealed again");
    let after = desk.shelf.entry_at(DESK, "plan").expect("an entry").entry;

    let reader = other.reader();
    let shared_by = id(DESK);
    let page = reader.list(&shared_by, None).await.expect("a list");
    let (listed, newest) = page.rows.first().expect("the plan");
    let version = usize::try_from(*newest).expect("a version") - 1;
    let read = reader.read(&shared_by, &listed.place.item, &version, 0);
    let read = String::from_utf8(read.await.expect("its text")).expect("words");

    let left = publisher.leave(&signed_in(ME, DESK), Some(&by)).await;
    println!(
        "{{\"came_back\":{came_back},\"published\":{published},\"plan_says\":{plan},\
         \"draft_is_there\":{draft_is_there},\"key_version\":{},\"laptop_reads\":\"{read}\",\"stopped\":{},\"left_on_shelf\":{}}}",
        after.key.version,
        left == Left::Stopped,
        desk.shelf.held()
    );
}
