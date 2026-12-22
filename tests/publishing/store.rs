use crate::toy::Toy;
use nessa_sync::publishing::infrastructure::{check_store, MemoryStore, StoreSamples};

#[tokio::test]
async fn the_store_in_memory_does_what_every_store_must() {
    let samples = StoreSamples {
        owner: "somebody".into(),
        by: "a person".into(),
        held: "a key's name".into(),
    };
    check_store::<Toy>(&MemoryStore::default(), &samples).await;
}
