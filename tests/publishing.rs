//! The publisher against a small host that can fail at every call.

#[path = "random/mod.rs"]
mod random;
#[path = "publishing/toy/mod.rs"]
mod toy;

#[path = "publishing/helpers.rs"]
mod helpers;

#[path = "publishing/anything.rs"]
mod anything;
#[path = "publishing/asking.rs"]
mod asking;
#[path = "publishing/breaking.rs"]
mod breaking;
#[path = "publishing/decisions.rs"]
mod decisions;
#[path = "publishing/following.rs"]
mod following;
#[path = "publishing/leaving.rs"]
mod leaving;
#[path = "publishing/reading.rs"]
mod reading;
#[path = "publishing/resealing.rs"]
mod resealing;
#[path = "publishing/store.rs"]
mod store;
