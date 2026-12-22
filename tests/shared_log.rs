//! One log changed by many people, with a store and access that can fail at any call.

#[path = "random/mod.rs"]
mod random;

#[path = "shared_log/access.rs"]
mod access;
#[path = "shared_log/anything.rs"]
mod anything;
#[path = "shared_log/appending.rs"]
mod appending;
#[path = "shared_log/breaking.rs"]
mod breaking;
#[path = "shared_log/carrying.rs"]
mod carrying;
#[path = "shared_log/changing.rs"]
mod changing;
#[path = "shared_log/limits.rs"]
mod limits;
#[path = "shared_log/merges.rs"]
mod merges;
#[path = "shared_log/opening.rs"]
mod opening;
#[path = "shared_log/outside.rs"]
mod outside;
#[path = "shared_log/room.rs"]
mod room;
#[path = "shared_log/world.rs"]
mod world;
