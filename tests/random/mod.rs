//! Seeded runs. `FROM` is the first seed and `MANY` how many. A failure names its seeds,
//! and `FROM` with one of them and `MANY=1` shows what happened in it. Not with release
//! builds of Rust 1.97.0, which compare some values wrongly.

use std::future::Future;
use std::panic::{catch_unwind, AssertUnwindSafe};

pub struct Dice(u64);

impl Dice {
    fn new(seed: u64) -> Self {
        Self(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1)
    }

    /// A number below `sides`.
    pub fn roll(&mut self, sides: usize) -> usize {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        usize::try_from((self.0 >> 11) % sides as u64).unwrap()
    }

    pub fn one_in(&mut self, sides: usize) -> bool {
        self.roll(sides) == 0
    }

    pub fn pick<'a, T>(&mut self, all: &'a [T]) -> &'a T {
        &all[self.roll(all.len())]
    }
}

fn number(name: &str, usual: u64) -> u64 {
    std::env::var(name).map_or(usual, |given| given.parse().unwrap())
}

/// Runs `one` with each seed on a clock that stands still, up to the fifth bad one.
pub fn every_seed<R: Future<Output = ()>>(one: impl Fn(u64, Dice) -> R) {
    let (from, many) = (number("FROM", 1), number("MANY", 200));
    let runs = |seed: &u64| {
        let run = || {
            let mut runtime = tokio::runtime::Builder::new_current_thread();
            let runtime = runtime.enable_time().start_paused(true).build().unwrap();
            runtime.block_on(one(*seed, Dice::new(*seed)));
        };
        catch_unwind(AssertUnwindSafe(run)).is_err()
    };
    let bad: Vec<u64> = (from..from + many).filter(runs).take(5).collect();
    assert!(bad.is_empty(), "bad seeds: {bad:?}");
}
