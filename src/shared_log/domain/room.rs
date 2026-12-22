/// Where a room is: how often it started over, and the last number there.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct RoomPlace {
    /// The room's generation. The first is 1.
    pub generation: u64,
    /// The last change taken, 0 for none.
    pub order: u64,
}

/// What a room says when it is joined.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Welcome {
    /// Its generation now.
    pub generation: u64,
    /// Whether it says that what was held before doesn't count.
    pub start_over: bool,
    /// The last change that the saved copy it gives stands for, if it gives one.
    pub saved: Option<u64>,
    /// The number before the first change it will give.
    pub after: u64,
    /// Its last number now.
    pub head: u64,
}

impl Welcome {
    /// Whether nothing is missing for a reader who has every change up to `held`. A room
    /// that lost what it hadn't saved starts over above 0 without a copy. That is right
    /// in any generation but the first, for a reader who holds nothing.
    pub fn adds_up(&self, held: u64) -> bool {
        let starts_at = match self.saved {
            Some(through) => through,
            None if held == 0 && self.generation > 1 => self.after,
            None => held,
        };
        self.generation > 0 && self.after == starts_at && self.after <= self.head
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct Contradiction;

/// What to do first after joining.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Start {
    /// Open the saved copy, and say how that went.
    Load,
    /// Take the changes that come.
    Read,
}

/// What a numbered change is to the carrier.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Next {
    /// The next one. Take it.
    Take,
    /// It was taken before.
    Known,
    /// One before it is missing. Join again.
    Gap,
}

/// Why the room's content has to be replaced with the log's.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub enum WhyReplace {
    /// The room holds something that the log can't take or nobody can open.
    Unfit,
    /// Both hold different content under the same numbers.
    Differs,
    /// A change is too large to send.
    TooLarge,
}

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
enum Phase {
    Away,
    Loading { through: u64, head: u64 },
    Reading { head: u64 },
}

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
enum Ours {
    Nothing,
    Kept,
    Sent,
}

/// Which changes of a room were taken, and whether one of ours waits for its number.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub(crate) struct Numbers {
    generation: u64,
    held: u64,
    phase: Phase,
    ours: Ours,
    replace: Option<WhyReplace>,
}

impl Numbers {
    pub(crate) const fn new() -> Self {
        Self {
            generation: 0,
            held: 0,
            phase: Phase::Away,
            ours: Ours::Nothing,
            replace: None,
        }
    }

    pub(crate) fn place(&self) -> Option<RoomPlace> {
        (self.generation > 0).then_some(RoomPlace {
            generation: self.generation,
            order: self.held,
        })
    }

    /// Answers whether what was held before still counts, too.
    pub(crate) fn joined(&mut self, welcome: Welcome) -> Result<(Start, bool), Contradiction> {
        let is_new = welcome.start_over || self.generation != welcome.generation;
        let held = if is_new { 0 } else { self.held };
        if self.phase != Phase::Away || !welcome.adds_up(held) {
            return Err(Contradiction);
        }
        if is_new {
            *self = Self {
                generation: welcome.generation,
                ..Self::new()
            };
        }
        let head = welcome.head;
        let start = if let Some(through) = welcome.saved {
            self.phase = Phase::Loading { through, head };
            Start::Load
        } else {
            self.held = welcome.after;
            self.phase = Phase::Reading { head };
            Start::Read
        };
        Ok((start, !is_new))
    }

    pub(crate) fn is_loading(&self) -> bool {
        matches!(self.phase, Phase::Loading { .. })
    }

    /// The copy stands for all before it, so what didn't fit there doesn't count.
    pub(crate) fn loaded(&mut self, fits: bool) {
        if let Phase::Loading { through, head } = self.phase {
            self.held = through;
            self.replace = (!fits).then_some(WhyReplace::Unfit);
            self.phase = Phase::Reading { head };
        }
    }

    pub(crate) fn next(&self, order: u64) -> Next {
        match self.phase {
            Phase::Reading { .. } if order <= self.held => Next::Known,
            Phase::Reading { .. } if self.held.checked_add(1) == Some(order) => Next::Take,
            _ => Next::Gap,
        }
    }

    pub(crate) fn took(&mut self, order: u64, fits: bool) {
        if let Phase::Reading { head } = self.phase {
            self.held = order;
            self.phase = Phase::Reading {
                head: head.max(order),
            };
            if !fits {
                self.replace = Some(WhyReplace::Unfit);
            }
        }
    }

    pub(crate) fn must_replace(&mut self, why: WhyReplace) {
        self.replace.get_or_insert(why);
    }

    pub(crate) fn is_at_the_end(&self) -> bool {
        matches!(self.phase, Phase::Reading { head } if head == self.held)
    }

    pub(crate) fn may_make(&self) -> bool {
        self.is_at_the_end() && self.replace.is_none() && self.ours == Ours::Nothing
    }

    pub(crate) fn made(&mut self) {
        self.ours = Ours::Kept;
    }

    /// Whether our change goes out now.
    pub(crate) fn sends(&mut self) -> bool {
        let sends = self.is_at_the_end() && self.replace.is_none() && self.ours == Ours::Kept;
        if sends {
            self.ours = Ours::Sent;
        }
        sends
    }

    pub(crate) fn not_placed(&mut self) {
        if self.ours == Ours::Sent {
            self.ours = Ours::Kept;
        }
    }

    pub(crate) fn answered(&mut self) {
        self.ours = Ours::Nothing;
    }

    /// The number a copy of the mirror stands for.
    pub(crate) fn copies(&self) -> Option<u64> {
        let is_reading = matches!(self.phase, Phase::Reading { .. });
        let is_exact = matches!(self.replace, None | Some(WhyReplace::TooLarge));
        (is_reading && is_exact && self.held > 0).then_some(self.held)
    }

    pub(crate) fn replaces(&self) -> Option<WhyReplace> {
        self.replace.filter(|_| self.is_at_the_end())
    }

    pub(crate) fn left(&mut self) {
        self.phase = Phase::Away;
        self.not_placed();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashSet;

    const MOST: u64 = 3;

    #[derive(Clone, Copy, Debug)]
    enum Step {
        Joined(Welcome),
        Loaded(bool),
        Took(u64, bool),
        Made,
        Sends,
        NotPlaced,
        Answered,
        MustReplace,
        Left,
    }

    fn welcomes() -> impl Iterator<Item = Welcome> {
        let saved = [None, Some(0), Some(1), Some(2), Some(3)];
        let small = |bits: u64, at: u32| bits / (MOST + 1).pow(at) % (MOST + 1);
        (0..(MOST + 1).pow(3)).flat_map(move |bits| {
            [false, true].into_iter().flat_map(move |start_over| {
                saved.into_iter().map(move |saved| Welcome {
                    generation: small(bits, 0),
                    start_over,
                    saved,
                    after: small(bits, 1),
                    head: small(bits, 2),
                })
            })
        })
    }

    fn steps() -> Vec<Step> {
        let mut steps: Vec<Step> = welcomes().map(Step::Joined).collect();
        for fits in [false, true] {
            steps.push(Step::Loaded(fits));
            steps.extend((0..=MOST).map(|order| Step::Took(order, fits)));
        }
        steps.extend([
            Step::Made,
            Step::Sends,
            Step::NotPlaced,
            Step::Answered,
            Step::MustReplace,
            Step::Left,
        ]);
        steps
    }

    /// Does one step as the carrier does it: only what it may.
    fn after(mut now: Numbers, step: Step) -> Option<Numbers> {
        match step {
            Step::Joined(welcome) => {
                let before = now;
                let Ok((start, still_counts)) = now.joined(welcome) else {
                    assert_eq!(now, before);
                    return None;
                };
                joins(before, now, welcome, start, still_counts);
            }
            Step::Loaded(fits) if now.is_loading() => {
                let Phase::Loading { through, .. } = now.phase else {
                    return None;
                };
                now.loaded(fits);
                assert_eq!(now.held, through);
                assert_eq!(now.replace.is_none(), fits, "nothing from before counts");
            }
            Step::Took(order, fits) if now.next(order) == Next::Take => {
                let before = now;
                now.took(order, fits);
                assert_eq!(now.held, before.held + 1);
                assert_eq!(now.next(order), Next::Known);
                assert_eq!(now.ours, before.ours);
                if !fits {
                    assert_eq!((now.copies(), now.may_make()), (None, false));
                }
                if before.replace == Some(WhyReplace::Unfit) {
                    assert_eq!(now.replace, before.replace);
                }
            }
            Step::Made if now.may_make() => {
                now.made();
                assert!(!now.may_make(), "one at a time");
            }
            Step::Sends => {
                let before = now;
                if now.sends() {
                    assert!(before.is_at_the_end() && before.replace.is_none());
                    let mut again = now;
                    assert!(!again.sends(), "it is on its way");
                } else {
                    assert_eq!(now, before);
                }
            }
            Step::NotPlaced => now.not_placed(),
            Step::Answered => now.answered(),
            Step::MustReplace if now.is_at_the_end() => now.must_replace(WhyReplace::Differs),
            Step::Left => {
                now.left();
                assert_eq!(now.place().is_some(), now.generation > 0);
            }
            _ => return None,
        }
        Some(now)
    }

    fn joins(before: Numbers, now: Numbers, welcome: Welcome, start: Start, still_counts: bool) {
        assert_eq!(before.phase, Phase::Away);
        assert!(now.generation == welcome.generation && welcome.generation > 0);
        let is_same = !welcome.start_over && before.generation == welcome.generation;
        assert_eq!(still_counts, is_same);
        assert_eq!(start == Start::Load, welcome.saved.is_some());
        if is_same {
            assert_eq!((now.ours, now.replace), (before.ours, before.replace));
        } else {
            assert_eq!((now.ours, now.replace), (Ours::Nothing, None));
        }
        let held = if is_same { before.held } else { 0 };
        if start == Start::Load {
            assert_eq!(now.held, held, "not before it is loaded");
        } else {
            assert_eq!(now.held, welcome.after);
            assert!(held == welcome.after || (held == 0 && welcome.generation > 1));
        }
    }

    fn holds(now: &Numbers) {
        let is_reading = matches!(now.phase, Phase::Reading { .. });
        let can = now.may_make() || now.replaces().is_some() || now.clone().sends();
        assert!(!can || now.is_at_the_end(), "{now:?}");
        assert!(now.ours != Ours::Sent || is_reading, "{now:?}");
        assert!(!(now.may_make() && now.replaces().is_some()), "{now:?}");
        assert!(now.copies().is_none() || is_reading, "{now:?}");
        assert!(now.copies().is_none_or(|through| through == now.held));
        assert_eq!(now.place().is_none(), now.generation == 0);
        if let Phase::Reading { head } = now.phase {
            assert!(now.held <= head, "{now:?}");
        } else {
            assert!((0..=MOST + 1).all(|order| now.next(order) == Next::Gap));
        }
    }

    #[test]
    fn every_order_of_steps_with_small_numbers_adds_up() {
        let steps = steps();
        let mut seen = HashSet::from([Numbers::new()]);
        let mut open = vec![Numbers::new()];
        while let Some(now) = open.pop() {
            holds(&now);
            for step in &steps {
                if let Some(next) = after(now, *step) {
                    if seen.insert(next) {
                        open.push(next);
                    }
                }
            }
        }
        assert!(seen.len() > 200, "{}", seen.len());
        let has = |what: fn(&Numbers) -> bool| seen.iter().any(what);
        assert!(has(|now| now.ours == Ours::Sent && now.replace.is_some()));
        assert!(has(|now| now.phase == Phase::Away && now.ours == Ours::Kept));
        assert!(!has(|now| now.copies().is_some() && now.replace.is_some()));
    }

    #[test]
    fn the_last_number_there_is_has_none_after_it() {
        let mut now = Numbers::new();
        let welcome = Welcome {
            generation: 2,
            start_over: true,
            saved: None,
            after: u64::MAX,
            head: u64::MAX,
        };
        assert_eq!(now.joined(welcome), Ok((Start::Read, false)));
        assert_eq!(now.next(u64::MAX), Next::Known);
        assert_eq!(now.next(0), Next::Known);
    }
}
