//! Breaks every call to the store and to access in turn, each in every way, and stops
//! waiting at every call.

use crate::world::with_each_merge;

with_each_merge!(
    every_call_to_the_store_can_break,
    every_call_to_access_can_break,
    a_caller_can_stop_waiting_anywhere,
    a_failed_save_is_shown_to_nobody,
);

mod cases {
    use crate::world::{
        asked, edit, id, joiner, text, Fact, Session, TestDoc, TestMerge, Window, World,
    };
    use nessa_sync::broken::{Broken, Fault, EVERY_FAULT};
    use nessa_sync::shared_log::application::{Merged, Outside, Permission, Refusal, Written};
    use nessa_sync::shared_log::domain::{Ended, WriterId, FIRST_OUTSIDE_WRITER};
    use std::future::Future;
    use std::time::Duration;

    const STUCK: Duration = Duration::from_secs(5);

    struct Run<M: TestMerge> {
        world: World<M>,
        session: Option<Session<M>>,
        ana: Option<Window<M>>,
        ben: Option<Window<M>>,
        mia: M::Doc,
        late_at_once: bool,
    }

    type Done<T> = Result<T, Refusal>;

    async fn in_time<T>(work: impl Future<Output = Done<T>>) -> Done<T> {
        let done = tokio::time::timeout(STUCK, work).await;
        done.unwrap_or(Err(Refusal::Unavailable))
    }

    async fn comes_back<M: TestMerge>(
        world: &World<M>,
        session: &mut Session<M>,
        window: &mut Option<Window<M>>,
        name: &'static str,
    ) -> Done<()> {
        match window {
            None => *window = Some(world.try_join(session, name).await?),
            Some(window) => {
                if window.catch_up().await.is_some() {
                    world.rejoin(session, window).await?;
                }
            }
        }
        Ok(())
    }

    impl<M: TestMerge> Run<M> {
        fn new(merge: M, late_at_once: bool) -> Self {
            let mia = merge.open(WriterId::new(FIRST_OUTSIDE_WRITER)).unwrap();
            Self {
                world: World::new(merge),
                session: None,
                ana: None,
                ben: None,
                mia,
                late_at_once,
            }
        }

        /// A session that works, with everybody in it.
        async fn ready(&mut self) -> Done<&mut Session<M>> {
            if self.session.as_mut().is_none_or(|one| one.ready().is_err()) {
                if self.late_at_once {
                    self.world.ports.store.faults.late_calls_arrive();
                }
                self.session = None;
                let opened = self.world.try_open().await;
                self.session = Some(opened.map_err(|_| Refusal::Unavailable)?);
            }
            let session = self.session.as_mut().unwrap();
            comes_back(&self.world, session, &mut self.ana, "ana").await?;
            comes_back(&self.world, session, &mut self.ben, "ben").await?;
            Ok(session)
        }

        async fn types(&mut self, more: &str, is_ana: bool) -> Done<()> {
            self.ready().await?;
            let window = if is_ana { &mut self.ana } else { &mut self.ben };
            let window = window.as_mut().unwrap();
            if !window.doc.body().contains(more) {
                window.writes(more);
            }
            let session = self.session.as_mut().unwrap();
            let all = window.doc.lacking(None).unwrap();
            window.sends(session, &all).await?;
            Ok(())
        }

        async fn agent(&mut self) -> Done<()> {
            let session = self.ready().await?;
            let request = id("agent");
            let (seen, _) = session.read()?;
            let written = Written {
                seen,
                edits: vec![edit(0, 0, "agent ")],
                author: Some("agent"),
                fact: Fact::Owed,
            };
            let asked = asked(&request, "agent");
            let permission = Permission::Ask(&"ana");
            session.append(Some(asked), permission, written).await?;
            Ok(())
        }

        async fn copies(&mut self) -> Done<()> {
            self.ready().await?.save_copy(Fact::Copied).await?;
            Ok(())
        }

        async fn outside(&mut self) -> Done<()> {
            self.ready().await?;
            let session = self.session.as_mut().unwrap();
            self.mia
                .merge(&session.lacking(&self.mia.state())?)
                .unwrap();
            if !self.mia.body().contains(" mia") {
                let end = self.mia.body().len();
                self.mia.edit(&[edit(end, 0, " mia")]).unwrap();
            }
            let all = self.mia.lacking(None).unwrap();
            let joiner = joiner("ana");
            let carrier = session.join(joiner, None).await?.writer;
            let whose = Outside::One("mia");
            session
                .change_for(carrier, &whose, "mia", &all, Fact::Typed)
                .await?;
            Ok(())
        }

        async fn step(&mut self, step: usize) -> Done<()> {
            match step {
                0 => in_time(self.types("ana ", true)).await,
                1 => in_time(self.agent()).await,
                2 => in_time(self.types(" ben", false)).await,
                3 => in_time(self.copies()).await,
                4 => in_time(self.outside()).await,
                5 => in_time(self.types(" more", true)).await,
                _ => in_time(self.copies()).await,
            }
        }

        async fn all(&mut self) {
            for step in 0..7 {
                let mut tries = 0;
                while let Err(refused) = self.step(step).await {
                    tries += 1;
                    assert!(tries < 6, "step {step} is stuck: {refused:?}");
                }
            }
        }

        /// All was done, once, and everybody sees it, also after a restart.
        async fn check(mut self, what: &str) {
            let store = &self.world.ports.store;
            store.faults.heal();
            self.world.ports.access.faults.heal();
            store.faults.late_calls_arrive();
            let mut tries = 0;
            while in_time(async { self.ready().await.map(|_| ()) })
                .await
                .is_err()
            {
                tries += 1;
                assert!(tries < 4, "{what}");
            }
            let session = self.session.as_mut().unwrap();
            let end = text(session);
            for word in ["ana ", "agent ", " ben", " mia", " more"] {
                assert_eq!(end.matches(word).count(), 1, "{what}: {word:?} in {end:?}");
            }
            for window in [&mut self.ana, &mut self.ben] {
                window.as_mut().unwrap().agrees(session).await;
            }
            let mut last = None;
            let mut next = self
                .world
                .open_seeing(|at| {
                    assert!(Some(at.place) > last, "{what}");
                    last = Some(at.place);
                })
                .await
                .unwrap();
            assert_eq!(text(&mut next), end, "{what}");
        }
    }

    async fn breaks<M: TestMerge>(merge: M, which: impl Fn(&World<M>) -> &Broken) {
        for late_at_once in [true, false] {
            for fault in EVERY_FAULT {
                for nth in 0.. {
                    let mut run = Run::new(merge.clone(), late_at_once);
                    which(&run.world).break_call(nth, fault);
                    run.all().await;
                    let is_past = which(&run.world).calls() <= nth;
                    run.check(&format!("{fault:?} at {nth}")).await;
                    if is_past {
                        assert!(nth > 10, "only {nth} calls");
                        break;
                    }
                }
            }
        }
    }

    pub async fn every_call_to_the_store_can_break(merge: impl TestMerge) {
        breaks(merge, |world| &world.ports.store.faults).await;
    }

    pub async fn every_call_to_access_can_break(merge: impl TestMerge) {
        breaks(merge, |world| &world.ports.access.faults).await;
    }

    pub async fn a_caller_can_stop_waiting_anywhere(merge: impl TestMerge) {
        for fault in [Fault::HangBefore, Fault::HangAfter] {
            for nth in 0..4 {
                let (world, mut session) = World::with(merge.clone(), "one").await;
                let mut ana = world.join(&mut session, "ana").await;
                let mut ben = world.join(&mut session, "ben").await;
                let change = ana.writes(" two");
                world.ports.store.faults.break_call(nth, fault);
                let sent = tokio::time::timeout(STUCK, ana.sends(&mut session, &change)).await;
                world.ports.store.faults.heal();
                if sent.is_ok() {
                    assert!(nth > 0);
                    break;
                }
                assert!(session.read().is_err(), "what is merged may not be saved");
                assert_eq!(session.ended(), Some(Ended::Reload));
                assert_eq!(ben.catch_up().await, Some(Ended::Reload));
                assert_eq!(ben.doc.body(), "one", "it wasn't shown");
                let mut session = world.open().await;
                world.rejoin(&mut session, &mut ben).await.unwrap();
                world.rejoin(&mut session, &mut ana).await.unwrap();
                ben.agrees(&mut session).await;
                assert_eq!(text(&mut session), "one two");
            }
        }
    }

    pub async fn a_failed_save_is_shown_to_nobody(merge: impl TestMerge) {
        for fault in [Fault::Refuse, Fault::LoseAnswer, Fault::Malformed] {
            let (world, mut session) = World::with(merge.clone(), "one").await;
            let mut ana = world.join(&mut session, "ana").await;
            let mut ben = world.join(&mut session, "ben").await;
            world.ports.store.faults.break_next(1, fault);
            let change = ana.writes(" two");
            assert_eq!(ana.sends(&mut session, &change).await, Err(Refusal::Ended));
            assert_eq!(ben.catch_up().await, Some(Ended::Reload));
            assert_eq!(ana.catch_up().await, Some(Ended::Reload));
            assert_eq!(ben.doc.body(), "one");
        }
    }
}
