use nessa_sync::broken::Broken;
use nessa_sync::shared_log::application::{
    Access, Answer, Ask, Asked, At, Event, Events, Host, Joined, Joiner, LogSession, LogStore,
    Merge, Merged, OpenProblem, Permission, Ports, Refusal, Written,
};
use nessa_sync::shared_log::domain::{Ended, Id, Limits, TextEdit, WriterId};
use nessa_sync::shared_log::infrastructure::{MemoryStore, Noted, PlainDoc, YrsDoc, YrsMerge};
use std::collections::HashMap;
use std::marker::PhantomData;
use std::sync::{Arc, Mutex};

pub const BODY: &str = "body";

/// A merge the tests can run with: one that can be read, and Yjs.
pub trait TestMerge: Merge<Doc: TestDoc> + Clone {}
impl<M: Merge<Doc: TestDoc> + Clone> TestMerge for M {}

pub trait TestDoc: Merged<Edit = TextEdit> {
    fn body(&self) -> String;
}

impl TestDoc for PlainDoc {
    fn body(&self) -> String {
        self.text()
    }
}

impl TestDoc for YrsDoc {
    fn body(&self) -> String {
        self.text(BODY).unwrap()
    }
}

pub fn yjs() -> YrsMerge {
    YrsMerge::new([BODY])
}

macro_rules! with_each_merge {
    ($($name:ident),* $(,)?) => {$(
        #[tokio::test(start_paused = true)]
        async fn $name() {
            cases::$name(nessa_sync::shared_log::infrastructure::PlainMerge).await;
            cases::$name($crate::world::yjs()).await;
        }
    )*};
}
pub(crate) use with_each_merge;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Fact {
    Nothing,
    Typed,
    Owed,
    Copied,
}

pub struct Toy<M>(PhantomData<M>);

impl<M: TestMerge> Host for Toy<M> {
    type Caller = &'static str;
    type Person = &'static str;
    type Author = &'static str;
    type Fact = Fact;
    type State = Vec<Noted<Fact>>;
    type Store = MemoryStore<Self>;
    type Access = Doors;
    type Merge = M;
}

/// Who may do what. Everybody may write until told otherwise.
#[derive(Default)]
pub struct Doors {
    pub faults: Broken,
    allowed: Mutex<HashMap<&'static str, Option<Ask>>>,
    gone_after: Mutex<Option<usize>>,
}

impl Doors {
    /// The log is gone once this many more were asked.
    pub fn all_gone_after(&self, more: usize) {
        *self.gone_after.lock().unwrap() = Some(self.faults.calls() + more);
    }

    pub fn allow(&self, person: &'static str, most: Option<Ask>) {
        self.allowed.lock().unwrap().insert(person, most);
    }
}

impl<M: TestMerge> Access<Toy<M>> for Doors {
    async fn may(&self, _: &Id, caller: &&'static str, ask: Ask) -> Answer {
        let allowed = self.allowed.lock().unwrap().get(caller).copied();
        let may = match allowed.unwrap_or(Some(Ask::Write)) {
            Some(Ask::Write) => true,
            most => most == Some(ask),
        };
        let gone_after = *self.gone_after.lock().unwrap();
        let is_gone = gone_after.is_some_and(|after| self.faults.calls() >= after);
        let answer = match (is_gone, may) {
            (true, _) => Answer::Removed,
            (false, true) => Answer::Yes,
            (false, false) => Answer::No,
        };
        let answered = self.faults.call((), (), move || Ok(answer)).await;
        answered.unwrap_or(Answer::Unknown)
    }
}

pub fn id(text: &str) -> Id {
    Id::new(text).unwrap()
}

pub type Session<M> = LogSession<Toy<M>>;

pub struct World<M: TestMerge> {
    pub ports: Ports<Toy<M>>,
    pub limits: Limits,
    pub log: Id,
}

impl<M: TestMerge> World<M> {
    pub fn new(merge: M) -> Self {
        Self::sized(merge, 64 * 1024)
    }

    pub fn sized(merge: M, content: usize) -> Self {
        Self {
            ports: Ports {
                store: Arc::default(),
                access: Arc::default(),
                merge: Arc::new(merge),
            },
            limits: Limits::for_content(content),
            log: id("log"),
        }
    }

    pub async fn try_open(&self) -> Result<Session<M>, OpenProblem> {
        self.open_seeing(|_| {}).await
    }

    pub async fn open(&self) -> Session<M> {
        self.try_open().await.unwrap()
    }

    pub async fn open_seeing(
        &self,
        see: impl FnMut(At<'_, Toy<M>>),
    ) -> Result<Session<M>, OpenProblem> {
        let (ports, log) = (self.ports.clone(), self.log.clone());
        let opened = LogSession::open(ports, log, self.limits, see).await;
        opened.map(|(session, _)| session)
    }

    /// A session of a log that says `text`.
    pub async fn with(merge: M, text: &str) -> (Self, Session<M>) {
        Self::holding(Self::new(merge), text).await
    }

    pub async fn holding(self, text: &str) -> (Self, Session<M>) {
        let mut session = self.open().await;
        write(&mut session, 0, 0, text).await.unwrap();
        (self, session)
    }

    pub async fn join(&self, session: &mut Session<M>, name: &'static str) -> Window<M> {
        self.try_join(session, name).await.unwrap()
    }

    pub async fn try_join(
        &self,
        session: &mut Session<M>,
        name: &'static str,
    ) -> Result<Window<M>, Refusal> {
        let joined = session.join(joiner(name), None).await?;
        let mut doc = self.ports.merge.open(joined.writer).unwrap();
        doc.merge(&joined.lacking).unwrap();
        Ok(Window { name, doc, joined })
    }

    /// Joins again with what the window has, and sends what the log lacks.
    pub async fn rejoin(
        &self,
        session: &mut Session<M>,
        window: &mut Window<M>,
    ) -> Result<(), Refusal> {
        let have = window.doc.state();
        window.joined = session.join(joiner(window.name), Some(&have)).await?;
        window.doc.merge(&window.joined.lacking).unwrap();
        let all = window.doc.lacking(None).unwrap();
        session.change(window.writer(), &all, Fact::Typed).await?;
        Ok(())
    }

    pub async fn remove(&self) {
        LogStore::<Toy<M>>::remove(&*self.ports.store, &self.log)
            .await
            .unwrap();
    }
}

pub fn joiner<M: TestMerge>(name: &'static str) -> Joiner<Toy<M>> {
    Joiner {
        caller: name,
        person: name,
        author: name,
        is_shown: true,
    }
}

pub fn edit(at: usize, delete: usize, insert: &str) -> TextEdit {
    TextEdit {
        text: BODY.into(),
        at,
        delete,
        insert: insert.into(),
    }
}

/// The host writes to the document itself.
pub async fn write<M: TestMerge>(
    session: &mut Session<M>,
    at: usize,
    delete: usize,
    insert: &str,
) -> Result<u64, Refusal> {
    let (seen, _) = session.read()?;
    let written = Written {
        seen,
        edits: vec![edit(at, delete, insert)],
        author: None,
        fact: Fact::Nothing,
    };
    let appended = session.append(None, Permission::Held, written).await?;
    Ok(appended.place)
}

pub fn asked<'a>(request: &'a Id, what: &'a str) -> Asked<'a, &'static str> {
    Asked {
        person: &"ana",
        request,
        what: what.as_bytes(),
    }
}

/// What is told already.
pub async fn next_now(events: &mut Events<&'static str>) -> Option<Event<&'static str>> {
    tokio::select! {
        biased;
        event = events.next() => event,
        () = std::future::ready(()) => None,
    }
}

pub fn text<M: TestMerge>(session: &mut Session<M>) -> String {
    session.read().unwrap().1.body()
}

pub struct Window<M: TestMerge> {
    pub name: &'static str,
    pub doc: M::Doc,
    pub joined: Joined<&'static str>,
}

impl<M: TestMerge> Window<M> {
    pub fn writer(&self) -> WriterId {
        self.joined.writer
    }

    pub fn edits(&mut self, at: usize, delete: usize, insert: &str) -> Vec<u8> {
        let change = self.doc.edit(&[edit(at, delete, insert)]);
        change.unwrap().expect("a change")
    }

    pub fn writes(&mut self, more: &str) -> Vec<u8> {
        self.edits(self.doc.body().len(), 0, more)
    }

    pub async fn sends(
        &self,
        session: &mut Session<M>,
        change: &[u8],
    ) -> Result<Option<u64>, Refusal> {
        session.change(self.writer(), change, Fact::Typed).await
    }

    pub async fn types(&mut self, session: &mut Session<M>, more: &str) -> u64 {
        let change = self.writes(more);
        self.sends(session, &change).await.unwrap().unwrap()
    }

    pub async fn event(&mut self) -> Option<Event<&'static str>> {
        next_now(&mut self.joined.events).await
    }

    /// Takes all that was told. Returns why the connection is over, if it is.
    pub async fn catch_up(&mut self) -> Option<Ended> {
        while let Some(event) = self.event().await {
            match event {
                Event::Changed { change, .. } => {
                    self.doc.merge(&change).unwrap();
                }
                Event::Presence { .. } => {}
                Event::Ended(why) => return Some(why),
            }
        }
        None
    }

    pub async fn agrees(&mut self, session: &mut Session<M>) {
        assert_eq!(self.catch_up().await, None);
        assert_eq!(self.doc.body(), text(session), "{}", self.name);
    }
}
