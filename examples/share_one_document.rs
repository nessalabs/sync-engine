//! Two people and an agent edit one Yjs document. Everybody gets every change, the
//! agent's request is asked twice and done once, a save loses its answer, and a version
//! that is owed is made from the text at its own place after a restart. Prints one JSON
//! line.

use nessa_sync::broken::{Broken, Fault};
use nessa_sync::shared_log::application::{
    Access, Answer, Ask, Asked, Event, Host, Joined, Joiner, LogSession, Merge, Merged, Permission,
    Ports, Refusal, Written,
};
use nessa_sync::shared_log::domain::{Id, Limits, TextEdit};
use nessa_sync::shared_log::infrastructure::{MemoryStore, Noted, YrsDoc, YrsMerge};
use std::sync::Arc;

const NOTE: &str = "note";

/// What this host saves with a change.
#[derive(Clone, Debug, PartialEq)]
enum Fact {
    Nothing,
    VersionOwed,
}

struct Notes;

impl Host for Notes {
    type Caller = &'static str;
    type Person = &'static str;
    type Author = &'static str;
    type Fact = Fact;
    type State = Vec<Noted<Fact>>;
    type Store = MemoryStore<Self>;
    type Access = Members;
    type Merge = YrsMerge;
}

/// Ana and Ben may write, and nobody else may look.
#[derive(Default)]
struct Members(Broken);

impl Access<Notes> for Members {
    async fn may(&self, _: &Id, caller: &&'static str, _: Ask) -> Answer {
        let may = ["ana", "ben"].contains(caller);
        let answer = if may { Answer::Yes } else { Answer::No };
        let answered = self.0.call((), (), move || Ok(answer)).await;
        answered.unwrap_or(Answer::Unknown)
    }
}

fn id(text: &str) -> Id {
    Id::new(text).expect("a short id")
}

fn edit(at: usize, insert: &str) -> TextEdit {
    TextEdit {
        text: NOTE.into(),
        at,
        delete: 0,
        insert: insert.into(),
    }
}

fn text(doc: &YrsDoc) -> String {
    doc.text(NOTE).expect("the note")
}

/// Opens the log. Returns the text of every version that is owed too.
async fn open(ports: &Ports<Notes>) -> (LogSession<Notes>, Vec<String>) {
    let mut owed = Vec::new();
    let limits = Limits::for_content(64 * 1024);
    let opened = LogSession::open(ports.clone(), id("log"), limits, |at| {
        let is_owed = |one: &Noted<Fact>| one.place == at.place && one.fact == Fact::VersionOwed;
        if at.state.iter().any(is_owed) {
            owed.push(text(at.doc));
        }
    });
    let (session, _) = opened.await.expect("the log");
    (session, owed)
}

/// A window: its own document, and what it is told.
struct Window {
    name: &'static str,
    doc: YrsDoc,
    joined: Joined<&'static str>,
}

fn joiner(name: &'static str) -> Joiner<Notes> {
    Joiner {
        caller: name,
        person: name,
        author: name,
        is_shown: true,
    }
}

impl Window {
    async fn open(
        ports: &Ports<Notes>,
        session: &mut LogSession<Notes>,
        name: &'static str,
    ) -> Result<Self, Refusal> {
        let joined = session.join(joiner(name), None).await?;
        let mut doc = ports.merge.open(joined.writer).expect("a document");
        doc.merge(&joined.lacking).expect("what it lacked");
        Ok(Self { name, doc, joined })
    }

    async fn types(
        &mut self,
        session: &mut LogSession<Notes>,
        at: usize,
        insert: &str,
    ) -> Result<Option<u64>, Refusal> {
        let change = self.doc.edit(&[edit(at, insert)]).expect("a place in it");
        let change = change.expect("something new");
        session
            .change(self.joined.writer, &change, Fact::Nothing)
            .await
    }

    /// Follows the others until its session is over.
    async fn follow(&mut self) {
        while let Some(event) = self.joined.events.next().await {
            if let Event::Changed { change, .. } = event {
                self.doc.merge(&change).expect("a change");
            }
        }
    }

    /// Joins again and sends what was typed and never confirmed.
    async fn join_again(&mut self, session: &mut LogSession<Notes>) -> Result<(), Refusal> {
        let have = self.doc.state();
        self.joined = session.join(joiner(self.name), Some(&have)).await?;
        self.doc
            .merge(&self.joined.lacking)
            .expect("what it lacked");
        let mine = self.doc.lacking(None).expect("all of it");
        session
            .change(self.joined.writer, &mine, Fact::Nothing)
            .await?;
        Ok(())
    }
}

/// Puts a title above the note, once for each request. A version is owed after it.
async fn agent(session: &mut LogSession<Notes>, request: &str) -> Result<bool, Refusal> {
    let request = id(request);
    let asked = Asked {
        person: &"ana",
        request: &request,
        what: b"add a title",
    };
    let (seen, _) = session.read()?;
    let written = Written {
        seen,
        edits: vec![edit(0, "# Plan\n")],
        author: Some("ana's agent"),
        fact: Fact::VersionOwed,
    };
    let done = session.append(Some(asked), Permission::Ask(&"ana"), written);
    Ok(!done.await?.was_there)
}

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let ports: Ports<Notes> = Ports {
        store: Arc::default(),
        access: Arc::default(),
        merge: Arc::new(YrsMerge::new([NOTE])),
    };
    let (mut session, _) = open(&ports).await;
    let mut ana = Window::open(&ports, &mut session, "ana")
        .await
        .expect("ana");
    let mut ben = Window::open(&ports, &mut session, "ben")
        .await
        .expect("ben");
    let stranger = Window::open(&ports, &mut session, "zed").await.err();

    ana.types(&mut session, 0, "one").await.expect("saved");
    let mut done = 0;
    for _ in 0..2 {
        done += u32::from(agent(&mut session, "title").await.expect("the title"));
    }

    // The save arrives, and its answer doesn't. Nobody is shown the change, and the
    // session ends.
    ports.store.faults.break_next(1, Fault::LoseAnswer);
    let unsure = ben.types(&mut session, 0, "zero ").await;
    ana.follow().await;
    ben.follow().await;
    let shown = text(&ana.doc).contains("zero");

    let (mut session, owed) = open(&ports).await;
    ana.join_again(&mut session).await.expect("ana again");
    ben.join_again(&mut session).await.expect("ben again");
    let (seen, doc) = session.read().expect("it works");
    let end = text(doc);
    println!(
        "{{\"stranger_kept_out\":{},\"titles_added\":{done},\"unsure\":{},\"shown_unsaved\":{shown},\
         \"versions_owed\":{owed:?},\"text\":{end:?},\"changes\":{},\"all_agree\":{}}}",
        stranger == Some(Refusal::NoAccess),
        unsure == Err(Refusal::Ended),
        seen.place(),
        text(&ana.doc) == end && text(&ben.doc) == end,
    );
}
