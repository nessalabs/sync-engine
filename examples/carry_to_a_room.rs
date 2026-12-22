//! A friend reaches a note only through a room that numbers locked changes and can't
//! read them. The note's owner carries changes both ways. The answer to one of them is
//! lost, and it is kept once. Prints one JSON line.

use nessa_sync::shared_log::application::{
    Access, Answer, Ask, Carry, Content, Host, Joiner, LogSession, Made, Merge, Merged, Outside,
    Permission, Ports, Refusal, Written,
};
use nessa_sync::shared_log::domain::{
    Id, Limits, Next, RoomPlace, TextEdit, Welcome, WriterId, FIRST_OUTSIDE_WRITER,
};
use nessa_sync::shared_log::infrastructure::{MemoryStore, Noted, YrsDoc, YrsMerge};
use std::sync::Arc;

const NOTE: &str = "note";
const MOST_BYTES: usize = 64 * 1024;

struct Notes;

impl Host for Notes {
    type Caller = &'static str;
    type Person = &'static str;
    type Author = &'static str;
    type Fact = ();
    type State = Vec<Noted<()>>;
    type Store = MemoryStore<Self>;
    type Access = OnlyAna;
    type Merge = YrsMerge;
}

#[derive(Default)]
struct OnlyAna;

impl Access<Notes> for OnlyAna {
    async fn may(&self, _: &Id, caller: &&'static str, _: Ask) -> Answer {
        if *caller == "ana" {
            Answer::Yes
        } else {
            Answer::No
        }
    }
}

/// Stands in for a real cipher. The room never calls it.
fn locked(bytes: &[u8]) -> Vec<u8> {
    bytes.iter().map(|byte| byte ^ 0x5a).collect()
}

struct Change {
    request: Id,
    by: &'static str,
    locked: Vec<u8>,
}

/// It gives every change a number, and each request one number.
#[derive(Default)]
struct Room(Vec<Change>);

impl Room {
    fn welcome(&self, held: Option<RoomPlace>) -> Welcome {
        Welcome {
            generation: 1,
            start_over: held.is_none(),
            saved: None,
            after: held.map_or(0, |held| held.order),
            head: self.0.len() as u64,
        }
    }

    fn post(&mut self, change: Change) -> u64 {
        let known = self.0.iter().position(|one| one.request == change.request);
        let at = known.unwrap_or_else(|| {
            self.0.push(change);
            self.0.len() - 1
        });
        at as u64 + 1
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

async fn writes(session: &mut LogSession<Notes>, at: usize, insert: &str) -> Result<(), Refusal> {
    let (seen, _) = session.read()?;
    let written = Written {
        seen,
        edits: vec![edit(at, insert)],
        author: Some("ana"),
        fact: (),
    };
    let saved = session.append(None, Permission::Held, written).await;
    saved.map(|_| ())
}

/// One connection to the room, until both sides are the same or the line breaks.
async fn stay(
    carry: &mut Carry<YrsMerge>,
    session: &mut LogSession<Notes>,
    brings: WriterId,
    room: &mut Room,
    loses_answer: bool,
) -> bool {
    carry.joined(room.welcome(carry.place())).expect("welcome");
    loop {
        let from = carry.place().map_or(0, |place| place.order);
        for (at, change) in room.0.iter().enumerate().skip(from as usize) {
            let order = at as u64 + 1;
            if change.by == "ana" && carry.is_ours(&change.request) {
                carry.placed(order, &change.request);
                continue;
            }
            assert_eq!(carry.next(order), Next::Take);
            let opened = locked(&change.locked);
            let whose = Outside::One(change.by);
            let given = session.change_for(brings, &whose, change.by, &opened, ());
            let content = match given.await {
                Ok(_) => Content::Taken(&opened),
                Err(_) => Content::Unfit,
            };
            carry.took(order, content).expect("the next one");
        }
        let (_, log) = session.read().expect("the log");
        let request = id(&format!("carry-{}", room.0.len()));
        match carry.make(log, request, MOST_BYTES).expect("a change") {
            Made::Same => return true,
            Made::MustReplace => unreachable!("nobody sends what doesn't fit here"),
            Made::Change | Made::NotNow => {}
        }
        let (request, change) = carry.send().expect("a change to send");
        let request = request.clone();
        let order = room.post(Change {
            request: request.clone(),
            by: "ana",
            locked: locked(change),
        });
        if loses_answer {
            carry.left();
            return false;
        }
        carry.placed(order, &request);
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let merge = Arc::new(YrsMerge::new([NOTE]));
    let ports: Ports<Notes> = Ports {
        store: Arc::default(),
        access: Arc::default(),
        merge: merge.clone(),
    };
    let limits = Limits::for_content(MOST_BYTES);
    let opened = LogSession::open(ports, id("log"), limits, |_| {}).await;
    let (mut session, _) = opened.expect("the log");
    let joiner = Joiner {
        caller: "ana",
        person: "ana",
        author: "ana",
        is_shown: false,
    };
    let seat = session.join(joiner, None).await.expect("a seat");
    writes(&mut session, 0, "tea").await.expect("saved");

    let mut room = Room::default();
    let mut carry = Carry::new(merge.clone()).expect("a carrier");
    let first = stay(&mut carry, &mut session, seat.writer, &mut room, true).await;

    let friend = WriterId::new(FIRST_OUTSIDE_WRITER + 7);
    let mut friend = merge.open(friend).expect("a document");
    friend.merge(&locked(&room.0[0].locked)).expect("the note");
    let typed = friend.edit(&[edit(3, ", milk")]).expect("a place in it");
    room.post(Change {
        request: id("friend-1"),
        by: "friend",
        locked: locked(&typed.expect("something new")),
    });
    writes(&mut session, 0, "Buy ").await.expect("saved");

    let second = stay(&mut carry, &mut session, seat.writer, &mut room, false).await;
    friend.merge(&locked(&room.0[2].locked)).expect("a change");
    let (_, log) = session.read().expect("the log");
    let requests: Vec<&str> = room.0.iter().map(|one| one.request.as_str()).collect();
    println!(
        "{{\"answer_lost\":{},\"same\":{second},\"requests\":{requests:?},\"text\":{:?},\
         \"friend_agrees\":{}}}",
        !first,
        text(log),
        text(&friend) == text(log),
    );
}
