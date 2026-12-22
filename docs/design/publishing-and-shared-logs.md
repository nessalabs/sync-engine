# Publish to a remote shelf, and share one log between many writers

**Status: proposed.** Issue [#129](https://github.com/nessalabs/sync-engine/issues/129). Nothing here is built yet, apart from the models.

## User intent

Your encrypted copies and the documents you edit with others should run on the one sync engine, instead of each having its own.

Today the engine moves committed data one way: a receiver pulls it from a source into its own cache. Two uses don't fit that shape:

| Use | Why pulling doesn't fit |
| --- | --- |
| **Copies**: a computer keeps encrypted copies on a server | The server only stores bytes. It can't read them, runs none of our code, and can refuse. The sender has to do all the thinking |
| **Live documents**: people and agents type in one text at once | A change must be checked before it is saved, saved before it is shown, and merged with what others typed meanwhile |

So the engine gets two more parts beside `replication`: **publishing** and **shared logs**. `replication` does not change, so nothing that uses it today has to.

```mermaid
flowchart LR
  subgraph engine[nessa-sync]
    R[replication<br/>pull into a cache]
    P[publishing<br/>make a shelf say what a source says]
    L[shared_log<br/>one writer, many people]
    C[carry<br/>a shared log to and from a remote room]
    Y[yrs<br/>optional merge]
    L --> C
    Y -.-> L
    Y -.-> C
  end
  subgraph host[The host, for example nessa-agent]
    S[Its tables]
    K[Keys and sealing]
    A[Access policy]
    W[Its services over HTTP]
  end
  P --> S & K & W
  L --> S & A
  C --> W & K
```

## Decisions

1. **The engine decides, the host stores.** The engine ships no tables for the new parts. The host's store port does one atomic write, in the host's own database. So moving a host onto the engine changes no saved data.
2. **The host's facts travel in the engine's write.** Both store ports have an associated type for them (`Note`, `Fact`). The engine never reads one. A change and what the host records about it are saved together or not at all.
3. **The engine carries bytes it can't read.** Sealing, opening, signing and checking go through a port. The engine knows no key and no key rule.
4. **The Yrs merge belongs in the engine, as the optional feature `yrs`.** Two parts of a host need the same merge already: the document's session and the carrier to a remote room. The careful part is not calling Yrs but checking a change before applying it: who it writes as, whether earlier changes are missing, and whether it touches anything not allowed. That is about merging, not about Nessa. The host names the texts that are allowed. What the text means, such as Markdown and finding an edit's words, stays with the host.
5. **The host composes a shared log, it isn't called back.** `LogSession` is a value with operations (`join`, `change`, `append`, `save_copy`). The host owns it and decides the order around it, for example to make versions. Callbacks for each such moment would put the host's rules into the engine's signatures.
6. **Publishing is run by the engine, one item at a time.** Here the order is the safety: write down "maybe there", then send, then write down the answer. So the publisher owns that order and calls the ports.
7. **New ports are async, old ones stay blocking.** They return `impl Future + Send`, so no macro crate is needed. The publisher and the session need a lock and a signal that work across `await`, for which the features `publishing` and `shared-log` add `tokio` with only its `sync` part. The engine still starts no task and opens no socket. Time comes from a `Clock` port, which can also sleep.

## What the two parts share

Settled before either is built. They share little, on purpose:

| Shared | Where it lives |
| --- | --- |
| `Clock`, so that both can be tested without waiting | One small module both features turn on |
| Identifiers and digests with their checks | The types the engine already has |
| How ports are written, and stand-ins that can fail, lose or delay any call | The same style and one test helper, `Broken` |

These look alike and stay apart:

| | Publishing | Shared log |
| --- | --- | --- |
| **Progress** | An entry says change `n`. Going from 3 to 9 is right | Places without gaps. Going from 3 to 9 is a fault |
| **Old work refused by** | The shelf's run, attempt and revision, because the other side is remote and runs none of our code | The store's newest claim, in the same transaction as the write |
| **An answer that was lost** | Keep "maybe there", then read the entry and compare | End the session, then read the log again |
| **What a request id protects** | Turning on, until the shelf forgets it | One change, for as long as the log exists |

One type over both would have to allow what one of them forbids. If a third use turns up that needs the same one as either, that is the time to join them.

## Publishing

### Who owns what

| Fact | Owner |
| --- | --- |
| What an item is, its change number, and whether it is wanted | `ItemSource`, the host |
| Whether this device publishes, its run, and what each entry is known to say | The publisher's rules, saved by `PublisherStore` |
| The run that is open, attempts, revisions, entries | The shelf |
| What goes into an item, keys, signatures | `Packing`, the host |
| Who may turn it on | The host, before it calls |

Three numbers stop requests that arrive late. Each stops a different one:

- a **run** is one turning on. Everything sent for an earlier run is refused;
- an **attempt** is one try at one item. A new try or a removal ends it;
- a **revision** is one saved state of one item. A save or removal names the one it read.

### One item

```mermaid
stateDiagram-v2
  [*] --> No
  No --> Maybe: wanted / write "maybe", begin an attempt, send
  Maybe --> Says: shelf saved it / write the change that was read
  Says --> Maybe: the item changed / begin a new attempt
  Says --> Maybe: comparing finds it missing or too old
  Maybe --> Leaving: not wanted / write "leaving", begin an attempt, remove
  Says --> Leaving: not wanted
  Leaving --> No: shelf says it is gone / release what the host held for it
  Leaving --> Maybe: wanted again / send, and don't trust what the shelf shows
```

A failure that is about this item alone lets it rest until it changes or until the next comparison. Three failures in a row that might be the shelf's stop the round, and the next one begins after the last item tried.

### One run

```mermaid
stateDiagram-v2
  [*] --> Off
  Off --> Starting: asked to turn on / save the request id
  Starting --> On: the shelf named the run
  Starting --> Off: too old to ask again, and no run is open
  On --> Starting: refused, another run is open
  On --> Off: refused, or compared, and no run is open
  Starting --> Stopping: turned off, or the account left
  On --> Stopping: turned off, or the account left
  Stopping --> Off: seen closed
```

`Stopping` is saved work. It is done first when that account is back, and never under another account.

### Ports

```rust
trait ItemSource   { change_of(item), list(after, most) }
trait Shelf        { start, stop, runs, begin, entry, entries, save, remove, put_part, part }
trait Packing      { type Held; type Key;  hold, open, plan, pack, seal, check, release }
trait PublisherStore { type Note;  standings, change_standing, item, items, write_item, seen, saw, was_asked }
trait Accounts     { current() }
trait Clock        { now_ms, sleep }
```

- `Held` is what the host keeps for an item between attempts, for example the name of its key. It is saved with the item's progress, so a key that may exist is never forgotten.
- `Packing::plan` gives the item's parts in groups, most important first. When the shelf says it is full, later groups are left out.
- `Packing::check` says what an entry on the shelf says, that it should be sealed again though it says the right change, or that it can't be trusted. It is the only place that decides this. Sealing again takes its turn with other sends.
- `Packing` may answer "not now", for example when a vault is locked. The publisher waits and forgets nothing.
- `Shelf` names each refusal: another run, another attempt, another revision, full, slow down, signed out, unreachable, or something about this item. The publisher reads again after the first three and never overwrites blindly.
- `write_item` and `change_standing` take a `Note`, the host's record of what happened. If the note can't be saved, the change isn't made. Leaving is the exception: it finishes, and its note is owed.
- `was_asked` answers a person's request to turn on or off once: the same id gets the first answer, and with another ask it is refused.
- The source needs no head. A round walks `list` in pages and compares numbers. A hint from the host only makes it look sooner.
- `seen` is the newest revision this device has seen of an entry. Anything older doesn't count, also after a new sign-in. After the shelf was restored from a backup, the publisher saves again until it is past it.

### Leaving

`leave(session)` is how a host signs out. From its first moment only the stop may be sent. It gets the session as an argument, because the host deletes it right after. It makes at most `tries` of `one_try` within `whole`, all given by the host, and then returns, also when the shelf can't be reached. What wasn't stopped stays owed.

The door that holds this has a **pass**. Whoever asks for a change takes one first, and shows it again when the change is saved. A pass from before a sign-out or a new sign-in is refused, so a slow request can't land in the next session.

### Reading what another device published

`ShelfReader` lists devices, lists entries and reads any range of any file an entry holds, through `Packing::check` and the same `seen`. Nothing goes to disk. A read remembers the span it began in (which sign-in, which opening of the vault) and compares it at the end. If the span changed, it shows nothing, also when the same account is back.

This does not use the engine's artifact fetching. That one stages one whole plain file and shows the newest version. A copy is read in ranges, in any version, and must leave nothing on disk.

## Shared logs

### Who owns what

| Fact | Owner |
| --- | --- |
| The order of changes, who may write to the log, the receipts, who holds a writer number, the last saved copy | The log, saved by `LogStore` |
| The merged state while the log is open | `LogSession` |
| Versions, their timing and their authors | The host, as its `Fact` in the log's writes |
| Whether a person may read or write | `Access`, the host. Asked each time, never kept |
| Who is present | `LogSession`. Never saved |

### The session

```mermaid
stateDiagram-v2
  [*] --> Closed
  Closed --> Ready: open / claim the log under a new number, read it
  Ready --> Saving: a change was checked and merged / one write
  Saving --> Ready: saved / show it to the others, then tell its sender
  Saving --> Closed: failed, or no answer / everyone joins again
  Ready --> Closed: idle, or nobody is left
  Ready --> Gone: removed
  Closed --> Gone: removed
  Gone --> [*]
```

The session never guesses. Its memory may be ahead of the log after a lost answer, so it ends, and the next one reads what was saved. The late write is refused, because the log takes writes only from the newest claim.

### Ports

```rust
trait LogStore { type Log; type Fact; type State; type Person;
  claim, write, settle, save_copy, receipt, new_writer, hold_writer, holder, remove, list }
trait Access   { type Caller;  may(log, caller, ask) -> Option<bool> }
trait Merge    { type Doc: Merged;  open(writer) }
trait Merged   { state, lacking(have), inspect(change), merge(change) }
```

- `write` takes one `Entry`: the change if there is one, its author, the receipt if it answers a request, and the host's `Fact`. All of it is one transaction.
- `settle` writes a `Fact` without a change, for example that a version was made.
- `State` is what the host wants back from `claim`, for example the versions still owed.
- `merge` answers *applied*, *nothing new*, *malformed*, *missing earlier changes*, *content not allowed* or *broken*. Only *broken* ends the session.
- A receipt keeps a digest of what was asked. The same request gets its first answer, and the same id with another ask is refused.

### What the engine does, and what it leaves

| The engine | The host |
| --- | --- |
| Hands out writer numbers below 2^31, holds the others for whoever first used them, and checks that a change uses only its person's | Names the person |
| Checks sizes: the text, the merged state, a change in pieces, one connection's unread changes, presence | Gives the limits |
| Tells joiners what they lack, then every later change in order, or ends their connection | Gives connections their transport |
| Saves a copy of the state when asked, and refuses while a write is on its way | Says when, and never while it still needs an earlier place |
| `append`: saves a change the host made to the merged document itself, such as an agent's edit | Holds the permission for as long as `append` runs |

Someone who joins says what they hold and gets what they lack as of one place, in pieces that are each read once. Later changes are told only after they started reading, in order, with none missed between. Who falls too far behind has to join again and is never given a gap.

`change` always asks `Access`. `append` never does, and says so in its name and its documentation.

### Carrying a log to a room elsewhere

`Carry` keeps a log and a remote room the same when people outside can reach only the room. The room numbers its own changes and may be unable to read them. The carrier takes them one number at a time, has at most one of ours without an answer, and never sends back what came from there. A room can start over under a new **generation**, and then nothing from the earlier one counts.

The decisions move as they are. The room's messages, its keys, and moving a page between public and private stay with the host.

### Catching up by position

Records in `replication` have positions, and so does a log. A live editor still can't catch up by position, because it may hold typing that was never saved. It sends its Yjs state vector, which the engine passes to the merge unread. A receiver that only reads could follow the log through `RecordSource` later. Nobody needs that now, so it isn't built.

## Order

| When | And | Then |
| --- | --- | --- |
| The process stops | after the shelf saved, before we wrote it down | The next round reads the entry, sees it says this change, and only writes it down |
| An item changes | while it is being sent | The change that was read is written down, so the newer one is sent next |
| A save arrives late | after a removal, a newer attempt or a stop | The shelf refuses it |
| A start gets no answer | and the account leaves | The same start is asked again to learn its run, and that run is stopped |
| A start gets no answer | for longer than the shelf remembers requests | The open runs are read instead. None open means off |
| The run is stopped elsewhere | while nothing is left to send | The next comparison finds it and turns publishing off |
| Another account signs in | with no sign-out before it | The first account's run becomes a stop that is owed |
| A request to turn on | was asked before a sign-out and gets there after it | Its pass is refused |
| A write to a log gets no answer | and lands later | If it lands before the next claim, that session reads it. After the claim it is refused |
| A request is asked again | after its change was saved, and the log was replaced by a copy | The receipt is still there and gives the first answer |
| Access ends | before the session is told | Nothing more is taken from that person. They may still be shown changes until the session is told or asks again, at most the host's interval |
| A copy of a log is saved | while the host still owes something at an earlier place | Not asked for by the host. The store refuses a copy that isn't taken at the end of the log |
| A log is removed | while a write is on its way | The tombstone refuses it |

## Models

| Model | What it follows | States |
| --- | --- | --- |
| [`PublishedItem`](../state/tla/PublishedItem.tla) | One item and its entry, with lost and late requests | 1,643, and 893,039 with wider bounds |
| [`PublishingRun`](../state/tla/PublishingRun.tla) | Turning on and off and leaving, for two accounts | 807, and 4,463 wider |
| [`SharedLog`](../state/tla/SharedLog.tla) | Two people, one agent request, two sessions, a saved copy and the host's facts | 70,246 |
| [`SharedLogCarry`](../state/tla/SharedLogCarry.tla) | A log and a room, with losses, a change that doesn't fit, and a replacement | 1,572, and 6,212 wider |

`python3 scripts/verify-publishing-models.py --jar tla2tools.jar` runs them and 29 planted faults, each of which must break the rule it names. The faults are in [controls.json](../../verification/state-models/controls.json) and [shared-log-controls.json](../../verification/state-models/shared-log-controls.json).

The first, second and fourth come from nessa-agent's models with new names. `SharedLog` is new: it adds the host's facts, receipts and saved copies to one write, and lets access end before the session hears of it.

**Not in the models:** the newest revision seen and a shelf restored from a backup, writer numbers, size limits, presence, and the span of a read. Those are checked by tests that break every call in turn.

## Where each rule goes

The rules are nessa-agent's, in its `cloud-copies.md`, `live-docs.md` and `shared-docs.md`. They keep their names and their checks there. This says which side makes each one true after the move.

| Rules | Kept by |
| --- | --- |
| COPY-001 to 005, 013, 015, 018, 021 | `publishing` |
| COPY-008, 009, 010, 019, 023 | `publishing` for the order and the limits it is given, `Packing` for what is trusted |
| COPY-011, 012, 016 | `ShelfReader`, with `Packing` for what is trusted |
| COPY-014 | `publishing`, by saving the host's note with its own change |
| COPY-006, 007, 017, 020, 022 | the host |
| LIVEDOC-001, 002, 004, 006, 009, 010, 011, 014 | `shared_log`, and `yrs` for what a change may touch |
| LIVEDOC-003, 013, 017, 018 | the host decides, and its facts travel in the log's write |
| LIVEDOC-007, 015 | the host's `Access`, asked by `shared_log` |
| LIVEDOC-012 | the engine's suite for a store and a merge, run by the host on its own |
| LIVEDOC-005, 008, 016 | the host |
| SHAREDDOC-001, 004 | `carry` |
| The other SHAREDDOC rules | the host |

## Steps

Each step merges alone. After each engine step nessa-agent moves its pin when it takes the part, not before.

| | Where | What | What it replaces | Saved data |
| --- | --- | --- | --- | --- |
| 1 | engine | This page and the models | | |
| 2 | engine | `Clock` and `Broken`, and `publishing`: decisions, publisher, leaving, stand-ins, the suite that breaks every call | | |
| 3 | nessa-agent | Copies are sent by the publisher | In `nessa-copies-core`: `artifact.rs`, `standing.rs`, `waits.rs`. In `nessa-copies/src/application`: `standing.rs`, `door.rs`, `halt.rs`, `follower.rs`, `sending.rs`, `removing.rs`, `lock_again.rs`, `both_sides.rs`, `paging.rs`, and most of `control.rs` | Same tables, same values |
| 4 | engine | `ShelfReader` | | |
| 5 | nessa-agent | Copies are read through it | `reading.rs`, `opening.rs` | Same |
| 6 | engine | `shared_log`: merge port, session, stand-ins, a suite for a host's store, and `yrs` | | |
| 7 | nessa-agent | The merge comes from the engine, for documents and rooms | `yrs_merge.rs`, `yrs_scan.rs`, `plain_merge.rs` | Same bytes |
| 8 | nessa-agent | A live document is a `LogSession` with versions around it | `connection.rs`, about half of `session.rs`, the log half of `saved_log.rs` | Same tables, same values |
| 9 | engine | `carry` | | |
| 10 | nessa-agent | Rooms use it | `carry.rs` in `nessa-shared-docs-core` | Nothing is saved |

2 to 5 and 6 to 8 don't depend on each other. 9 and 10 need 7.

**What stays in nessa-agent:** choosing versions and comments for a copy (`files.rs`), sealing, the HTTP services, both SQL stores, audit records, the `copies.*` and `doc.*` methods, access policy, Markdown edits, versions, and switching a page between public and private.

**Proof of each move:** nessa-agent's own suites run unchanged against the new code before the old code is deleted: `crates/nessa-copies/tests/copies`, which breaks every call to every port, and `crates/nessa-docs/tests/live`. A test may change how it builds its world, never what it expects. The engine gets its own version of the suite that breaks every call, and copies move only once that passes. The moves are planned before the release.

## Size

Counted from nessa-agent's source, tests left out: about 3,050 lines of copies code and 2,300 lines of document code are in files these steps replace. A good part of each file is the host's meaning and comes back as adapters. My estimate is 3,500 to 4,500 lines added to the engine, a similar amount of tests, and 2,500 to 3,500 lines removed from nessa-agent.

## Saved data

Nobody has an earlier version installed, so no step converts saved data or reads an older format, in the engine or in a host. As designed, no step needs a different table, value or request to a service. If one turns out to, it replaces the old one outright.

## Bounds

With `n` items and `p` parts of one: a round is O(n) time in pages and holds one page of each side. Comparing is O(n) time and memory. Sending holds one part in memory. A read holds one part.

With `c` connections to a log and `m` changes since its last copy: opening is O(state + m). A change is O(its size) to check and merge, and O(c) to tell. Limits are checked against sizes kept from before, and only a change that might not fit merges a trial copy, O(state).

## Questions for review

- Is any rule in [the table above](#where-each-rule-goes) lost in the split between engine and host?
- Does a host have a way to break a rule the engine claims to keep, through an ordinary use of these ports?
- Is anything in the engine still about artifacts, Markdown or Nessa Cloud?
