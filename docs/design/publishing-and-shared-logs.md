# Publish to a remote shelf, and share one log between many writers

**Status: partly built.** Issue [#129](https://github.com/nessalabs/sync-engine/issues/129). The engine's parts are built. nessa-agent takes them in steps 3, 5, 7, 8 and 10.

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
2. **The host's facts travel in the engine's write.** The engine says what it changed and why, in its own words. The host adds its own part through an associated type (`By`, `Fact`), which the engine never reads. A change and what the host records about it are saved together or not at all.
3. **The engine carries bytes it can't read.** Sealing, opening, signing and checking go through a port. The engine knows no key and no key rule.
4. **The Yrs merge belongs in the engine, as the optional feature `yrs`.** Two parts of a host need the same merge already: the document's session and the carrier to a remote room. The careful part is not calling Yrs but checking a change before applying it: who it writes as, whether earlier changes are missing, and whether it touches anything not allowed. That is about merging, not about Nessa. The host names the texts that are allowed. What the text means, such as Markdown and finding an edit's words, stays with the host.
5. **The host composes a shared log around operations.** `LogSession` is a value with operations (`join`, `change`, `append`, `save_copy`). The host owns it and decides the order around it, for example to make versions. It gets a closure only at each place while the log is read, since that text can't be had later. The host can read the merged document and never changes it itself.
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
  Leaving --> Says: wanted again, sent, and the shelf saved it
```

If the shelf lost the entry, a removal finds nothing and ends no attempt. A save that another device had on its way can then still make an entry. It is one nobody here knows of, and the next comparison removes it.

An item that is wanted again stays `Leaving` on disk until the new save is answered. Until then the removal may still arrive, so the entry the shelf shows isn't trusted, also after a restart.

A failure that is about this item alone lets it rest until it changes or until the next comparison. Three failures in a row that might be the shelf's stop the round, and the next one begins after the last item tried.

### One run

```mermaid
stateDiagram-v2
  [*] --> Off
  Off --> Starting: asked to turn on / save the request id
  Starting --> On: the shelf named the run
  Starting --> Starting: too old to ask again, and asked to turn on / save a new request id
  Starting --> Off: too old to ask again, and no run is open
  On --> Starting: refused, another run is open
  On --> Off: refused, or compared, and no run is open
  Starting --> Stopping: turned off, or the account left
  On --> Stopping: turned off, or the account left
  Stopping --> Off: seen closed
```

Signing out always leaves through `leave`, which saves the stop. When nothing is on it saves the standing as it is, so that a turning on whose write was given up on finds another version and can't land in the next sign-in. Another account that signs in without it is noticed by the next round. If the first one is back before that, nothing was published for anyone else meanwhile, and its run goes on.

`Stopping` is saved work. It is done first when that account is back, and never under another account.

### Ports

They are built, and [ports.rs](../../src/publishing/application/ports.rs) owns their exact form and what each side must keep to. `Host` collects the host's own types with its adapters:

| Port | What it is for |
| --- | --- |
| `Accounts` | Who is signed in: somebody, nobody, or it can't be told now |
| `ItemSource` | The change number of an item, and a list of the wanted ones |
| `Shelf` | Runs, attempts, parts, entries. It says what a shelf must promise |
| `Packing` | Reads an item once, holds and opens its key, seals, signs, checks |
| `PublisherStore` | Standings, items, records, requests, and the newest revision seen |
| `Requests`, `Clock` | Ids for requests, and the time |

**What goes on record.** Most changes are the engine's own: the shelf answered, another device stopped the run, another account signed in, an item is gone. So the engine names the `Cause`. `by` is there only when a person asked, and it comes in with their request, also for `leave`. `refused` records something that didn't happen: what a person asked is recorded every time, and a step of the engine's own once until something changes. Writing down "maybe there" or "says 4" is bookkeeping. It has no cause and leaves no record.

**What the store must do.** `check_store` runs a host's own store through each of these:

- A `Changed` is one transaction: the new state, the record, and the id of the request that asked for it. If one can't be saved, none is.
- It is refused unless `before` is the version saved now. This also stops a write whose answer was given up on, when it lands after a later one. Versions of items come from one counter for each account that never starts over, also when an item's row is gone. An item that is gone keeps a version too, or a late first write could bring it back. One number for each account is enough for that: the version at which it last forgot an item, which every item without a row then has.
- An item is written only while the standing is on, for that run.
- `ForgetEntries` and `ForgetWhatTheySay` happen in the same transaction as the standing. `ForgetEntries` says that nothing is on the shelf any more. It keeps `Held`.
- Each beginning of a send or removal writes the item, also when it says the same as before, so that an older write can't fit any more.

**Whose items.** `Owner` is given when publishing is turned on and saved with the run. Every call to `ItemSource` and `Packing` gets it from there, never from who is signed in at that moment. `ItemSource` gets the account too, so the host can keep which items are wanted apart for each account.

**The rest:**

- **One snapshot.** `plan` reads the item once, and everything after it works from that `Contents`: the parts, and the entry that names them. So an entry can't say change 5 over the parts of change 4. `seal_entry` gets the parts that were really sent, which are fewer when the shelf was full. `check` gives back the `Contents` it opened, so that sealing again keeps names and types of an item whose source isn't here.
- **What is held** has a life of its own. It is saved with the item before anything is sent, so a key that may exist is never forgotten. It survives publishing being turned off. An item that isn't wanted and still holds something has work left, also when nothing of it is on the shelf: release it, then write that down. If the process stops between those two and the item is wanted again, `open` answers `Gone`, and a new one is held.
- **Who is signed in** has three answers. `CantTell` changes nothing: the round waits. `Nobody` and another session end what is in hand, and another account's run becomes a stop that is owed. A host that holds its own connection open treats them the same way: not known keeps it, nobody ends it at once. The host calls `sign_in_changed()` after each sign-in and each sign-out, also one that failed.
- `check` verifies the entry first, and only then finds and opens the key the entry names. It works the same for this device's entries and another's.
- When the shelf says it is full, `plan`'s later groups are left out. If the first alone doesn't fit, the item rests, a new attempt gives back the room its parts took, and the others go on.
- `Packing` may answer "not now", for example when a vault is locked. The publisher waits and forgets nothing.
- `Shelf` names each refusal: another run, something else that is no longer the newest (the attempt, the revision, a key), full, slow down, signed out, unreachable, or something about this item. The publisher reads again after the first two and never overwrites blindly.
- `seen` is the newest revision this device has seen of an entry. Anything older doesn't count, also after a new sign-in. After the shelf was restored from a backup, the publisher saves again until it is past it.
- **Restoring the shelf** takes one step from whoever does it: the count of run numbers goes up for every device, whether or not it has a run open, and each open run gets a new number from it. All of them have to be above every number that was given out, also after the backup. The restored shelf can't know those, so add far more than there can have been, such as a million. Without it, another device can seal an old entry again until its revision is the one this device knows, and the newer change is never sent. The new run makes the publisher look into every entry. What a device stopped after the backup is open again too, and one that is off doesn't look. Stop those runs in the same step where it is known which they are. The other way round, a device that turned on after the backup has no open run in it. It takes that for a stop on another device and turns off, and somebody has to turn it on again there.
- `was_asked` answers a person's request once: the same id gets the first answer, and with another ask it is refused.
- The source needs no head. A round walks `list` in pages and compares numbers. A hint from the host only makes it look sooner, and never cuts short a wait that the shelf asked for.

### Sealing again

When a key is replaced, entries have to be sealed again, also those of a device that is off, and also when this device publishes nothing itself. The host's key work drives this and needs the answers, so these are operations of the publisher and not part of a round:

| Operation | What it does |
| --- | --- |
| `entries(session)` | Every entry on the shelf with what it was sealed under, for all devices of the account |
| `reseal(place, from, to)` | Reads the entry, opens it with `from`, seals its parts and the same `Contents` with `to`, and saves over the revision it read. Says so if it changed meanwhile. With the same key twice it only signs again |
| `send_again(item, key)` | Sends this device's item from its source, for an entry nobody can open any more. Answers whether it was sent, or isn't kept here |

Each takes a turn with ordinary sends, ends at a sign-out like everything else, and uses the shelf's run, attempt and revision, so a removal always wins.

### Leaving

`leave(session, by)` is how a host signs out. From its first moment only the stop may be sent. It gets the session as an argument, because the host deletes it right after. It makes at most `tries` of `one_try` within `whole`, all given by the host, and then returns, also when the shelf can't be reached. What wasn't stopped stays owed.

If the store can't be written at that moment, the sign-out still finishes. The whole stop is then owed in memory, with its record, and is written before any other work or request of that account. One gap stays: if the process also restarts before the store can be written, and the same person signs in again, publishing goes on as it was. Nothing could have been saved to prevent that.

The door that holds this has a **pass**. Whoever asks for a change takes one first, and shows it again when the change is saved. A pass from before a sign-out or a new sign-in is refused, so a slow request can't land in the next session.

### Reading what another device published

`ShelfReader` lists devices, lists a device's entries and reads any range of any file an entry holds. Nothing goes to disk. Its states are in [reading what another device published](../state/shelf-read.md).

The host adds one port, [`Opening`](../../src/publishing/application/opening.rs):

| It answers | Why the engine can't |
| --- | --- |
| Which key an entry names, whole or in a list | The engine can't read an entry |
| What an entry says, after checking who made it and finding its key | As in `check`, which gets the key first because its callers hold it |
| Which parts hold a file, and how large it is | What a file is, such as one version, is the host's |
| Whether what was asked for in one session may be shown in another | Only the host knows that a vault was locked in between |

- **The session.** A read compares it at the end and shows nothing when it changed, also when the same account is back. All that is held is from one session, so a host that doesn't call `forget` still shows nothing old.
- **An older entry** than one seen before is never shown. `seen` is the same as the publisher's.
- **One entry at a time.** A read that finds its part gone begins again with the entry the shelf has now, once.
- **A list** counts what can't be read and shows the rest. A key that can't be opened now ends it instead, or a locked vault would look like broken entries.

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

They are built, and [ports.rs](../../src/shared_log/application/ports.rs) owns their exact form and what each side must keep to. `Host` collects the host's own types with its adapters:

| Port | What it is for |
| --- | --- |
| `LogStore` | Claims a log under a new session number, takes one entry at a time, saves a copy, keeps receipts and who holds a writer number |
| `Access` | Whether a caller may read or write. It can also say that it can't tell now, or that the log is gone, which ends the session for everybody |
| `Merge`, `Merged` | Documents that take changes in any order: apply, inspect, edit, compare, measure, and give what somebody lacks |

`Person` and `Author` are two types because someone who typed offline may come back from another app: the person is the same, so the writer number is still theirs, and the change is saved with where it came from.

`check_store` runs a host's own store through what the session rests on.

### How a host uses it

- **One entry is one transaction**: the change if there is one, its author, the receipt if it answers a request, and the host's `Fact`. So is `save_copy` with its `Fact`: the copy removes the changes before it, and with them who made them, so the host saves there what it still needs, such as who typed since the last version. The engine never looks into a `Fact`. If a time belongs in it, the host puts it there.
- `State` is what the host wants back from `claim`, for example the versions still owed and those authors.
- **Reading the log.** `open` calls the host at each place with the text as it was there, from the saved copy on, or from the empty text at place 0. A version that is owed at place 5 can be made only then, because afterwards the session holds the text at the end. No copy may pass a place the host still needs, so the text can always be had again after a restart.
- **`append`** is for a change the host makes to the document itself, such as an agent's edit. The host asks `answered` whether the request was done already, reads the document, and works out its edits. `read` also gives a `Seen`, which names that text at that place in that session. The edits go back with it, and are refused as `Moved` when the document moved on. So the host can take its time without holding anything, and edits never land on another text than the one they were made for. The engine sizes the edits, tries them on a copy when they might not fit, applies them itself and saves. If a write that began isn't confirmed, or the caller stops waiting halfway, the session ends. So nobody can join and see text that wasn't saved. `append` returns the place as soon as the write is durable. Waiting for a version is the host's, after it let go of the permission.
- **A version while the session is open**, for example because people typed for five minutes: the host reads the text and `settle`s, with the same `Seen`, that a version is owed at that very place. After a restart it gets that text from `open`.
- Someone who joins and isn't shown is not seen by the others, such as a connection that only carries for people elsewhere.
- `Permission` is either a caller for whom `Access` is asked, or one the host says it holds for as long as `append` runs.
- `merge` answers *applied*, *nothing new*, *malformed*, *missing earlier changes*, *content not allowed* or *broken*. Only *broken* ends the session.
- A receipt keeps a digest of what was asked. The same request gets its first answer, and the same id with another ask is refused.
- A change that makes a text shorter may pass also when the text is over the limit.
- **Removing** a log is the host's call to its store, next to what else goes. It then ends the session as `Removed`. A session that isn't told finds out with its next write.

With the feature `yrs` the document type also gives the `text` of each allowed text, and an `Edit` names one, a place in it, how much goes and what comes. A host can open documents of its own through `Merge`.

**A limit of the Yrs merge.** Each letter names the two it was typed between, and Yjs itself always names two that are neighbours for its author. Somebody who may edit can send a change by hand that names two others. The letters then stand in another order for some people than for others, and in another again once the document is opened from what was saved. No letter is lost, and only somebody who may edit can cause it. It isn't refused, because Yrs doesn't show whether two letters are neighbours when deleted ones lie between them. To find out, the whole document would have to be opened again for each change that is made while somebody else types beside it.

**Changes for people elsewhere.** `change_for` takes a change that one connection brings for somebody else. Access is asked for the connection's own caller, and the change is saved under the other person. `Outside::One(person)` may only use writer numbers from 2^31 up. It holds new ones for that person once the change is let in, and refuses numbers somebody else holds. `Outside::Several` is for a saved copy with many people's changes and for what this log sent out itself, and holds none. It may use every number but those given out in this session, see [when the log goes back](#when-the-log-goes-back). Both rules are about what is new: changes the log has already are left out first, so a copy that also holds our own numbers is let in. `show_outside` can show several such people through one connection, and whoever joins later is told of them first. Who comes and who goes is always told, and a connection that can't take it any more ends. People who come or go one after the other wait as one event, up to as many as events may wait, so a carrier that arrives or leaves with 256 people doesn't make every open window join again. Only what somebody already here shows of themselves is skipped when much is waiting.

### What the engine does, and what it leaves

| The engine | The host |
| --- | --- |
| Hands out writer numbers below 2^31, holds the others for whoever first used them, and checks that a change uses only its person's | Names the person |
| Checks sizes: the text, the merged state, a change that a connection brings, one connection's unread changes, presence | Gives the limits |
| Tells joiners what they lack, then every later change in order, or ends their connection | Gives connections their transport |
| Saves a copy of the state when asked, and refuses while a write is on its way | Says when, and never while it still needs an earlier place |
| `append`: saves a change the host made to the merged document itself, such as an agent's edit | Holds the permission for as long as `append` runs |

Someone who joins says what they hold and gets what they lack as of one place. Later changes come after it, in order, with none missed between. Cutting what they lacked into messages is up to the host's transport. Who falls too far behind has to join again and is never given a gap.

`change` always asks `Access`, right before it takes the change. If access ends after that answer, this one change is still saved, and it is the last.

### Carrying a log to a room elsewhere

`Carry` keeps a log and a remote room the same when people outside can reach only the room. The room numbers its own changes and may be unable to read them. The carrier takes them one number at a time, has at most one of ours without an answer, and never sends back what came from there. A room can start over under a new **generation**, and then nothing from the earlier one counts.

`Carry<M: Merge>` owns three things together: the numbers, the **mirror**, which is the document as the room has it, and our change that waits for an answer. It is a value without I/O that says what to do next:

| The host tells it | It answers |
| --- | --- |
| Joined, with the room's generation, saved copy and end | Load the copy, read on from here, or this doesn't add up |
| The copy, opened, and whether the log took it, or that it can't be opened | |
| A change in order, opened, and whether the log took it | Next, known already, or a gap |
| The log's content and what it has that the mirror lacks, both read at one moment | The bytes to send, that both sides are the same, or that they differ under the same numbers |
| Our change was placed, refused, too large, or the connection ended | |
| A copy is wanted | The mirror's bytes and the number they stand for |
| Is it at the end? | Yes or no. The host needs it to read an old room to its end |
| What does the room have? | The mirror's state, for `join` and `lacking` |
| | The room's content must be replaced, and up to which number |

A change for the room has what the log has and the mirror hasn't, deletions too. A Yjs state doesn't say what was deleted, so a change made from the state alone would carry every deletion the document ever had. The documents themselves are compared (`Merged::missing_in`), and a change stays as small as what was typed.

An ordinary copy can only be made from the mirror and never from the log's own state, which the room may not have yet. A **replacement** is the opposite: it is made from the log, because then the mirror is what's wrong or a change is too large to send. It is asked for when the log couldn't take something, when a copy couldn't be opened, and when both sides hold different content under the same numbers, which only `same_content` can see. What was only in a copy that the log couldn't take is lost then. The log takes a copy whole or not at all.

A replacement names the generation and the number the room was at when everything in it was read. The room must refuse it when it is anywhere else by then, or it would lose what somebody sent meanwhile. The carrier then reads on and asks again.

A room can also start over because it was put back to an older time. Its generation is above 1 then, and it may begin above 0 without a saved copy. The carrier reads what it has, and sends what it lacks. In generation 1 a beginning above 0 without a copy means that something was left out, and the carrier refuses to go on.

After a stop, or when something doesn't add up, a new `Carry` begins from the room again and gets to the same end. Whoever is outside must send again, under the same request, what has no number yet.

The room's messages, its keys, how long to wait, and moving a page between public and private stay with the host.

### When the log goes back

A restored backup or a power cut can put the log back to an earlier moment. The room may still have what the log sent it after that, and people outside typed on top of it.

- **The host brings back its own changes as `Outside::Several`.** The room says who sent a change. One from the host's own account is `Several`, as a saved copy is. One from anybody else is `One`, and is refused under a number from here. The owner may also type outside, for example on the web, and that comes from the same account. A host tries `One` first there and `Several` only when that is refused, or the number the owner types under would belong to nobody.
- **`Several` may use numbers the log doesn't know, and known ones with more text than the log has.** Both are what the log lost. Refusing them would also lose everything typed on top. Only the numbers given out in this session are refused. A change leaves a session after the log has it, so more text under those is never ours.
- **`LogStore` never gives out a number twice**, also after it went back. It draws them at random, because a counter goes back too. Two texts under one number can't be brought together.
- **No session outlives it.** A session number goes back too, so an old session could pass for the new one. The host puts a store back while nothing runs on it, or refuses every session from before.
- Nobody holds a number that came back this way, so nobody can write under it. Everyone gets a new number when they join.
- **What the host keeps in another database doesn't go back with the log.** If it has a newer version of the text there and types that in again, it does so under a new number, and the room then has the text twice. A host has to notice that its log went back, and bring in what the room has before it compares.

This gives whoever may save a copy for the room one more way to do harm. They could put text under the number of somebody here who is offline with unsent typing, and that typing would then be ignored. They have to be someone who may edit, and it needs a copy made by hand.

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
| Somebody turns it on again | while such an old start is still waiting | A new start is asked, so it stays on |
| Turning on gets no answer from the publisher's store | and lands after a sign-out | The sign-out wrote a new version, so the store refuses it |
| The whole shelf is put back from a backup | at any time | Its runs have new numbers, so everything is looked at again |
| The shared log goes back to an earlier moment | after a room got its newest changes | The carrier brings them back from the room, and new text gets new numbers |
| The run is stopped elsewhere | while nothing is left to send | The next comparison finds it and turns publishing off |
| Another account signs in | with no sign-out before it | The first account's run becomes a stop that is owed |
| A request to turn on | was asked before a sign-out and gets there after it | Its pass is refused |
| A write to a log gets no answer | and lands later | If it lands before the next claim, that session reads it. After the claim it is refused |
| A request is asked again | after its change was saved, and the log was replaced by a copy | The receipt is still there and gives the first answer |
| Access ends | before the session is told | No change is taken after an ask that said no. They may still be shown changes until the session is told or asks again, at most the host's interval |
| A copy of a log is saved | while the host still owes something at an earlier place | Not asked for by the host. The store refuses a copy that isn't taken at the end of the log |
| A write to the publisher's store gets no answer | and lands after a later one | Its version doesn't fit any more, so the store refuses it |
| The shelf loses an entry or goes back to an older one | at any time | The next comparison sends it again, or removes one nobody knows |
| A log is removed | while a write is on its way | The tombstone refuses it |

## Models

| Model | What it follows | States |
| --- | --- | --- |
| [`PublishedItem`](../state/tla/PublishedItem.tla) | One item and its entry, with lost and late requests, a late write to the store, a shelf that loses an entry, and one that is put back from a backup | 1,660. Four wider runs, up to 902,706 |
| [`ShelfRead`](../state/tla/ShelfRead.tla) | A read, sign-ins, forgetting, and a shelf that shows older entries. Two reads in the wider run | 877, and 560,780 wider |
| [`PublishingRun`](../state/tla/PublishingRun.tla) | Turning on and off and leaving, for two accounts, also when the store can't be written or a write lands late | 1,319. Three wider runs, up to 181,445 |
| [`SharedLog`](../state/tla/SharedLog.tla) | Two people, one agent request, two sessions, a saved copy and the host's facts | 74,518 |
| [`SharedLogCarry`](../state/tla/SharedLogCarry.tla) | A log and a room, with losses, a copy that can't be opened, a change that doesn't fit, a replacement, and a log that goes back | 1,790. Five wider runs, up to 25,070 |

`python3 scripts/verify-publishing-models.py --jar tla2tools.jar` runs them, the [outbox's](outbox.md) and 57 planted faults, each of which must break the rule it names. The faults are in [controls.json](../../verification/state-models/controls.json), and in [wide-controls.json](../../verification/state-models/wide-controls.json) for those that need more than the docs viewer runs.

They began as nessa-agent's models. New in them are the store's late writes, a shelf that loses entries, a sign-out that can't be saved, the host's facts and versions, access that ends late, and loading a room's copy.

**Not in the models:** a restored shelf that still answers an old start, a restart after a sign-out that couldn't be saved, writer numbers, size limits, presence, sealing again on this device, what an item holds, content that differs under the same numbers, and `settle` without an answer. Those are checked by tests that break every call in turn, which come with the code in steps 2, 6 and 9.

## Where each rule goes

The rules are nessa-agent's, in its `cloud-copies.md`, `live-docs.md` and `shared-docs.md`. They keep their names and their checks there. This says which side makes each one true after the move.

| Rules | Kept by |
| --- | --- |
| COPY-001 to 005, 013, 015, 018, 021 | `publishing` |
| COPY-008, 009, 010, 019, 023 | `publishing` for the order and the limits it is given, `Packing` for what is trusted |
| COPY-011, 012, 016 | `ShelfReader`, with `Packing` for what is trusted |
| COPY-014 | `publishing`, by saving the host's note with its own change |
| COPY-006, 007, 017, 020, 022 | the host |
| LIVEDOC-001, 002, 004, 006, 007, 009, 010, 011, 014 | `shared_log`, and `yrs` for what a change may touch |
| LIVEDOC-003, 013, 017, 018 | the host decides, and its facts travel in the log's write |
| LIVEDOC-015 | the host's `Access`, asked by `shared_log` |
| LIVEDOC-012 | the engine's suite for a store and a merge, run by the host on its own |
| LIVEDOC-005, 008, 016 | the host |
| SHAREDDOC-001, 004 | `carry` |
| SHAREDDOC-005, 006 | `shared_log`'s `change_for` with `carry` |
| The other SHAREDDOC rules | the host |

## Steps

Each step merges alone. After each engine step nessa-agent moves its pin when it takes the part, not before.

| | Where | What | What it replaces | Saved data |
| --- | --- | --- | --- | --- |
| 1 | engine | This page and the models | | |
| 2 | engine | `Clock` and `Broken`, and `publishing`: decisions, publisher, leaving, stand-ins, the suite that breaks every call | | |
| 3 | nessa-agent | Copies are sent by the publisher | In `nessa-copies-core`: `artifact.rs`, `standing.rs`, `waits.rs`. In `nessa-copies/src/application`: `standing.rs`, `door.rs`, `halt.rs`, `follower.rs`, `sending.rs`, `removing.rs`, `lock_again.rs`, `both_sides.rs`, `paging.rs`, and most of `control.rs` | Same tables, same values. The version of an item is being added already |
| 4 | engine | `ShelfReader` | | |
| 5 | nessa-agent | Copies are read through it | `reading.rs`, `opening.rs` | Same |
| 6 | engine | `shared_log`: merge port, session, stand-ins, a suite for a host's store, and `yrs` | | |
| 7 | nessa-agent | The merge comes from the engine, for documents and rooms | `yrs_merge.rs`, `yrs_scan.rs`, `plain_merge.rs` | Same bytes |
| 8 | nessa-agent | A live document is a `LogSession` with versions around it | `connection.rs`, about half of `session.rs`, the log half of `saved_log.rs` | Same tables, same values |
| 9 | engine | `carry` | | |
| 10 | nessa-agent | Rooms use it | `carry.rs` in `nessa-shared-docs-core`, `room.rs`, and what `carrier.rs` and `send.rs` do with the mirror | Nothing is saved |

2 to 5 and 6 to 8 don't depend on each other. 9 and 10 need 7.

**What stays in nessa-agent:** choosing versions and comments for a copy (`files.rs`), sealing, the HTTP services, both SQL stores, audit records, the `copies.*` and `doc.*` methods, access policy, Markdown edits, versions, and switching a page between public and private.

**Proof of each move:** nessa-agent's own suites run unchanged against the new code before the old code is deleted: `crates/nessa-copies/tests/copies`, which breaks every call to every port, and `crates/nessa-docs/tests/live`. A test may change how it builds its world, never what it expects. The engine gets its own version of the suite that breaks every call, and copies move only once that passes. The moves are planned before the release.

## Size

Counted from nessa-agent's source, tests left out: about 3,050 lines of copies code and 2,300 lines of document code are in files these steps replace. A good part of each file is the host's meaning and comes back as adapters. My estimate is 4,000 to 5,000 lines added to the engine, a similar amount of tests, and 2,500 to 3,500 lines removed from nessa-agent.

## Saved data

Nobody has an earlier version installed, so no step converts saved data or reads an older format, in the engine or in a host. As it looks now, no table and no request to a service has to change in any step, so this work doesn't have to be done before a release. If a table does turn out to need a change, the old one is replaced outright.

## Bounds

With `n` items and `p` parts of one: a round is O(n) time in pages and holds one page of each side. Comparing is O(n) time and memory. Sending holds one part in memory. A read holds one part.

With `c` connections to a log and `m` changes since its last copy: opening is O(state + m). A change is O(its size) to check and merge, and O(c) to tell. Limits are checked against sizes kept from before, and only a change that might not fit merges a trial copy, O(state).

## Questions for review

- Is any rule in [the table above](#where-each-rule-goes) lost in the split between engine and host?
- Does a host have a way to break a rule the engine claims to keep, through an ordinary use of these ports?
- Is anything in the engine still about artifacts, Markdown or Nessa Cloud?
