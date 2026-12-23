# A copy to open without a connection

Issue [#144](https://github.com/nessalabs/sync-engine/issues/144). It is in [`clients/web`](../../clients/web/README.md), beside the [unsent changes](outbox.md). [Its states](../state/local-copy.md) have a checked model.

## Why

The outbox keeps what somebody typed. Without a connection a restarted window still couldn't show the thing they typed it into. Linear's client opens from its local database and asks the service afterwards. This does the same, with two more demands: what is on disk is sealed, and it goes once the service says that the person may not have it any more.

## What a copy is

A set of sealed pieces. Put together in any order, and some of them twice, they give the thing. Yjs changes are like that. Because order and repetition don't matter, no window has to know what others wrote, and a write needs no check except that the copy is still the same one.

**It holds only what the service has.** A window gives what the service gave it when it was let in, what it heard since, and its own changes once they are answered. Unsent changes stay in the outbox. So a change that is refused was never in the copy, and nothing has to be taken out.

To show the thing, a window puts the pieces and all unsent changes together.

## Who owns what

| Fact | Owner |
| --- | --- |
| What this window still has to write | `Copy` in `model/copy.ts`. It has no I/O |
| Which copy is the current one | the copy's number, in the store |
| What is unsent | the outbox. The copy only reads it |
| Whether the person may have it | the service. The host brings the answer |
| How pieces become one | the host's `merge` |
| The key, sealing and opening | the host's `Lock`, the same as the outbox's |

## Rules

- **Look before asking.** Every drop gives the place a new number, and a write with an older one is refused. The window reads the number before it asks the service. If access ends after the service answered, somebody's drop comes after that reading, so what this window got can't be written any more. A number read after the answer could already be the next copy's.
- **An answered change becomes a piece in the transaction that clears it.** There is no moment at which it is in neither place.
- **It becomes a piece only of the copy that the window knew when the answer came.** The disk can be late. If the copy was dropped or started over meanwhile, the next one may be of a thing that never had this change. A window that sends before it ever looked knows no copy, and its change joins whichever is there.
- **A window also writes its own answered changes.** When the answer came there may have been no copy that the disk could add them to, and a window can't know that for sure. So a change can be there twice, until the pieces are merged.
- **Only an answer to the newest look counts.** The service may say yes, refuse, and only then may its first answer arrive.
- **What arrives while the service is asked is kept too.** The whole thing may have been read before it.
- **A merge deletes only the pieces it read.** Others may have come meanwhile.
- **A copy that can't be opened isn't shown.** The next time the service lets the window in, the whole thing takes its place, under a new number.
- **Only a real refusal by the service drops a copy.** A connection that failed says nothing about access. A drop is tried again until the disk does it, for as long as the window is open.
- **Unsent changes come first.** When there is no room, also to clear what was answered, whole copies go, those that were looked at longest ago before others. A copy can be fetched again.

What is heard within half a second is written as one piece. Past fifty pieces they are merged, and also after the whole thing was added to a copy that was there.

## What the host has to do

1. `look()`, show what it answers, then ask the service. Again before each time it asks, also after a lost connection. Before that, call `unanswered` for a batch that is still out: an answer or a change from an earlier connection doesn't count for the new one.
2. `letIn(shown, whole)` with what `look()` returned and exactly what the service gave. Unsent changes are shown on top, and never go in here. With `startsOver` when the thing isn't what it was, for example because the service was put back to an older time.
3. Give every change that comes in to `heard`, and the copy to the outbox: `box.answered(batch, copy)`.
4. `shutOut()` when the service refuses this person, also while the thing is open.
5. After each new connection, ask about every place that `all()` names, and `drop` those that are refused. Nobody may have them open.
6. When `isStale` is true, look and ask again. Wait longer each time, since two windows whose things don't both fit would otherwise push each other out for ever.
7. Use a key that can be had without a connection, and that isn't on the same disk in the open, such as one in the system's keychain. Without such a key open no copy.

## Limits

- Somebody whose access ended can read the copy until this computer is online again. That is what opening without a connection means.
- Deleting is what the browser's database does. It doesn't overwrite the disk. Without the key what is left can't be read.
- The scope, the stream, the key's name, sizes and times of writes aren't sealed.
- If the window is closed before the disk deleted a refused copy, the copy stays until the service is asked again. That is why step 5 asks about every place.
- `isWhole` and `isStale` say what this window knows. That another window dropped the copy it hears at its next write or look.
- A window that is killed loses what it heard in the last half second from the copy. The service has it.

## Checks

| Check | What it covers |
| --- | --- |
| [`LocalCopy`](../state/tla/LocalCopy.tla) | Windows that look, ask, are let in, refused and die, answers of the service and writes that land late, refused changes, merging, starting over, and copies that go to make room. 553 states, and 3,278,182 in the largest of four wider runs, with nine planted faults |
| `test/copy.test.ts` | Every call to the disk broken in five ways, and seeded runs with up to three windows while access comes and goes. `SEEDS` chooses how many |
| `checkStore` | What a store must do |
| `e2e/kill.mjs` | A real Chromium, killed again and again while a window writes a copy |
