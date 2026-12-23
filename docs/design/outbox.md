# Unsent changes on the sender's disk

Issue [#142](https://github.com/nessalabs/sync-engine/issues/142). The package is in [`clients/web`](../../clients/web/README.md). [Its states](../state/outbox.md) have a checked model.

## Why

The engine keeps changes once they reach the service. A window that has no connection kept what somebody did only in memory, so closing the app lost it. This is what Linear's client does as well: write to the local database first, send from a queue there, clear after the answer, and go on with the queue after a restart.

It is a TypeScript package, because the window that makes the changes is a web page, in a browser or in a desktop app. The Rust crate stays on the service's side.

## Who owns what

| Fact | Owner |
| --- | --- |
| What is unsent, in which order, what is out, what was refused | `Queue` in `model/queue.ts`, one for each outbox. It has no I/O |
| What is on disk for all windows | `OutboxStore`. Each call is one transaction |
| Whether a window is still there | `Makers`. With Web Locks the browser knows, also when a window was killed |
| The key, sealing and opening | the host's `Lock` |
| When there is a connection, sending, and what an answer means | the host |
| What a change means | the host. The package sees bytes |

The disk is never told what happened. After each event the outbox compares the queue with what it knows is on disk and writes the difference: first what to clear or mark, then in one transaction all that is missing. So a failed write needs no repair, and the disk never has a change without those made before it.

## Rules

- **Disk first.** `next` hands out a change once it is on disk. It hands out others only while `trouble` says why they can't be kept.
- **Cleared only by an answer**, by the person who saw the refusal, or by forgetting the scope.
- **An answer names its batch.** One that comes after `unanswered` changes nothing, and the batch goes out again.
- **A maker's name is never used twice**, so a maker that is gone stays gone.
- **All or nothing is taken from a dead window.** Its last write can still be on its way to the disk when it dies. If half of its changes could be taken, that write would land afterwards, and a third window would send the later change first. So one call takes everything from all windows that are gone, in the order it is on disk. It counts only when the store still has exactly what was read, and from then on the store refuses every write of a maker that was taken over. It remembers those names, some bytes for each, until the scope is forgotten.
- **What was left goes before this window's own changes** that aren't out yet, since those are newer. It goes after what was taken over earlier: a window that was wrongly counted as gone may have made both. A host that shows it some other way can leave it to a second outbox (`takeOver: false`).
- **Only sealed bytes are written**, with the scope, the stream, the key's name and the reason beside them. A change sealed under another key stays where it is.
- **Forgetting changes the scope's number**, and a write with the old one is refused.

Without Web Locks, which need a secure page, windows can't see each other. Each counts all others as gone. Two windows can then hold the same change and both send it, which a receiver must bear anyway. A window that hears it was taken over takes a new name and goes on. Each still sends what it has in order.

## What the host has to do

1. Ask `left()` when it starts and when the connection is back, and send what it names, also for things nobody opens.
2. Send again under the same ids, or send to a receiver for which twice is the same as once.
3. Show what was refused before `dropAside`.
4. Let `open` reject when the key may come later, and answer undefined only for bytes that will never open.
5. Tell the person when `isKept` is false and they are about to close the window.

## Limits

- What was made in the last moment before a kill, some milliseconds, isn't on disk yet.
- One outbox is held in memory whole. `maxBytes` bounds it on disk, and the store has a bound for everything together.
- A browser may delete a site's storage. A desktop app's web view keeps it with the app's data.
- The document itself isn't kept, so without a connection a restarted window can't show it. A sealed copy for that will go into the same database, under the same scopes, keys and `forget`.

## Checks

| Check | What it covers |
| --- | --- |
| [`Outbox`](../state/tla/Outbox.tla) | Windows that open, die and take over, a write that lands late, lost answers, refusals, a disk that fails, and forgetting. Also windows that can't see each other. 3,183 states, and 1,077,931 in the largest of four wider runs, with seven planted faults |
| `test/anything.test.ts` | Every call to the disk broken in five ways, and seeded runs with up to three windows. `SEEDS` chooses how many |
| `checkStore` | What a store must do. Run it on a store of your own |
| `e2e/kill.mjs` | A real Chromium with two writing windows, killed again and again |

The model has no more than three windows and three changes. Sizes, keys and retries are only in the tests.
