---
id: "shared-log-carry"
title: "Carry a log to a remote room"
kind: "statechart"
status: "implemented"
summary: "A carrier takes a room's changes one number at a time and has at most one of its own waiting, so both sides end the same after any loss."
parent: "sync"
sources: ["src/shared_log/domain/room.rs", "src/shared_log/application/carry.rs", "docs/design/publishing-and-shared-logs.md"]
sourceRevision: "34c9bcb84a72c81f3efb06c3718486496cb1a68f"
diagramLinks: {}
model:
  spec: tla/SharedLogCarry.tla
  config: tla/SharedLogCarry.cfg
---

# Keep a room elsewhere the same as the log

A friend outside your network edits a page you shared. They reach only a room on a server that can't read the page. Your computer carries changes both ways.

```mermaid
stateDiagram-v2
  [*] --> Away
  Away --> Reading: joined
  Reading --> Reading: took the next change
  Reading --> Even: nothing left to take
  Even --> Reading: the room has a new change
  Even --> Waiting: sent what the room lacks
  Waiting --> Reading: our change came back in order
  Reading --> Unfit: a change the log can't take
  Unfit --> Away: replaced under a new generation
  Reading --> Away: connection lost
  Waiting --> Away: connection lost
  Even --> Away: connection lost
```

The room owns its order and its generation. The carrier's state is memory. After a stop it starts from the room again.

| If this happens | Then |
| --- | --- |
| The answer to our change is lost | It is sent again under the same id, and the room keeps it once |
| The carrier stops | It loads the room's saved copy and the changes after it. Merging the same change twice adds nothing |
| That copy can't be opened, or the log can't take it | The rest is still read. Then the room's content is replaced from the log. What was only in that copy is lost |
| The room starts over | Nothing from the earlier generation counts any more |
| The room was put back and lost changes | It begins under a new generation, and gets what it lacks from the log |
| The log goes back to an earlier moment, after a power cut or from a backup | The room still has what the log lost. The carrier brings it back, with all that was typed on top |
| A change is too large for the room | Its content is replaced, with the change in it |
| Someone sends a change while we replace the content | The room refuses the replacement. The change is read, and the replacement is made again |
| Someone outside sends what the log can't take | The rest is still read. Then the room's content is replaced, and no other change is lost |

`Carry` does no I/O. The host talks to the room, and gives each change to the log before it tells the carrier. What the carrier has taken is never read again, so the other order could lose a change.

**Not covered here:** the room's messages, its keys, and who may join. See the [design](../design/publishing-and-shared-logs.md#carrying-a-log-to-a-room-elsewhere).
