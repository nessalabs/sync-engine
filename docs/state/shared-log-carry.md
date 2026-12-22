---
id: "shared-log-carry"
title: "Carry a log to a remote room"
kind: "statechart"
status: "proposed"
summary: "A carrier takes a room's changes one number at a time and has at most one of its own waiting, so both sides end the same after any loss."
parent: "sync"
sources: ["docs/design/publishing-and-shared-logs.md"]
sourceRevision: "876ea7de4b17ef75ecf0fe81fafd225ae7821069"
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
| Someone outside sends what the log can't take | The rest is still read. Then the room's content is replaced, and no other change is lost |

**Not covered here:** the room's messages, its keys, and who may join. See the [design](../design/publishing-and-shared-logs.md#carrying-a-log-to-a-room-elsewhere).
