---
id: "shared-log"
title: "Share one log between many writers"
kind: "statechart"
status: "proposed"
summary: "One session writes a log at a time. A change is checked, saved together with what the host records about it, and only then shown."
parent: "sync"
sources: ["docs/design/publishing-and-shared-logs.md"]
sourceRevision: "876ea7de4b17ef75ecf0fe81fafd225ae7821069"
diagramLinks: {}
---

# Show a change only when it is saved

Two people and an agent edit one document. Everyone should end up with the same text, and nobody should see words that a crash can still take back.

```mermaid
stateDiagram-v2
  [*] --> Closed
  Closed --> Ready: claim the log and read it
  Ready --> Saving: a change was checked and merged
  Saving --> Ready: saved, then shown
  Saving --> Closed: failed or no answer
  Ready --> Closed: idle or stopped
  Ready --> Gone: removed
  Saving --> Gone: removed
  Closed --> Gone: removed
  Gone --> [*]
```

The log owns the order, who may write, and the receipts of requests. The session owns the merged text while it is open.

| If this happens | Then |
| --- | --- |
| A write gets no answer | The session ends, because its text may be ahead of the log. The next one reads what was saved |
| That write arrives later | After the next claim it is refused |
| An agent asks the same edit again | Its receipt answers. The edit isn't made twice |
| The process stops after a change was saved | What the host owes for it was saved in the same write |
| The process stops while a version is owed | The next session sees the text at that place while it reads the log, and the version is made from that |
| An edit is refused | It was tried on a copy, so the session's text is as before |
| A person's access ends | A change is asked about right before it is taken, so at most one is still on its way. They may be shown changes until the session is told or asks again |

The [model](tla/SharedLog.tla) has 74,518 states, more than the docs viewer checks, so this page has no badge. CI runs it with `scripts/verify-publishing-models.py`, along with [planted faults](../../verification/state-models/wide-controls.json).

**Not covered here:** how two edits merge, writer numbers, size limits and who is present. The model takes as given that merging gives the same text in any order. See the [design](../design/publishing-and-shared-logs.md#shared-logs).
