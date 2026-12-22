---
id: "publishing-run"
title: "Turn publishing on and off"
kind: "statechart"
status: "implemented"
summary: "Each turning on is a run named by the shelf. A run that wasn't stopped before a sign-out stays owed, and only its own account can stop it."
parent: "sync"
sources: ["src/publishing/domain/standing.rs", "src/publishing/application/runs.rs", "src/publishing/application/leave.rs", "src/publishing/application/ask.rs", "docs/design/publishing-and-shared-logs.md"]
sourceRevision: "c447641c497105b44ccf0a1728f876db64212e9a"
diagramLinks: {}
model:
  spec: tla/PublishingRun.tla
  config: tla/PublishingRun.cfg
---

# Leave nothing open behind you

You sign out on a train without a connection. The sign-out has to finish, and your copies still have to go. So the stop is written down, and it is the first thing done when you are back.

```mermaid
stateDiagram-v2
  [*] --> Off
  Off --> Starting: turned on
  Starting --> On: the shelf named the run
  Starting --> Starting: too old to ask again, turned on once more
  Starting --> Off: too old to ask again, no run open
  On --> Starting: refused, another run is open
  On --> Off: no run is open
  Starting --> Stopping: turned off, or the account left
  On --> Stopping: turned off, or the account left
  Stopping --> Off: seen closed
```

The publisher saves the state for each account. The shelf owns the runs.

| If this happens | Then |
| --- | --- |
| A start got no answer and the account leaves | The same request is asked again to learn its run, then that run is stopped |
| The shelf has already forgotten that request | The open runs are read instead |
| Someone turns it on once more after that | A new start is asked, so it stays on |
| Turning on failed because the disk was slow, and the write lands after a sign-out | The sign-out wrote the state again, also when it was off, so the late write is refused |
| The shelf is put back from a backup | Its run has a new number. It starts again and looks into every entry |
| Another device stopped the run | Publishing turns off here. It never starts again by itself |
| Another account signs in | Work stops at once. The first account's run waits for that account |
| The sign-out can't be written down | It finishes anyway. The stop is kept in memory and written before any other work of that account. A restart before that forgets it |
| Someone turns publishing on during a sign-out | It is refused |

**Not covered here:** how long a sign-out waits. See the [design](../design/publishing-and-shared-logs.md#leaving).
