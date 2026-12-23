---
id: "outbox"
title: "Keep unsent changes on the sender's disk"
kind: "statechart"
status: "implemented"
summary: "A window writes each change to its own disk before it is sent, or says
  that it can't, and clears it only once it was answered. What a dead window
  left is taken over whole."
parent: "sync"
sources:
  [
    "clients/web/src/model/queue.ts",
    "clients/web/src/application/outbox.ts",
    "clients/web/src/application/ports.ts",
    "docs/design/outbox.md"
  ]
sourceRevision: "91cf3cad6cb2721506020ec4d41928c970a940a1"
diagramLinks: {}
model:
  spec: tla/Outbox.tla
  config: tla/Outbox.cfg
modelCheck:
  sourceRevision: "91cf3cad6cb2721506020ec4d41928c970a940a1"
  checker: tlc-1.7.4
  date: 2026-12-23T03:39:36.633Z
  config: tla/Outbox.cfg
  modelDigest: 1d3f3aa29a90b4284a782e119098ca5a026f85f03abb12e8fb964b8a65741818
  states: 1882
  held:
    - KeptIsSafe
    - DiskFirst
    - InOrder
    - OneHolder
    - ForgottenStaysGone
    - DiskAgrees
  broke: []
  unchecked: []
---
# Keep what somebody did until the service has it

Somebody types on a train without a connection and closes the app. The next day they open it, and what they typed is sent.

```mermaid
stateDiagram-v2
  [*] --> Unsent: made
  Unsent --> Kept: on disk
  Unsent --> Out: sent, because the disk refuses
  Kept --> Out: handed out to be sent
  Out --> Kept: no answer, or the window died
  Out --> Cleared: answered
  Out --> Aside: refused for good
  Kept --> Aside: the host gives up
  Aside --> Cleared: the person has seen it
  Kept --> Cleared: the scope was forgotten
  Cleared --> [*]
```

One outbox owns the unsent changes that one window made to one thing. Its queue in memory is the truth while the window lives. The disk follows it, one write at a time.

| If this happens | Then |
| --- | --- |
| The window dies before a change was written | That change is lost, unless it had gone out from memory because the disk refused. It was never reported as kept |
| It dies later, at any moment | Another window takes over all it left, in order. What was already answered but not cleared is sent again under the same id |
| Its last write lands after it died | It lands before the takeover, and is taken too, or it is refused |
| Two windows open at once after that | One of them gets all of it |
| The other window is still alive | Its changes are left alone |
| The disk fails or is full | Changes go out from memory, and the host can say that they aren't kept. The write is tried again |
| There is no key yet | The same, until there is one. Nothing unsealed is ever written |
| A change is refused for good | It stays on disk with the reason until the person has seen it |
| The scope is forgotten | Everything of it goes, and a write that was on its way is refused |

A receiver must be able to get a change twice. Each has an id that never changes, for receivers that have to look.

**Not covered here:** what the bytes mean, when to send, and what is typed while the app has never had the document. See the [design](../design/outbox.md).
