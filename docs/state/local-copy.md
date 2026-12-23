---
id: "local-copy"
title: "Open what was seen before without a connection"
kind: "statechart"
status: "implemented"
summary: "A window keeps a sealed copy of what the service gave it. Once the
  service says that the person may not have it, the copy goes, and no window can
  write to it again."
parent: "sync"
sources:
  [
    "clients/web/src/model/copy.ts",
    "clients/web/src/application/copy.ts",
    "clients/web/src/application/ports.ts",
    "docs/design/local-copy.md"
  ]
sourceRevision: "f75e4e6b0a3bec3a826894baf1c459bac2e06713"
diagramLinks: {}
model:
  spec: tla/LocalCopy.tla
  config: tla/LocalCopy.cfg
modelCheck:
  sourceRevision: "f75e4e6b0a3bec3a826894baf1c459bac2e06713"
  checker: tlc-1.7.4
  date: 2026-12-23T02:15:12.045Z
  config: tla/LocalCopy.cfg
  modelDigest: 3870b01f3249db318cbac24231776827f8670b4c4683d2246b74cd2ed89c713c
  states: 1083
  held:
    - TypedStays
    - RefusedStaysGone
    - NoCopyNoPieces
    - CopyIsWhole
    - OnlyWhatTheServiceHas
  broke: []
  unchecked: []
---
# Show a document on a train

Somebody read a document yesterday. Today they open the app without a connection, and it is there, with what they typed since. If they lost access meanwhile, it goes as soon as the app is online.

```mermaid
stateDiagram-v2
  [*] --> Away
  Away --> Looked: read the copy and its number
  Looked --> In: the service let the window in
  Looked --> Away: the service refused, drop the copy
  In --> In: write the whole thing, then what is new
  In --> Away: the service refused, drop the copy
  In --> Looked: look again after a lost connection
  In --> Stale: the copy was dropped or started over by somebody else
  Stale --> Looked: look again
```

Each window is in one of these states for each thing. The disk has the copy itself: sealed pieces that can be put together in any order, and a number that every drop changes.

| If this happens | Then |
| --- | --- |
| There is no connection | The window shows the pieces and all unsent changes, and stays at Looked |
| This window's change is answered | In one transaction it stops being unsent and becomes a piece |
| It is answered before the whole thing was written | The window writes it together with that |
| The copy was dropped or started over since the answer | The change stops being unsent and isn't added to the next copy |
| The service's answer comes after a newer look or a refusal | Nothing happens. Only the answer to the newest look counts |
| A change is refused for good | It was never in the copy |
| The service refuses the person | The copy is deleted, and tried again until it is |
| Another window was let in before that and writes after it | It has an older number, is refused, and has to look and ask again |
| The window dies during a write | The write lands whole or not at all |
| There are many pieces | One takes the place of those that were read |
| A piece can't be opened | Nothing is shown. The whole thing takes the place of all pieces when the service gives it |
| There is no room | Copies that were looked at longest ago go first. Unsent changes never do |
| The scope is forgotten | Its copies go too |

**Not covered here:** what a piece means, a service that lost something it had, when to ask the service, and where the key comes from. See the [design](../design/local-copy.md).
