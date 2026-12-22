---
id: "published-item"
title: "Publish one item"
kind: "statechart"
status: "implemented"
summary: "A publisher writes down that an entry may be on the shelf before it sends anything, so an entry nobody remembers can't exist."
parent: "sync"
sources: ["src/publishing/domain/item.rs", "src/publishing/application/send.rs", "src/publishing/application/remove.rs", "src/publishing/application/follow.rs", "docs/design/publishing-and-shared-logs.md"]
sourceRevision: "c447641c497105b44ccf0a1728f876db64212e9a"
diagramLinks: {}
model:
  spec: tla/PublishedItem.tla
  config: tla/PublishedItem.cfg
---

# Keep one entry saying what its item says

You change a report on your laptop. Its encrypted copy on the server should say the same a moment later, and disappear when you stop sharing it. The server can't read the copy, so the laptop has to know what is there.

```mermaid
stateDiagram-v2
  [*] --> No
  No --> Maybe: wanted, written down before sending
  Maybe --> Says: the shelf saved it
  Says --> Maybe: the item changed
  Says --> Maybe: comparing finds it missing or too old
  Maybe --> Leaving: not wanted
  Says --> Leaving: not wanted
  Leaving --> No: the shelf says it is gone
  Leaving --> Says: wanted again, and the shelf saved it
```

The publisher saves this state. The shelf owns the attempt that may write to an entry and the entry's revision.

| If this happens | Then |
| --- | --- |
| The process stops after the shelf saved | The state is still Maybe. The next round reads the entry, sees it is right, and writes that down |
| The item changes while it is sent | The change that was read is written down, not the newest. The item is sent again |
| A save arrives after a removal | The removal ended its attempt, so the shelf refuses it |
| The item is wanted again while a removal is on its way | The entry the shelf still shows is not trusted. The state stays Leaving until a new save is answered |
| A write to the publisher's own store lands late | It names the version it was made from, so the store refuses it |
| The shelf loses the entry | The next comparison finds that and sends it again |
| The shelf is put back from a backup | Its run has a new number, so every entry is looked into again. An old entry can have the revision that is known here |

**Not covered here:** what the entry holds, and keys. See the [design](../design/publishing-and-shared-logs.md#publishing).
