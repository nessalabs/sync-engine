---
id: "shelf-read"
title: "Read what another device published"
kind: "statechart"
status: "implemented"
summary: "A read shows something only in the session it began in, from one entry that isn't older than one seen before, and leaves nothing on disk."
parent: "sync"
sources: ["src/publishing/application/reader.rs", "src/publishing/application/opening.rs", "docs/design/publishing-and-shared-logs.md"]
sourceRevision: "bcde542baf2e97d83923d6ab8dc31ec7a76027c1"
diagramLinks: {}
model:
  spec: tla/ShelfRead.tla
  config: tla/ShelfRead.cfg
---

# Show a file only to whoever asked for it

Your desktop is off, and you open one of its files on your laptop. The laptop reads the encrypted copy from the server. If you sign out while it loads, the file must not appear on the screen of whoever signs in next.

```mermaid
stateDiagram-v2
  [*] --> Begun: signed in
  Begun --> Opened: a held entry of this session
  Begun --> Opened: the shelf's entry, checked and not older than one seen
  Begun --> NotShown: can't be trusted, or not there
  Opened --> Begun: one of its parts went, once
  Opened --> Shown: still the same session
  Opened --> NotShown: another session
  Shown --> [*]
  NotShown --> [*]
```

The reader holds a few opened keys, one entry and one part, all of one session, in memory.

| If this happens | Then |
| --- | --- |
| The entry is replaced while a long file is read | The file goes on from the entry that is held for 10 seconds. If its parts are gone, the new entry is read, once |
| The shelf shows an older entry | It isn't shown. The newest revision seen is saved here |
| Somebody signs out during a read, and is back at its end | Nothing is shown. The next read begins with nothing held |
| The host forgets while a read is under way | The read still ends, but puts nothing back |
| One entry in a list can't be read | It is named, and the others are shown |

**Not covered here:** what an entry holds, and how its maker is checked. That is the host's `Opening`. See the [design](../design/publishing-and-shared-logs.md#reading-what-another-device-published).
