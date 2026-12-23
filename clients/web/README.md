# nessa-sync for web clients

Keeps what somebody did in a window on that computer's disk until the service has it, and a sealed copy of what they had open. It carries bytes, has no dependencies, and knows nothing about your data or your service. [How it works, and why](../../docs/design/outbox.md).

```ts
import { indexedDbOutboxStore, outboxes, webLockMakers } from "@nessalabs/nessa-sync-web"

const all = outboxes({ store: indexedDbOutboxStore(), makers: webLockMakers() })
const box = await all.open({ scope: "ana at home", stream: "page 7" })
await box.unlock(lock) // yours: { key, seal, open }

box.add(bytes)
box.onChange(go)
go() // for what was left by a window that is gone

function go() {
  const { aside, isKept } = box.view()
  show(aside) // refused for good, each with its reason; box.dropAside(ids) once seen
  warnBeforeClosing(!isKept)
  void send()
}

async function send() {
  const batch = box.next(1024 * 1024)
  if (batch === undefined) return
  try {
    await service.save(batch.changes) // may get the same change twice, under the same id
    box.answered(batch)
  } catch (error) {
    if (isRefusal(error)) box.refused(batch, error.code)
    else setTimeout(() => box.unanswered(batch), 1000)
  }
}
```

`next` hands out what is on disk. While `box.view().trouble` says why nothing can be put there, it hands out changes that aren't, so ask `isKept` whether something would survive.

After a restart, `all.left()` names what still has something to send.

## Opening without a connection

A sealed copy of what the service gave, for things made of pieces that merge in any order, such as Yjs documents. [How it works](../../docs/design/local-copy.md).

```ts
import { copies } from "@nessalabs/nessa-sync-web"

const store = indexedDbOutboxStore() // the same one as above
const kept = copies({ store })
const copy = kept.open(box.place, lock, (pieces) => Y.mergeUpdates([...pieces]))

async function join() {
  const shown = await copy.look() // before every time the service is asked
  const { pieces, unsent } = shown
  if (pieces) show([...pieces, ...unsent.map(({ bytes }) => bytes)])
  try {
    const whole = await service.join()
    show([whole, ...unsentNow()]) // from the start, not on top of what was shown
    copy.letIn(shown, whole) // only what the service has
  } catch (error) {
    if (isNoAccess(error)) await copy.shutOut() // never for a connection that failed
  }
}

service.onChange((bytes) => copy.heard(bytes))
box.answered(batch, copy) // in send(), so that the copy has it too
```

When `copy.view().isStale`, join again after a while. After each new connection, ask the service about every place in `await kept.all()`, and `kept.drop` those that it refuses.

The key has to be there without a connection, and not in the open on the same disk.

Pin a reviewed commit. With pnpm, in `package.json`:

```json
"@nessalabs/nessa-sync-web": "github:nessalabs/sync-engine#<commit>&path:/clients/web"
```

The package is built when it is installed, so pnpm has to be allowed to do that, in `pnpm-workspace.yaml`:

```yaml
allowBuilds:
  "@nessalabs/nessa-sync-web@https://codeload.github.com/nessalabs/sync-engine/tar.gz/<commit>#path:/clients/web": true
```

`/model` has the queue as pure functions, for a host that checks its own states with it. `/testing` has a store and makers in memory, and `checkStore` for a store of your own.

```sh
npm ci
npm run check && npm run format && npm test
npm run build && node e2e/kill.mjs   # kills a real Chromium, needs Playwright
```
