/**
 * Kills a real Chromium again and again while two of its windows keep writing, and checks
 * that every change a window had handed out as kept is there afterwards, once and in order.
 * A third keeps a copy of something, and all it called whole can be shown afterwards.
 *
 *   npm run build && node e2e/kill.mjs [rounds]
 *
 * Needs `playwright` and its Chromium. The profile is a new folder that is deleted.
 */
import { execFileSync } from "node:child_process"
import { mkdtemp, readFile, rm } from "node:fs/promises"
import { createServer } from "node:http"
import { createRequire } from "node:module"
import { tmpdir } from "node:os"
import { join } from "node:path"

const { chromium } = createRequire(import.meta.url)("playwright")
const rounds = Number(process.argv[2] ?? 20)
const dist = new URL("../dist/", import.meta.url)

const page = `<!doctype html><script type="module">
import { copies, indexedDbOutboxStore, outboxes, webLockMakers } from "/dist/index.js"
const mask = async (bytes) => bytes.map((byte) => byte ^ 0x55)
const lock = { key: "k", seal: mask, open: mask }
const store = indexedDbOutboxStore()
const all = outboxes({ store, makers: webLockMakers() })
const box = await all.open({ scope: "ana", stream: "page" })
await box.unlock(lock)
const told = new Set()
const text = (bytes) => new TextDecoder().decode(bytes)
const names = () => box.view().unsent.map(({ bytes }) => text(bytes))
globalThis.names = names
globalThis.clear = async () => {
  for (let batch = box.next(1e9); batch; batch = box.next(1e9)) box.answered(batch)
  return await box.close()
}
globalThis.write = async (name) => {
  for (let count = 0; ; count += 1) {
    box.add(new TextEncoder().encode(name + ":" + count))
    const batch = box.view().trouble ? undefined : box.next(1e9)
    if (batch) {
      const news = batch.changes.map(({ bytes }) => text(bytes)).filter((one) => !told.has(one))
      for (const one of news) told.add(one)
      if (news.length) void fetch("/kept", { method: "POST", body: JSON.stringify(news) })
      box.unanswered(batch)
    }
    await new Promise((go) => setTimeout(go, count % 3))
  }
}
const doc = { scope: "ana", stream: "doc" }
const words = (bytes) => text(bytes).split(" ").filter(Boolean)
const packed = (all) => new TextEncoder().encode([...new Set(all)].join(" "))
const copy = copies({ store }).open(doc, lock, (pieces) => packed(pieces.flatMap(words)))
globalThis.shown = async () => {
  const { pieces, unsent } = await copy.look()
  if (!pieces) return undefined
  return [...pieces, ...unsent.map(({ bytes }) => bytes)].flatMap(words)
}
globalThis.keep = async (name) => {
  const mine = await all.open(doc)
  await mine.unlock(lock)
  const looked = await copy.look()
  const has = new Set()
  copy.letIn(looked, packed([]))
  for (let count = 0; ; count += 1) {
    mine.add(packed([name + ":" + count]))
    const batch = count % 3 ? mine.next(1e9) : undefined
    for (const { bytes } of batch?.changes ?? []) has.add(text(bytes))
    if (batch) mine.answered(batch, copy)
    if (count % 7 === 0) {
      has.add(name + ":heard" + count)
      copy.heard(packed([name + ":heard" + count]))
    }
    if (copy.view().isWhole) {
      const news = [...has].filter((one) => !told.has(one))
      for (const one of news) told.add(one)
      if (news.length) void fetch("/kept", { method: "POST", body: JSON.stringify(news) })
    }
    await new Promise((go) => setTimeout(go, count % 3))
  }
}
globalThis.isReady = true
</script>`

const kept = new Set()
const server = createServer(async (request, response) => {
  if (request.url === "/kept") {
    let body = ""
    try {
      for await (const part of request) body += part
    } catch {
      return // The browser was killed while it told.
    }
    for (const name of JSON.parse(body)) kept.add(name)
    return response.end()
  }
  if (!request.url.startsWith("/dist/")) {
    return response.setHeader("content-type", "text/html").end(page)
  }
  response.setHeader("content-type", "text/javascript")
  response.end(await readFile(new URL(request.url.slice("/dist/".length), dist)))
})
await new Promise((ready) => server.listen(0, "127.0.0.1", ready))
const url = `http://127.0.0.1:${server.address().port}/`
const profile = await mkdtemp(join(tmpdir(), "nessa-outbox-"))

async function browser() {
  const context = await chromium.launchPersistentContext(profile)
  const open = async () => {
    const window = await context.newPage()
    await window.goto(url)
    await window.waitForFunction(() => globalThis.isReady)
    return window
  }
  return { context, open }
}

/** The browser and everything it started, all at once. */
function kill() {
  const all = execFileSync("ps", ["-eo", "pid,args"], { encoding: "utf8" })
  for (const line of all.split("\n")) {
    if (!line.includes(`--user-data-dir=${profile}`)) continue
    try {
      process.kill(Number(line.trim().split(" ")[0]), "SIGKILL")
    } catch {
      // It ended with the one before.
    }
  }
}

let checked = 0
let copied = 0
try {
  for (let round = 0; round < rounds; round += 1) {
    kept.clear()
    const first = await browser()
    for (const name of ["a", "b"]) {
      const window = await first.open()
      window.evaluate((who) => globalThis.write(who), `${name}${round}`).catch(() => {})
    }
    const keeper = await first.open()
    keeper.evaluate((who) => globalThis.keep(who), `doc${round}`).catch(() => {})
    await new Promise((go) => setTimeout(go, 150 + ((round * 137) % 1500)))
    kill()
    await first.context.close().catch(() => {})
    const isOfDoc = (name) => name.startsWith("doc")
    const reported = [...kept].filter((name) => !isOfDoc(name))
    const whole = [...kept].filter(isOfDoc)
    if (reported.length === 0) throw new Error("nothing was kept")

    const second = await browser()
    const window = await second.open()
    const found = await window.evaluate(() => globalThis.names())
    const lost = reported.filter((name) => !found.includes(name))
    if (lost.length > 0) throw new Error(`round ${round} lost ${lost.join(" ")}`)
    if (new Set(found).size !== found.length)
      throw new Error(`round ${round} has some twice`)
    for (const name of ["a", "b"]) {
      const counts = found
        .filter((one) => one.startsWith(name))
        .map((one) => Number(one.split(":")[1]))
      if (counts.some((count, index) => count !== index)) {
        throw new Error(`round ${round}: ${name} is out of order: ${counts.join(" ")}`)
      }
    }
    const shown = await window.evaluate(() => globalThis.shown())
    const missing = whole.filter((name) => !shown?.includes(name))
    if (missing.length > 0)
      throw new Error(`round ${round} can't show ${missing.join(" ")}`)
    checked += reported.length
    copied += whole.length
    if (!(await window.evaluate(() => globalThis.clear()))) throw new Error("not cleared")
    await second.context.close()
  }
  if (copied === 0) throw new Error("no copy was ever whole")
  console.log(JSON.stringify({ ok: true, rounds, checked, copied }))
} finally {
  kill()
  server.close()
  await rm(profile, { recursive: true, force: true })
}
