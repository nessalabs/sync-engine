import { expect, test } from "vitest"
import { copies, MOST_PIECES, type Shown } from "../src/index.ts"
import {
  bytes,
  Computer,
  lock,
  merge,
  packed,
  page,
  settle,
  text,
  words,
  type Break,
  type Window,
} from "./world.ts"

const BREAKS: readonly Break[] = ["die-before", "die-after", "fail", "full", "slow"]

/** The service's document, and whether the person may see it. */
class Server {
  readonly log = new Set<string>()
  isOpen = true
  /** How often access ended or came back. */
  turn = 0

  constructor(...log: readonly string[]) {
    for (const word of log) this.log.add(word)
  }

  turns(): void {
    this.isOpen = !this.isOpen
    this.turn += 1
  }
}

/** What a host does with one window. */
class Host {
  /** What the service has, as far as it heard. */
  has = new Set<string>()
  isIn = false
  /** What it showed before the service was asked. Undefined without a copy. */
  shown: Set<string> | undefined

  constructor(
    readonly window: Window,
    readonly server: Server,
  ) {}

  /** What the newest look returned, and answers of the service that are on their way. */
  looked: Shown = { pieces: undefined, unsent: [] }
  readonly replies: (() => void)[] = []
  isAsking = false
  /** Which copy it knew when a word was answered. */
  readonly answers = new Map<string, number | undefined>()

  #looks = 0

  /** Answers whether no other look came after it. Only the newest may ask. */
  async look(): Promise<boolean> {
    this.isIn = this.isAsking = false
    this.has = new Set()
    this.#looks += 1
    const nth = this.#looks
    const looked = await this.window.copy.look()
    if (nth !== this.#looks) return false
    this.looked = looked
    const { pieces, unsent } = this.looked
    const all = [...(pieces ?? []), ...unsent.map((one) => one.bytes)]
    this.shown = pieces && new Set(all.flatMap(words))
    return true
  }

  /** Asks the service, whose answer comes when somebody takes it from `replies`. */
  ask(startsOver = false): void {
    const [whole, { looked }] = [[...this.server.log], this]
    this.isAsking = true
    this.replies.push(() => {
      if (looked === this.looked) {
        for (const word of whole) this.has.add(word)
        this.isIn = true
      }
      this.window.copy.letIn(looked, packed(whole), { startsOver })
    })
  }

  async join(startsOver = false): Promise<void> {
    if (!this.server.isOpen) return await this.window.copy.shutOut()
    this.ask(startsOver)
    this.replies.pop()!()
  }

  type(word: string): void {
    this.window.box.add(bytes(word))
  }

  send(): void {
    if (!this.isIn && !this.isAsking) return
    if (!this.server.isOpen) return
    const { box, copy } = this.window
    const batch = box.next(1)
    if (batch === undefined) return
    for (const word of batch.changes.flatMap((one) => words(one.bytes))) {
      this.server.log.add(word)
      this.has.add(word)
    }
    box.answered(batch, {
      arrived: (changes) => {
        const number = copy.arrived(changes)
        for (const word of changes.flatMap(words)) this.answers.set(word, number)
        return number
      },
    })
  }

  /** Sends the next change, which the service refuses, and answers what that was. */
  sendBad(): readonly string[] {
    const { box } = this.window
    const batch = this.isIn && this.server.isOpen ? box.next(1) : undefined
    if (batch === undefined) return []
    const bad = batch.changes.flatMap((one) => words(one.bytes))
    if (bad.some((word) => this.server.log.has(word))) {
      box.unanswered(batch)
      return []
    }
    box.refused(batch, "no")
    box.dropAside(box.view().aside.map(({ id }) => id))
    return bad
  }

  hear(): void {
    if (!this.isIn && !this.isAsking) return
    if (!this.server.isOpen) return
    const news = [...this.server.log].filter((word) => !this.has.has(word))
    if (news.length === 0) return
    for (const word of news) this.has.add(word)
    this.window.copy.heard(packed(news))
  }
}

async function onDisk(computer: Computer) {
  const { number, pieces, unsent } = await computer.store.look(page, "k")
  const read = async (all: readonly { sealed: Uint8Array; id: string }[]) => {
    const opened = all.map((one) => lock().open(one.sealed, page, one.id))
    return new Set((await Promise.all(opened)).flatMap((data) => words(data!)))
  }
  return {
    number,
    isThere: pieces !== undefined,
    count: pieces?.length ?? 0,
    copy: await read(pieces ?? []),
    unsent: await read(unsent),
  }
}

async function looked(
  computer: Computer,
  server: Server,
  breaks?: ReadonlyMap<number, Break>,
): Promise<Host> {
  const window = await computer.window(breaks)
  await window.box.unlock(lock())
  const host = new Host(window, server)
  await host.look()
  return host
}

async function joined(computer: Computer, server: Server): Promise<Host> {
  const host = await looked(computer, server)
  await host.join()
  await quiet(host.window)
  return host
}

/** Everything is written, also what waits for a timer or was slow. */
async function quiet(...windows: readonly Window[]): Promise<void> {
  for (let round = 0; round < 6; round += 1) {
    await settle()
    for (const window of windows) {
      window.goOn()
      window.tick()
    }
  }
  await settle()
}

test("a window that opens without a connection shows all there was", async () => {
  const [computer, server] = [new Computer(), new Server("theirs")]
  const first = await joined(computer, server)
  expect(first.shown).toBeUndefined()
  first.type("sent")
  await quiet(first.window)
  first.send()
  server.log.add("later")
  first.hear()
  first.type("unsent")
  await quiet(first.window)
  expect(first.window.copy.view()).toEqual({ isStale: false, isWhole: true })
  first.window.kill()

  const second = await looked(computer, server)
  expect([...second.shown!].sort()).toEqual(["later", "sent", "theirs", "unsent"])
  for (const { sealed } of (await computer.store.look(page, "k")).pieces ?? []) {
    expect(text(sealed)).not.toMatch(/theirs|sent|later/)
  }
})

test("what arrived before it was on disk is in the copy too", async () => {
  const [computer, server] = [new Computer(), new Server()]
  const host = await joined(computer, server)
  computer.store.put = async () => "full"
  host.type("quick")
  await settle()
  expect(host.window.box.view().trouble).toBe("full")
  host.send()
  await quiet(host.window)
  expect((await onDisk(computer)).copy).toEqual(new Set(["quick"]))
})

test("what is answered while the whole thing is written is in the copy too", async () => {
  const [computer, server] = [new Computer(), new Server()]
  const window = await computer.window()
  await window.box.unlock(lock())
  const host = new Host(window, server)
  host.type("mine")
  await settle()
  await host.look()
  const begin = computer.store.begin.bind(computer.store)
  let goOn = () => {}
  const slow = new Promise<void>((go) => (goOn = go))
  computer.store.begin = async (...given) => {
    await slow
    return await begin(...given)
  }
  await host.join()
  await settle()
  host.send()
  await settle()
  const before = await onDisk(computer)
  expect([before.isThere, before.unsent.size]).toEqual([false, 0])
  goOn()
  await quiet(window)
  expect((await onDisk(computer)).copy).toEqual(new Set(["mine"]))
})

test("the copy never has what waits to be sent or was refused", async () => {
  const [computer, server] = [new Computer(), new Server()]
  const window = await computer.window()
  await window.box.unlock(lock())
  const host = new Host(window, server)
  host.type("bad")
  await host.look()
  await host.join()
  await quiet(window)
  expect(await onDisk(computer)).toMatchObject({
    copy: new Set(),
    unsent: new Set(["bad"]),
  })
  expect(host.sendBad()).toEqual(["bad"])
  await quiet(window)
  expect(await onDisk(computer)).toMatchObject({ copy: new Set(), unsent: new Set() })
})

test("losing access deletes the copy, and no window brings it back", async () => {
  const [computer, server] = [new Computer(), new Server("secret")]
  const one = await joined(computer, server)
  const other = await joined(computer, server)
  expect((await onDisk(computer)).copy.has("secret")).toBe(true)
  server.turns()
  await one.window.copy.shutOut()
  other.window.copy.heard(bytes("secret"))
  await quiet(one.window, other.window)
  other.window.copy.letIn(other.looked, bytes("secret"))
  await quiet(one.window, other.window)
  expect(await onDisk(computer)).toMatchObject({ isThere: false, copy: new Set() })
  expect(other.window.copy.view()).toEqual({ isStale: true, isWhole: false })

  server.turns()
  await other.look()
  await other.join()
  await quiet(other.window)
  expect((await onDisk(computer)).copy).toEqual(new Set(["secret"]))
})

test("a refusal during a look wins", async () => {
  const [computer, server] = [new Computer(), new Server("secret")]
  const host = await joined(computer, server)
  const look = computer.store.look.bind(computer.store)
  let goOn = () => {}
  computer.store.look = async (place, key) => {
    const found = await look(place, key)
    await new Promise<void>((go) => (goOn = go))
    return found
  }
  const looking = host.window.copy.look()
  await settle()
  computer.store.look = look
  const shuttingOut = host.window.copy.shutOut()
  goOn()
  const shown = await looking
  expect(shown.pieces).toBeUndefined()
  await shuttingOut
  host.window.copy.letIn(shown, bytes("secret"))
  await quiet(host.window)
  expect((await onDisk(computer)).isThere).toBe(false)
})

test("an answer from before a refusal is too late", async () => {
  const [computer, server] = [new Computer(), new Server("secret")]
  const host = await joined(computer, server)
  await host.look()
  host.ask()
  server.turns()
  await host.window.copy.shutOut()
  await host.look()
  host.replies.pop()!()
  await quiet(host.window)
  expect(host.window.copy.view().isWhole).toBe(false)
  expect((await onDisk(computer)).isThere).toBe(false)
})

test("a second refusal deletes what came after the first", async () => {
  const [computer, server] = [new Computer(), new Server("secret")]
  const [host, other] = [await joined(computer, server), await looked(computer, server)]
  const drop = computer.store.drop.bind(computer.store)
  let goOn = () => {}
  computer.store.drop = async (place, key) => {
    await drop(place, key)
    computer.store.drop = drop
    await new Promise<void>((go) => (goOn = go))
  }
  const first = host.window.copy.shutOut()
  await settle()
  await other.look()
  await other.join()
  await quiet(other.window)
  expect((await onDisk(computer)).isThere).toBe(true)
  const second = host.window.copy.shutOut()
  goOn()
  await Promise.all([first, second])
  expect((await onDisk(computer)).isThere).toBe(false)
})

test("what arrives while the service is asked is in the copy too", async () => {
  const [computer, server] = [new Computer(), new Server("old")]
  const host = await looked(computer, server)
  host.type("mine")
  await settle()
  host.ask()
  host.send()
  server.log.add("theirs")
  host.hear()
  await quiet(host.window)
  expect((await onDisk(computer)).unsent.size).toBe(0)
  host.replies.pop()!()
  await quiet(host.window)
  expect((await onDisk(computer)).copy).toEqual(new Set(["old", "mine", "theirs"]))
})

test("what arrived for a copy that was replaced isn't in the new one", async () => {
  const [computer, server] = [new Computer(), new Server("old")]
  const [host, other] = [await joined(computer, server), await joined(computer, server)]
  host.type("mine")
  await quiet(host.window)
  const settles = computer.store.settle.bind(computer.store)
  computer.store.settle = async () => {
    throw new Error("the disk failed")
  }
  host.send()
  await settle()
  await other.look()
  other.window.copy.letIn(other.looked, packed(["new"]), { startsOver: true })
  await quiet(other.window)
  computer.store.settle = settles
  await quiet(host.window)
  expect(await onDisk(computer)).toMatchObject({
    copy: new Set(["new"]),
    unsent: new Set(),
  })
})

test("what was heard before a lost connection is written before the next look", async () => {
  const [computer, server] = [new Computer(), new Server("old")]
  const host = await joined(computer, server)
  host.window.copy.heard(packed(["news"]))
  await host.look()
  expect(host.shown).toEqual(new Set(["old", "news"]))
})

test("an answer after a refusal adds nothing to somebody else's new copy", async () => {
  const [computer, server] = [new Computer(), new Server("old")]
  const [host, other] = [await joined(computer, server), await looked(computer, server)]
  host.type("mine")
  await quiet(host.window)
  const batch = host.window.box.next(9)!
  await host.window.copy.shutOut()
  await other.look()
  await other.join()
  await quiet(other.window)
  host.window.box.answered(batch, host.window.copy)
  await quiet(host.window)
  expect(await onDisk(computer)).toMatchObject({
    copy: new Set(["old"]),
    unsent: new Set(),
  })
})

test("the copy is deleted however often the disk fails first", async () => {
  const [computer, server] = [new Computer(), new Server()]
  const host = await joined(computer, server)
  const drop = computer.store.drop.bind(computer.store)
  let failures = 3
  computer.store.drop = async (place, key) => {
    if ((failures -= 1) >= 0) throw new Error("the disk failed")
    await drop(place, key)
  }
  const gone = host.window.copy.shutOut()
  await quiet(host.window)
  await gone
  expect(host.window.errors).toHaveLength(3)
  expect((await onDisk(computer)).isThere).toBe(false)
})

test("starting over leaves nothing of the old copy", async () => {
  const [computer, server] = [new Computer(), new Server("old")]
  const host = await joined(computer, server)
  const other = await joined(computer, server)
  await host.look()
  host.window.copy.letIn(host.looked, packed(["new"]), { startsOver: true })
  await quiet(host.window)
  other.window.copy.heard(bytes("old"))
  await quiet(other.window)
  expect(other.window.copy.view().isStale).toBe(true)
  expect((await onDisk(computer)).copy).toEqual(new Set(["new"]))
})

test("being let in twice adds, and starting over then needs another look", async () => {
  const [computer, server] = [new Computer(), new Server("old")]
  const host = await joined(computer, server)
  host.window.copy.letIn(host.looked, bytes("more"))
  await quiet(host.window)
  expect((await onDisk(computer)).copy).toEqual(new Set(["old", "more"]))
  host.window.copy.letIn(host.looked, bytes("new"), { startsOver: true })
  await quiet(host.window)
  expect(host.window.copy.view().isStale).toBe(true)
  expect((await onDisk(computer)).copy).toEqual(new Set(["old", "more"]))
})

test("a copy that can't be opened is replaced, not shown", async () => {
  const [computer, server] = [new Computer(), new Server("all")]
  const first = await joined(computer, server)
  const { pass, number } = await computer.store.look(page, "k")
  const claim = { place: page, key: "k", pass, number }
  await computer.store.keep(claim, { id: "torn", sealed: bytes("?") })
  await first.window.copy.close()

  const window = await computer.window()
  const whole = lock()
  const strict = {
    ...whole,
    open: async (sealed: Uint8Array) =>
      text(sealed) === "?" ? undefined : await whole.open(sealed, page, ""),
  }
  const copy = copies({ store: window.disk }).open(page, strict, merge)
  const shown = await copy.look()
  expect(shown.pieces).toBeUndefined()
  copy.letIn(shown, packed(["all"]))
  expect(await copy.close()).toBe(true)
  expect(await onDisk(computer)).toMatchObject({ count: 1, copy: new Set(["all"]) })
})

test("many pieces become one", async () => {
  const [computer, server] = [new Computer(), new Server()]
  const host = await joined(computer, server)
  for (let count = 0; count < MOST_PIECES + 5; count += 1) {
    host.type(`word${count}`)
    await settle()
    host.send()
    await settle()
  }
  await quiet(host.window)
  const { copy, count } = await onDisk(computer)
  expect(copy.size).toBe(MOST_PIECES + 5)
  expect(count).toBeLessThan(10)
})

test("closing writes what was just heard", async () => {
  const [computer, server] = [new Computer(), new Server()]
  const host = await joined(computer, server)
  server.log.add("last")
  host.hear()
  expect(await host.window.copy.close()).toBe(true)
  expect((await onDisk(computer)).copy).toEqual(new Set(["last"]))
  await expect(host.window.copy.look()).rejects.toThrow("closed")
})

test("a listener hears when the copy is whole, and can throw", async () => {
  const [computer, server] = [new Computer(), new Server()]
  const host = await looked(computer, server)
  const seen: boolean[] = []
  const { copy } = host.window
  copy.onChange(() => {
    throw new Error("a listener")
  })
  const stop = copy.onChange(() => seen.push(copy.view().isWhole))
  await host.join()
  await quiet(host.window)
  expect(seen).toEqual([false, true])
  stop()
  copy.heard(bytes("more"))
  expect(seen).toHaveLength(2)
  expect(host.window.errors.length).toBeGreaterThan(2)
})

test("every copy is named, and can be dropped without a window", async () => {
  const [computer, server] = [new Computer(), new Server("all")]
  const host = await joined(computer, server)
  const errors: unknown[] = []
  const all = copies({
    store: computer.store,
    after: (_, then) => {
      queueMicrotask(then)
      return () => {}
    },
    onError: (error) => errors.push(error),
  })
  expect(await all.all()).toEqual([{ ...page, key: "k" }])
  const drop = computer.store.drop.bind(computer.store)
  computer.store.drop = async () => {
    computer.store.drop = drop
    throw new Error("the disk failed")
  }
  await all.drop(page, "k")
  expect(errors).toHaveLength(1)
  expect(await all.all()).toEqual([])
  host.window.copy.heard(bytes("more"))
  await quiet(host.window)
  expect(host.window.copy.view().isStale).toBe(true)
  expect(await all.all()).toEqual([])
})

test("a window can die, or its disk break, at every call", async () => {
  let ends = 0
  for (const how of BREAKS) {
    for (let nth = 0; ; nth += 1) {
      const [computer, server] = [new Computer(), new Server("first")]
      const before = await joined(computer, server)
      before.type("mine")
      await quiet(before.window)
      before.window.kill()

      const window = await computer.window(new Map([[nth, how]]))
      window.landsLate = true
      void window.box.unlock(lock()).catch(() => window.kill())
      const host = new Host(window, server)
      void host.look().catch(() => window.kill())
      await quiet(window)
      const steps = [
        () => void host.join(),
        () => host.type("second"),
        () => host.send(),
        () => host.send(),
        () => void server.log.add("third"),
        () => host.hear(),
        () => host.type("fourth"),
      ]
      for (const step of steps) {
        if (!window.isDead) step()
        await quiet(window)
        const { copy, unsent } = await onDisk(computer)
        // The window before made a copy, and nobody lost access.
        const shown = new Set([...copy, ...unsent])
        const expected = window.isDead ? ["first", "mine"] : [...host.has, "mine"]
        const lost = expected.filter((word) => !shown.has(word))
        expect(lost, `${how} at ${nth}`).toEqual([])
      }
      const isOver = window.calls <= nth
      server.turns()
      const last = await looked(computer, server)
      await last.join()
      await quiet(window, last.window)
      expect((await onDisk(computer)).isThere, `${how} at ${nth}`).toBe(false)
      if (isOver) break
      ends += 1
    }
  }
  expect(ends).toBeGreaterThan(30)
})

/** What must hold at every moment. */
class Watch {
  /** The newest turn of a refusal that deleted the copy, and of a window that was let in. */
  dropped = -1
  joined = -1
  readonly refused = new Set<string>()
  /** What was there under this number. */
  #before = { number: -1, all: new Set<string>() }

  constructor(
    readonly computer: Computer,
    readonly server: Server,
    readonly hosts: readonly Host[],
  ) {}

  async holds(): Promise<void> {
    const { dropped } = this
    const { number, isThere, copy, unsent } = await onDisk(this.computer)
    if (!isThere) return expect([...copy]).toEqual([])
    const all = new Set([...copy, ...unsent])
    expect(this.joined, "a copy that nobody may have").toBeGreaterThan(dropped)
    const wrong = [...copy].filter((word) => !this.server.log.has(word))
    expect(wrong, "the service doesn't have it").toEqual([])
    if (this.#before.number === number) {
      const lost = [...this.#before.all].filter((word) => !all.has(word))
      // A window that knew an earlier copy has to be let in again to add to this one.
      const isLate = (word: string) =>
        this.hosts.some(({ answers }) => (answers.get(word) ?? number) !== number)
      const isWrong = (word: string) => !this.refused.has(word) && !isLate(word)
      expect(lost.filter(isWrong)).toEqual([])
    }
    this.#before = { number, all }
    await settle()
    const now = await onDisk(this.computer)
    for (const { window, has } of this.hosts) {
      const isCurrent = !window.isDead && window.copyNumber === now.number
      if (!isCurrent || !window.copy.view().isWhole) continue
      const lost = [...has].filter((word) => !now.copy.has(word) && !now.unsent.has(word))
      expect(lost, "not in the copy").toEqual([])
    }
  }
}

const seeds = Number(process.env.SEEDS ?? 400)

test(`anything in any order, ${seeds} times`, { timeout: seeds * 100 }, async () => {
  let wholes = 0
  for (let seed = 1; seed <= seeds; seed += 1) {
    let state = seed * 2654435761
    const below = (most: number) => {
      state = (Math.imul(state ^ (state >>> 15), 0x2c1b3c6d) + 0x9e3779b9) | 0
      return ((state ^ (state >>> 13)) >>> 0) % most
    }
    const [computer, server] = [new Computer(), new Server()]
    const hosts: Host[] = []
    const watch = new Watch(computer, server, hosts)
    let count = 0
    const shutsOut = async (host: Host) => {
      const { turn } = server
      host.isIn = host.isAsking = false
      await host.window.copy.shutOut()
      watch.dropped = Math.max(watch.dropped, turn)
    }
    const joins = async (host: Host, startsOver = false) => {
      const isNewest = await host.look().catch(() => host.window.kill())
      if (!isNewest || host.window.isDead) return
      if (!server.isOpen) return await shutsOut(host)
      if (below(2) === 0) {
        watch.joined = server.turn
        return await host.join(startsOver)
      }
      const { turn } = server
      host.ask(startsOver)
      const reply = host.replies.pop()!
      host.replies.push(() => {
        if (!host.window.isDead) watch.joined = Math.max(watch.joined, turn)
        reply()
      })
    }
    const opens = async () => {
      const breaks = new Map<number, Break>()
      for (let nth = 0; nth < 40; nth += 1) {
        if (below(8) === 0) breaks.set(nth, BREAKS[below(BREAKS.length)]!)
      }
      const window = await computer.window(breaks)
      window.landsLate = below(2) === 0
      void window.box.unlock(lock()).catch(() => undefined)
      const host = new Host(window, server)
      hosts.push(host)
      void joins(host)
    }
    const steps: ((host: Host) => void)[] = [
      (host) => void joins(host),
      (host) => void joins(host, true),
      (host) => host.type(`word${(count += 1)}`),
      (host) => host.type(`word${(count += 1)}`),
      (host) => host.send(),
      (host) => host.send(),
      (host) => host.send(),
      (host) => {
        for (const word of host.sendBad()) watch.refused.add(word)
      },
      (host) => host.hear(),
      (host) => host.hear(),
      (host) => host.replies.splice(below(host.replies.length), 1)[0]?.(),
      (host) => host.replies.splice(below(host.replies.length), 1)[0]?.(),
      (host) => host.window.tick(),
      (host) => host.window.tick(),
      (host) => host.window.kill(),
      () => void server.log.add(`theirs${(count += 1)}`),
      () => server.turns(),
      (host) => {
        if (!server.isOpen && host.isIn) void shutsOut(host)
      },
      () => void computer.store.drop(page, "k"),
    ]
    try {
      for (let step = 0; step < 60; step += 1) {
        const alive = hosts.filter(({ window }) => !window.isDead)
        const host = alive[below(Math.max(1, alive.length))]
        if (host === undefined || (alive.length < 3 && below(12) === 0)) await opens()
        else steps[below(steps.length)]!(host)
        if (below(3) > 0) await settle()
        for (const one of hosts) if (below(2) === 0) one.window.goOn()
        if (below(2) === 0) await settle()
        await watch.holds()
        if (hosts.some(({ window }) => window.copy.view().isWhole)) wholes += 1
      }
    } catch (error) {
      throw new Error(`seed ${seed}`, { cause: error })
    }
  }
  expect(wholes).toBeGreaterThan(seeds)
})
