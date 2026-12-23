import { expect, test } from "vitest"
import { memoryOutboxStore } from "../src/testing.ts"
import {
  bytes,
  Computer,
  lock,
  page,
  Service,
  settle,
  text,
  texts,
  type Break,
  type Window,
} from "./world.ts"

const BREAKS: readonly Break[] = ["die-before", "die-after", "fail", "full", "slow"]

/** What must hold at every moment, whatever happened. */
class Watch {
  readonly typed: { id: string; word: string; by: Window; wasKept: boolean }[] = []
  readonly shown = new Set<string>()

  constructor(
    readonly computer: Computer,
    readonly service: Service,
  ) {}

  types(window: Window, word: string): void {
    const change = window.box.add(bytes(word))
    if (change) this.typed.push({ id: change.id, word, by: window, wasKept: false })
  }

  async holds(): Promise<void> {
    const { kept } = await this.computer.store.read(page, "k")
    const onDisk = new Set(kept.map(({ id }) => id))
    for (const { sealed } of kept) expect(text(sealed)).not.toMatch(/word/)
    for (const one of this.typed) {
      const { by } = one
      const isHere = by.box.view().unsent.some(({ id }) => id === one.id)
      if (!by.isDead && isHere && by.box.view().isKept) one.wasKept = true
      if (!one.wasKept) continue
      const { had } = this.service
      const isSafe = had.has(one.id) || onDisk.has(one.id) || this.shown.has(one.id)
      expect(isSafe, `${one.word} is lost`).toBe(true)
    }
    if (this.computer.isBlind) return
    const alive = this.computer.windows.filter(({ isDead }) => !isDead)
    const held = alive.flatMap(({ box }) => box.view().unsent.map(({ id }) => id))
    expect(new Set(held).size, "held by two windows").toBe(held.length)
  }

  /** Each window's changes arrived in the order they were typed in. */
  inOrder(): void {
    for (const window of this.computer.windows) {
      const words = this.typed.filter(({ by }) => by === window).map(({ word }) => word)
      const arrived = this.service.order.filter((word) => words.includes(word))
      expect(arrived).toEqual(words.filter((word) => arrived.includes(word)))
    }
  }
}

function send(window: Window, service: Service, watch: Watch, isLost: boolean): void {
  const batch = window.box.next(20)
  if (batch === undefined) return
  const { trouble } = window.box.view()
  for (const { id } of batch.changes) {
    const one = watch.typed.find((typed) => typed.id === id)!
    if (trouble === undefined) one.wasKept = true
  }
  if (service.takes(batch)) {
    if (isLost) window.out = batch
    else window.box.answered(batch)
  } else if (batch.changes.length > 1) {
    window.box.unanswered(batch)
    const alone = window.box.next(0)!
    if (service.takes(alone)) window.box.answered(alone)
    else window.box.refused(alone, "no")
  } else {
    window.box.refused(batch, "no")
  }
}

/** A window that nothing goes wrong in takes over the rest and sends it. */
async function drained(
  computer: Computer,
  service: Service,
  watch: Watch,
): Promise<void> {
  for (const window of computer.windows) if (!window.isDead) window.kill()
  for (const window of computer.windows) window.goOn()
  await settle()
  const last = await computer.window()
  await last.box.unlock(lock())
  for (let round = 0; round < 40; round += 1) {
    await settle()
    send(last, service, watch, false)
  }
  await settle()
  const { unsent, aside } = last.box.view()
  expect(unsent).toEqual([])
  for (const { id } of aside) watch.shown.add(id)
  last.box.dropAside(aside.map(({ id }) => id))
  await settle()
  await watch.holds()
  watch.inOrder()
  expect((await computer.store.read(page, "k")).kept).toEqual([])
}

test("a window can die, or its disk break, at every call", async () => {
  let ends = 0
  for (const how of BREAKS) {
    for (let nth = 0; ; nth += 1) {
      const computer = new Computer()
      const service = new Service((word) => word.includes("bad"))
      const watch = new Watch(computer, service)
      const before = await computer.window()
      await before.box.unlock(lock())
      watch.types(before, "word0")
      await settle()
      before.kill()

      const window = await computer.window(new Map([[nth, how]]))
      void window.box.unlock(lock()).catch(() => window.kill())
      const steps = [
        () => watch.types(window, "word1"),
        () => send(window, service, watch, true),
        () => watch.types(window, "bad word"),
        () => window.out && window.box.unanswered(window.out),
        () => send(window, service, watch, false),
        () => send(window, service, watch, false),
        () => watch.types(window, "word2"),
        () => send(window, service, watch, false),
        () => window.box.dropAside(seen(window, watch)),
      ]
      for (const step of steps) {
        if (!window.isDead) step()
        await settle()
        await watch.holds()
        window.goOn()
        window.tick()
        await settle()
        await watch.holds()
      }
      const isOver = window.calls <= nth
      await drained(computer, service, watch)
      if (isOver) break
      ends += 1
    }
  }
  expect(ends).toBeGreaterThan(30)
})

function seen(window: Window, watch: Watch): readonly string[] {
  const ids = window.box.view().aside.map(({ id }) => id)
  for (const id of ids) watch.shown.add(id)
  return ids
}

const seeds = Number(process.env.SEEDS ?? 400)

const sights = [
  { name: "windows that see each other", isBlind: false },
  { name: "windows that don't", isBlind: true },
]

test.each(sights)(
  `anything in any order, ${seeds} times, with $name`,
  {
    timeout: seeds * 100,
  },
  async ({ isBlind }) => {
    for (let seed = 1; seed <= seeds; seed += 1) {
      let state = seed * 2654435761
      const below = (most: number) => {
        state = (Math.imul(state ^ (state >>> 15), 0x2c1b3c6d) + 0x9e3779b9) | 0
        return ((state ^ (state >>> 13)) >>> 0) % most
      }
      const computer = new Computer(memoryOutboxStore(), isBlind)
      const service = new Service((word) => word.endsWith("7"))
      const watch = new Watch(computer, service)
      let words = 0
      try {
        for (let step = 0; step < 40; step += 1) {
          const alive = computer.windows.filter(({ isDead }) => !isDead)
          const window = alive[below(Math.max(1, alive.length))]
          const what = below(12)
          if (window === undefined || (what === 0 && alive.length < 3)) {
            const breaks = new Map<number, Break>()
            for (let nth = 0; nth < 25; nth += 1) {
              if (below(6) === 0) breaks.set(nth, BREAKS[below(BREAKS.length)]!)
            }
            const opened = await computer.window(breaks)
            opened.landsLate = below(2) === 0
            void opened.box.unlock(lock()).catch(() => undefined)
          } else if (what < 5) watch.types(window, `word${(words += 1)}`)
          else if (what < 8) {
            if (window.out) {
              if (below(2) === 0) window.box.answered(window.out)
              else window.box.unanswered(window.out)
              window.out = undefined
            } else send(window, service, watch, below(3) === 0)
          } else if (what === 8) window.box.dropAside(seen(window, watch))
          else if (what === 9) window.kill()
          else if (what === 10) void window.box.takeOver().catch(() => undefined)
          else window.tick()
          if (below(3) > 0) await settle()
          for (const one of computer.windows) if (below(2) === 0) one.goOn()
          if (below(2) === 0) await settle()
          await watch.holds()
        }
        await drained(computer, service, watch)
      } catch (error) {
        throw new Error(
          `seed ${seed}: ${texts(watch.typed.map((one) => ({ bytes: bytes(one.word) })))}`,
          { cause: error },
        )
      }
    }
  },
)
