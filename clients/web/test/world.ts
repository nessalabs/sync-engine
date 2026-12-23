import {
  outboxes,
  type Batch,
  type Lock,
  type Outbox,
  type OutboxStore,
} from "../src/index.ts"
import { memoryMakers, memoryOutboxStore } from "../src/testing.ts"

export const page = { scope: "ana", stream: "page" }

export function lock(key = "k", mask = 0x55): Lock {
  const turn = async (bytes: Uint8Array) => bytes.map((byte) => byte ^ mask)
  return { key, seal: turn, open: turn }
}

export const bytes = (text: string) => new TextEncoder().encode(text)
export const text = (data: Uint8Array) => new TextDecoder().decode(data)
export const texts = (changes: readonly { readonly bytes: Uint8Array }[]) =>
  changes.map((change) => text(change.bytes))

/** Lets everything that can go on without a timer go on. */
export async function settle(): Promise<void> {
  for (let turn = 0; turn < 60; turn += 1) await Promise.resolve()
}

export type Break = "die-before" | "die-after" | "fail" | "full" | "slow"

/** One computer: its disk, and its windows, which can be killed at any call to it. */
export class Computer {
  readonly store: OutboxStore
  readonly makers = memoryMakers()
  readonly windows: Window[] = []

  /** Whether windows can't see each other, as without Web Locks. */
  readonly isBlind: boolean

  constructor(store: OutboxStore = memoryOutboxStore(), isBlind = false) {
    this.store = store
    this.isBlind = isBlind
  }

  async window(breaks: ReadonlyMap<number, Break> = new Map()): Promise<Window> {
    const window = new Window(this, breaks)
    this.windows.push(window)
    window.box = await outboxes({
      store: window.disk,
      makers: {
        here: async (maker) => {
          const leave = await this.makers.here(maker)
          window.leaves.push(leave)
          window.maker = maker
          return leave
        },
        gone: async (makers) => (this.isBlind ? makers : await this.makers.gone(makers)),
      },
      onError: (error) => window.errors.push(error),
      after: (_, then) => {
        window.timers.add(then)
        return () => void window.timers.delete(then)
      },
    }).open(page)
    return window
  }
}

export class Window {
  box!: Outbox
  calls = 0
  isDead = false
  maker = ""
  readonly leaves: (() => void)[] = []
  readonly errors: unknown[] = []
  readonly timers = new Set<() => void>()
  readonly disk: OutboxStore
  out: Batch | undefined
  #slow: (() => void)[] = []

  /** A call that was on its way when it died still happens. */
  landsLate = false

  constructor(
    computer: Computer,
    readonly breaks: ReadonlyMap<number, Break>,
  ) {
    const call = async <Result>(work: () => Promise<Result>, full?: Result) => {
      const broken = this.breaks.get(this.calls)
      this.calls += 1
      if (broken === "die-before") this.kill()
      if (this.isDead) return await new Promise<Result>(() => {})
      if (broken === "fail") throw new Error("the disk failed")
      if (broken === "full" && full !== undefined) return full
      if (broken === "slow") await new Promise<void>((go) => this.#slow.push(go))
      const isLate = this.isDead && this.landsLate
      if (this.isDead && !isLate) return await new Promise<Result>(() => {})
      const result = await work()
      if (broken === "die-after") this.kill()
      return this.isDead ? await new Promise<Result>(() => {}) : result
    }
    const { store } = computer
    this.disk = {
      pass: (scope) => call(() => store.pass(scope)),
      read: (place, key) => call(() => store.read(place, key)),
      take: (claim, from, ids) => call(() => store.take(claim, from, ids)),
      put: (claim, changes) => call(() => store.put(claim, changes), "full"),
      settle: (claim, clear, mark) => call(() => store.settle(claim, clear, mark)),
      left: () => call(() => store.left()),
      forget: (scope) => call(() => store.forget(scope)),
    }
  }

  kill(): void {
    this.isDead = true
    for (const leave of this.leaves) leave()
  }

  goOn(): void {
    for (const go of this.#slow.splice(0)) go()
  }

  tick(): void {
    for (const then of [...this.timers]) {
      this.timers.delete(then)
      then()
    }
  }
}

/** A service that knows a change it had, and never takes some. */
export class Service {
  readonly had = new Map<string, string>()
  readonly order: string[] = []

  constructor(readonly refuses: (text: string) => boolean = () => false) {}

  takes(batch: Batch): boolean {
    if (batch.changes.some((change) => this.refuses(text(change.bytes)))) return false
    for (const { id, bytes: data } of batch.changes) {
      if (this.had.has(id)) continue
      this.had.set(id, text(data))
      this.order.push(text(data))
    }
    return true
  }
}
