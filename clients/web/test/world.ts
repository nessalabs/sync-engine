import {
  copies,
  outboxes,
  type Batch,
  type Copy,
  type CopyAnswer,
  type CopyStore,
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

/** Things are sets of words here. */
export const packed = (words: Iterable<string>) => bytes([...words].join(" "))
export const words = (data: Uint8Array) => text(data).split(" ").filter(Boolean)
export const merge = (pieces: readonly Uint8Array[]) =>
  packed(new Set(pieces.flatMap(words)))

/** Lets everything that can go on without a timer go on. */
export async function settle(): Promise<void> {
  for (let turn = 0; turn < 60; turn += 1) await Promise.resolve()
}

export type Break = "die-before" | "die-after" | "fail" | "full" | "slow"

/** One computer: its disk, and its windows, which can be killed at any call to it. */
export class Computer {
  readonly store: OutboxStore & CopyStore
  readonly makers = memoryMakers()
  readonly windows: Window[] = []

  /** Whether windows can't see each other, as without Web Locks. */
  readonly isBlind: boolean

  constructor(store: OutboxStore & CopyStore = memoryOutboxStore(), isBlind = false) {
    this.store = store
    this.isBlind = isBlind
  }

  async window(breaks: ReadonlyMap<number, Break> = new Map()): Promise<Window> {
    const window = new Window(this, breaks)
    this.windows.push(window)
    const after = (_: number, then: () => void) => {
      window.timers.add(then)
      return () => void window.timers.delete(then)
    }
    const onError = (error: unknown) => window.errors.push(error)
    window.copy = copies({ store: window.disk, after, onError }).open(page, lock(), merge)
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
      onError,
      after,
    }).open(page)
    return window
  }
}

export class Window {
  box!: Outbox
  copy!: Copy
  /** The number of the copy that it last wrote to. */
  copyNumber = -1
  calls = 0
  isDead = false
  maker = ""
  readonly leaves: (() => void)[] = []
  readonly errors: unknown[] = []
  readonly timers = new Set<() => void>()
  readonly disk: OutboxStore & CopyStore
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
    const writes = (work: () => Promise<CopyAnswer>) =>
      call<CopyAnswer>(
        async () => {
          const answer = await work()
          if (answer.answer === "done") this.copyNumber = answer.number
          return answer
        },
        { answer: "full" },
      )
    this.disk = {
      pass: (scope) => call(() => store.pass(scope)),
      read: (place, key) => call(() => store.read(place, key)),
      take: (claim, from, ids) => call(() => store.take(claim, from, ids)),
      put: (claim, changes) => call(() => store.put(claim, changes), "full"),
      settle: (claim, settled) => call(() => store.settle(claim, settled)),
      left: () => call(() => store.left()),
      forget: (scope) => call(() => store.forget(scope)),
      look: (place, key) => call(() => store.look(place, key)),
      begin: (claim, whole, startsOver) =>
        writes(() => store.begin(claim, whole, startsOver)),
      keep: (claim, piece, instead) => writes(() => store.keep(claim, piece, instead)),
      drop: (place, key) => call(() => store.drop(place, key)),
      copies: () => call(() => store.copies()),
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
