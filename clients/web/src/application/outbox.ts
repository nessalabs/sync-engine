import {
  added,
  answered,
  diskStep,
  dropped,
  forgotten,
  handedOut,
  isKept,
  lockedQueue,
  notWritten,
  refused,
  tookOver,
  unanswered,
  unlocked,
  written,
  type Aside,
  type Batch,
  type Change,
  type DiskStep,
  type Queue,
  type Trouble,
} from "../model/queue.ts"
import type {
  Claim,
  Kept,
  Left,
  Lock,
  Makers,
  OutboxStore,
  Place,
  StoreAnswer,
} from "./ports.ts"

export const FIRST_RETRY_MS = 1_000
export const LONGEST_RETRY_MS = 30_000

export interface OutboxParts {
  readonly store: OutboxStore
  readonly makers: Makers
  /** Calls `then` after a while, unless the returned function is called first. */
  readonly after?: (ms: number, then: () => void) => () => void
  /** A name that was never used before. */
  readonly newId?: () => string
  /** The most unsent bytes of one outbox that are put on disk. */
  readonly maxBytes?: number
  /** Hears what a listener or the disk threw. It stops nothing. */
  readonly onError?: (error: unknown) => void
}

/** An outbox as it is now. */
export interface OutboxView {
  /** In the order they were made, those that are out included. */
  readonly unsent: readonly Change[]
  /** Refused for good, for the host to show and then drop. */
  readonly aside: readonly Aside[]
  readonly isSending: boolean
  /** Whether everything above would still be there after a restart. */
  readonly isKept: boolean
  /** Why it isn't kept. Undefined also while a write is on its way. */
  readonly trouble: Trouble | undefined
  /** The scope was forgotten. Nothing is taken or handed out any more. */
  readonly isForgotten: boolean
}

/** What came of taking over from windows that are gone. */
export interface TakenOver {
  readonly unsent: number
  readonly aside: number
  /** Left on disk, because the lock could not open them. */
  readonly unreadable: number
}

/** One window's unsent changes to one place. */
export interface Outbox {
  readonly place: Place
  view(): OutboxView
  /** Calls `listener` after every change of the view, until the returned function is called. */
  onChange(listener: () => void): () => void
  /**
   * Takes a change, in memory at once and then on disk. Undefined after the outbox was
   * closed or its scope forgotten.
   */
  add(bytes: Uint8Array): Change | undefined
  /**
   * The next changes to send: those on disk, or, when there is {@link Trouble}, any. Up
   * to `maxBytes`, and at least one. Undefined while a batch is out, and when there is
   * nothing to send. Whoever gets them must be able to get them twice.
   */
  next(maxBytes: number): Batch | undefined
  /** The batch arrived. It is cleared. */
  answered(batch: Batch): void
  /** The batch may not have arrived. It is handed out again. */
  unanswered(batch: Batch): void
  /** The batch will never be taken. With `andLater`, neither will what came after it. */
  refused(batch: Batch, reason: string, options?: { readonly andLater?: boolean }): void
  /** Clears refused changes that the person has seen. */
  dropAside(ids: readonly string[]): void
  /**
   * Gives the outbox its key. Until then changes are only in memory. Then takes over
   * what windows that are gone left here under the same key.
   */
  unlock(lock: Lock): Promise<TakenOver>
  /** Looks again for what windows that are gone left here. Nothing without a key. */
  takeOver(): Promise<TakenOver>
  /**
   * Stops taking changes and lets another window take over what is left. Answers when
   * the last write is done, with whether everything unsent is on disk.
   */
  close(): Promise<boolean>
}

/** All outboxes over one store. */
export interface Outboxes {
  /** A new outbox. Without a lock it keeps nothing on disk until it is unlocked. */
  open(place: Place): Promise<Outbox>
  /** What windows that are gone left to send or to show, for all places. */
  left(): Promise<readonly Left[]>
  /** Deletes everything of a scope. Open outboxes of it end at their next write. */
  forget(scope: string): Promise<void>
}

const nothing: TakenOver = { unsent: 0, aside: 0, unreadable: 0 }

export function outboxes(parts: OutboxParts): Outboxes {
  const { store, makers } = parts
  return {
    async open(place) {
      const maker = (parts.newId ?? newId)()
      const leave = await makers.here(maker)
      return new OpenOutbox(place, maker, leave, parts)
    },
    async left() {
      const left = await store.left()
      const gone = new Set(await makers.gone(left.flatMap((one) => one.makers)))
      return left.filter((one) => one.makers.some((maker) => gone.has(maker)))
    },
    forget: (scope) => store.forget(scope),
  }
}

class OpenOutbox implements Outbox {
  #queue: Queue = lockedQueue
  #lock: Lock | undefined
  #pass = 0
  #isWriting = false
  #writing: Promise<void> = Promise.resolve()
  #stopWaiting: (() => void) | undefined
  #failures = 0
  #closed: Promise<boolean> | undefined
  /** Takeovers go one after the other. */
  #taking: Promise<unknown> = Promise.resolve()
  readonly #listeners = new Set<() => void>()

  constructor(
    readonly place: Place,
    readonly maker: string,
    readonly leave: () => void,
    readonly parts: OutboxParts,
  ) {}

  view(): OutboxView {
    const { unsent, aside, out, trouble, isForgotten } = this.#queue
    return {
      unsent,
      aside,
      isSending: out !== undefined,
      isKept: isKept(this.#queue),
      trouble,
      isForgotten,
    }
  }

  onChange(listener: () => void): () => void {
    const own = () => listener()
    this.#listeners.add(own)
    return () => void this.#listeners.delete(own)
  }

  add(bytes: Uint8Array): Change | undefined {
    if (this.#closed !== undefined || this.#queue.isForgotten) return undefined
    const change = { id: (this.parts.newId ?? newId)(), bytes: bytes.slice() }
    this.#set(added(this.#queue, change))
    return change
  }

  next(maxBytes: number): Batch | undefined {
    if (this.#closed !== undefined) return undefined
    const [queue, batch] = handedOut(this.#queue, maxBytes)
    if (batch !== undefined) this.#set(queue)
    return batch
  }

  answered(batch: Batch): void {
    this.#set(answered(this.#queue, batch))
  }

  unanswered(batch: Batch): void {
    this.#set(unanswered(this.#queue, batch))
  }

  refused(batch: Batch, reason: string, options?: { readonly andLater?: boolean }): void {
    this.#set(refused(this.#queue, batch, reason, options?.andLater ?? false))
  }

  dropAside(ids: readonly string[]): void {
    this.#set(dropped(this.#queue, ids))
  }

  async unlock(lock: Lock): Promise<TakenOver> {
    if (this.#lock !== undefined && this.#lock.key !== lock.key) {
      throw new Error("an outbox has one key")
    }
    return await this.#inTurn(async () => {
      const taken = await this.#takeOver(lock)
      this.#lock = lock
      this.#set(unlocked(this.#queue))
      return taken
    })
  }

  async takeOver(): Promise<TakenOver> {
    return await this.#inTurn(async () =>
      this.#lock === undefined ? nothing : await this.#takeOver(this.#lock),
    )
  }

  close(): Promise<boolean> {
    this.#closed ??= this.#close()
    return this.#closed
  }

  async #close(): Promise<boolean> {
    try {
      await this.#taking
      await this.#writing
      this.#write()
      await this.#writing
      this.#stopWaiting?.()
      return isKept(this.#queue)
    } finally {
      this.leave()
    }
  }

  async #inTurn<Result>(work: () => Promise<Result>): Promise<Result> {
    if (this.#closed !== undefined) throw new Error("the outbox is closed")
    const done = this.#taking.then(work)
    this.#taking = done.catch(() => undefined)
    return await done
  }

  async #takeOver(lock: Lock): Promise<TakenOver> {
    const { store, makers } = this.parts
    const { pass, kept } = await store.read(this.place, lock.key)
    if (this.#lock === undefined) this.#pass = pass
    const others = new Set(kept.map(({ maker }) => maker))
    others.delete(this.maker)
    const gone = new Set(await makers.gone([...others]))
    const opened: { readonly from: Kept; readonly bytes: Uint8Array }[] = []
    let unreadable = 0
    for (const from of kept.filter(({ maker }) => gone.has(maker))) {
      const bytes = await lock.open(from.sealed, this.place, from.id)
      if (bytes === undefined) unreadable += 1
      else opened.push({ from, bytes })
    }
    if (opened.length === 0) return { ...nothing, unreadable }
    const taken = new Set(
      await store.take(
        this.#claim(lock),
        opened.map(({ from }) => from),
      ),
    )
    const left = opened
      .filter(({ from }) => taken.has(from.id))
      .map(({ from: { id, reason }, bytes }) =>
        reason === undefined ? { id, bytes } : { id, bytes, reason },
      )
    this.#set(tookOver(this.#queue, left))
    const aside = left.filter((change) => "reason" in change).length
    return { unsent: left.length - aside, aside, unreadable }
  }

  #claim({ key }: Lock): Claim {
    return { place: this.place, key, maker: this.maker, pass: this.#pass }
  }

  #set(queue: Queue): void {
    if (queue === this.#queue) return
    this.#queue = queue
    this.#write()
    this.#tell(queue)
  }

  /** Brings the disk up to the queue, one step at a time. */
  #write(): void {
    if (this.#isWriting || this.#lock === undefined) return
    if (diskStep(this.#queue) === undefined) return
    this.#stopWaiting?.()
    this.#stopWaiting = undefined
    this.#isWriting = true
    this.#writing = this.#steps(this.#lock)
  }

  async #steps(lock: Lock): Promise<void> {
    for (;;) {
      const step = diskStep(this.#queue)
      if (step === undefined) {
        this.#isWriting = false
        return
      }
      const before = this.#queue
      const answer = await this.#step(lock, step)
      if (answer === "done") {
        this.#failures = 0
        this.#tell(written(this.#queue, step))
      } else if (answer === "forgotten") {
        this.#isWriting = false
        this.#tell(forgotten(this.#queue))
        return
      } else {
        const isSame = this.#queue === before
        if (isSame) {
          this.#isWriting = false
          this.#retryLater()
        }
        this.#tell(notWritten(this.#queue, answer))
        if (isSame) return
      }
    }
  }

  async #step(lock: Lock, step: DiskStep): Promise<StoreAnswer | "failed"> {
    const { store, maxBytes } = this.parts
    try {
      const claim = this.#claim(lock)
      if (step.do === "settle") return await store.settle(claim, step.clear, step.mark)
      const { unsent, aside } = this.#queue
      const bytes = [...unsent, ...aside].reduce((sum, one) => sum + one.bytes.length, 0)
      if (bytes > (maxBytes ?? Infinity)) return "full"
      const changes = await Promise.all(
        step.changes.map(async ({ bytes: plain, ...change }) => ({
          ...change,
          sealed: await lock.seal(plain, this.place, change.id),
        })),
      )
      return await store.put(claim, changes)
    } catch (error) {
      ;(this.parts.onError ?? console.error)(error)
      return "failed"
    }
  }

  #tell(queue: Queue): void {
    this.#queue = queue
    for (const listener of [...this.#listeners]) {
      try {
        listener()
      } catch (error) {
        ;(this.parts.onError ?? console.error)(error)
      }
    }
  }

  #retryLater(): void {
    if (this.#closed !== undefined) return
    const ms = Math.min(LONGEST_RETRY_MS, FIRST_RETRY_MS * 2 ** this.#failures)
    this.#failures += 1
    this.#stopWaiting = (this.parts.after ?? after)(ms, () => {
      this.#stopWaiting = undefined
      this.#write()
    })
  }
}

function after(ms: number, then: () => void): () => void {
  const timer = setTimeout(then, ms)
  return () => clearTimeout(timer)
}

/** Works without a secure context, where `randomUUID` isn't there. */
function newId(): string {
  const bytes = crypto.getRandomValues(new Uint8Array(16))
  return Array.from(bytes, (byte) => byte.toString(16).padStart(2, "0")).join("")
}
