import {
  added,
  answered,
  diskStep,
  dropped,
  forgotten,
  givenUp,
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
import type { Copy } from "./copy.ts"
import type {
  Claim,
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
  /** The lock could not open them. They stay on disk, for later windows to try. */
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
  /**
   * The batch arrived. It is cleared. With a `copy` of the same place it becomes part of
   * that, and without one, part of whatever copy there is on disk.
   */
  answered(batch: Batch, copy?: Pick<Copy, "arrived">): void
  /** The batch may not have arrived. It is handed out again. */
  unanswered(batch: Batch): void
  /** The batch will never be taken. With `andLater`, neither will what came after it. */
  refused(batch: Batch, reason: string, options?: { readonly andLater?: boolean }): void
  /**
   * Nothing will ever be taken here, for example because the person lost access. Sets
   * everything aside, what is out as well. Changes that are added later are unsent again.
   */
  giveUp(reason: string): void
  /** Clears refused changes that the person has seen. */
  dropAside(ids: readonly string[]): void
  /**
   * Gives the outbox its key. Until then changes are only in memory. Then takes over
   * what windows that are gone left here under the same key. With `takeOver: false` it
   * leaves that to another outbox, which {@link Outboxes.left} says is needed.
   */
  unlock(lock: Lock, options?: { readonly takeOver?: boolean }): Promise<TakenOver>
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
  /**
   * The places where a window that is gone left something to send or to show. The counts
   * are of all windows there.
   */
  left(): Promise<readonly Left[]>
  /** Deletes everything of a scope. Open outboxes of it end at their next write. */
  forget(scope: string): Promise<void>
}

const nothing: TakenOver = { unsent: 0, aside: 0, unreadable: 0 }

export function outboxes(parts: OutboxParts): Outboxes {
  const { store, makers } = parts
  return {
    async open(place) {
      const here = await arrive(parts)
      return new OpenOutbox(place, here, parts)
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
  #here: Here
  #lock: Lock | undefined
  /** The scope's number when this outbox first had a key. */
  #pass: number | undefined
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
    here: Here,
    readonly parts: OutboxParts,
  ) {
    this.#here = here
  }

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

  answered(batch: Batch, copy?: Pick<Copy, "arrived">): void {
    const { out } = this.#queue
    if (out?.number !== batch.number) return
    const number = copy?.arrived(out.changes.map(({ bytes }) => bytes))
    this.#set(answered(this.#queue, batch, number))
  }

  unanswered(batch: Batch): void {
    this.#set(unanswered(this.#queue, batch))
  }

  refused(batch: Batch, reason: string, options?: { readonly andLater?: boolean }): void {
    this.#set(refused(this.#queue, batch, reason, options?.andLater ?? false))
  }

  giveUp(reason: string): void {
    this.#set(givenUp(this.#queue, reason))
  }

  dropAside(ids: readonly string[]): void {
    this.#set(dropped(this.#queue, ids))
  }

  async unlock(
    lock: Lock,
    { takeOver = true }: { readonly takeOver?: boolean } = {},
  ): Promise<TakenOver> {
    return await this.#inTurn(async () => {
      if (this.#lock !== undefined && this.#lock.key !== lock.key) {
        throw new Error("an outbox has one key")
      }
      this.#pass ??= await this.parts.store.pass(this.place.scope)
      const taken = takeOver ? await this.#takeOver(lock) : nothing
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
      this.#here.leave()
    }
  }

  async #inTurn<Result>(work: () => Promise<Result>): Promise<Result> {
    if (this.#closed !== undefined) throw new Error("the outbox is closed")
    const done = this.#taking.then(work)
    this.#taking = done.catch(() => undefined)
    return await done
  }

  /** Takes all in one call, or looks again when a window's write landed meanwhile. */
  async #takeOver(lock: Lock): Promise<TakenOver> {
    const { store, makers } = this.parts
    for (;;) {
      const { pass, kept } = await store.read(this.place, lock.key)
      if (pass !== this.#pass) return nothing
      const others = new Set(kept.map(({ maker }) => maker))
      others.delete(this.#here.maker)
      const gone = new Set(await makers.gone([...others]))
      const found = kept.filter(({ maker }) => gone.has(maker))
      const left: (Change | Aside)[] = []
      const from = new Set<string>()
      for (const { id, maker, sealed, reason } of found) {
        const bytes = await lock.open(sealed, this.place, id)
        if (bytes === undefined) continue
        from.add(maker)
        left.push(reason === undefined ? { id, bytes } : { id, bytes, reason })
      }
      if (left.length > 0) {
        const all = found.filter(({ maker }) => from.has(maker))
        const claim = this.#claim(lock)
        const answer = await store.take(claim, [...from], all)
        if (answer === "forgotten") return nothing
        if (answer === "taken") await this.#renew(claim.maker)
        if (answer !== "done") continue
        this.#set(tookOver(this.#queue, left))
      }
      const aside = left.filter((change) => "reason" in change).length
      const unreadable = found.length - left.length
      return { unsent: left.length - aside, aside, unreadable }
    }
  }

  #claim({ key }: Lock): Claim {
    if (this.#pass === undefined) throw new Error("the outbox has no key yet")
    return { place: this.place, key, maker: this.#here.maker, pass: this.#pass }
  }

  /**
   * Another window counted this one as gone, which happens only where windows can't see
   * each other. It has what `maker` left on disk, and both send that. What comes from now
   * on goes there under a new name.
   */
  async #renew(maker: string): Promise<void> {
    const here = await arrive(this.parts)
    const old = this.#here.maker === maker ? this.#here : here
    if (old !== here) this.#here = here
    old.leave()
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
      } else if (answer === "taken") {
        continue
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
      if (step.do === "settle") return await store.settle(claim, step)
      const { unsent, aside } = this.#queue
      const bytes = [...unsent, ...aside].reduce((sum, one) => sum + one.bytes.length, 0)
      if (bytes > (maxBytes ?? Infinity)) return "full"
      const changes = await Promise.all(
        step.changes.map(async ({ bytes: plain, ...change }) => ({
          ...change,
          sealed: await lock.seal(plain, this.place, change.id),
        })),
      )
      const answer = await store.put(claim, changes)
      if (answer === "taken") await this.#renew(claim.maker)
      return answer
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

interface Here {
  readonly maker: string
  readonly leave: () => void
}

async function arrive({ makers, newId: name = newId }: OutboxParts): Promise<Here> {
  const maker = name()
  return { maker, leave: await makers.here(maker) }
}

export function after(ms: number, then: () => void): () => void {
  const timer = setTimeout(then, ms)
  return () => clearTimeout(timer)
}

/** Works without a secure context, where `randomUUID` isn't there. */
export function newId(): string {
  const bytes = crypto.getRandomValues(new Uint8Array(16))
  return Array.from(bytes, (byte) => byte.toString(16).padStart(2, "0")).join("")
}
