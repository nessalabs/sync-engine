import {
  awayCopy,
  copyStep,
  heard,
  letIn,
  lookedAt,
  stale,
  stepped,
  type Copy as State,
  type CopyStep,
} from "../model/copy.ts"
import type { Change } from "../model/queue.ts"
import { after, FIRST_RETRY_MS, LONGEST_RETRY_MS, newId } from "./outbox.ts"
import type { CopyAnswer, CopyAt, CopyStore, Lock, Place, Sealed } from "./ports.ts"

/** What is heard within this time is written as one piece. */
export const GATHER_MS = 500
/** With more pieces than this they are put together. */
export const MOST_PIECES = 50

export interface CopiesParts {
  readonly store: CopyStore
  /** Calls `then` after a while, unless the returned function is called first. */
  readonly after?: (ms: number, then: () => void) => () => void
  /** A name that was never used before. */
  readonly newId?: () => string
  /** Hears what a listener, a merge or the disk threw. It stops nothing. */
  readonly onError?: (error: unknown) => void
}

/**
 * Puts pieces of a thing into one that stands for all of them. They may come in any order,
 * and some twice.
 */
export type Merge = (pieces: readonly Uint8Array[]) => Uint8Array

/** What can be shown before the service was asked. */
export interface Shown {
  /** All there is of the thing. Undefined when there is no copy that can be opened. */
  readonly pieces: readonly Uint8Array[] | undefined
  /** What waits to be sent, of all windows, in the order it was made. */
  readonly unsent: readonly Change[]
}

export interface CopyView {
  /**
   * The copy went away since this window looked, for example because access ended. Nothing
   * is written until the window looks again and is let in again.
   */
  readonly isStale: boolean
  /**
   * Whether all that this window heard could be opened without a connection, as far as it
   * knows. That a copy was dropped elsewhere it hears at its next write or look.
   */
  readonly isWhole: boolean
}

/** One window's part in the copy of one thing. */
export interface Copy {
  readonly place: Place
  view(): CopyView
  /** Calls `listener` after every change of the view, until the returned function is called. */
  onChange(listener: () => void): () => void
  /**
   * Reads what there is. Call it before every time the service is asked to let the window
   * in, also after a lost connection: a copy that is dropped after this stays dropped.
   * Rejects when the lock or the disk does.
   */
  look(): Promise<Shown>
  /**
   * The service let the window in and gave it `whole`. `shown` is what the look before
   * asking returned. Does nothing when there was a look or a refusal since, because the
   * answer is older than that. Keeps a copy from now on. Never with something that the
   * service doesn't have, since it may refuse that: such a change is in the outbox, and
   * comes here with `arrived`. With `startsOver` the thing isn't what it was, and the copy
   * so far goes. That needs a look right before it, or the copy is stale.
   */
  letIn(
    shown: Shown,
    whole: Uint8Array,
    options?: { readonly startsOver?: boolean },
  ): void
  /** Something of somebody else came. */
  heard(bytes: Uint8Array): void
  /**
   * For {@link Outbox.answered}: the service has these changes of this window. Answers the
   * number of the copy that the window knows, if it ever looked.
   */
  arrived(changes: readonly Uint8Array[]): number | undefined
  /**
   * The service said that this person may not have the thing. Deletes the copy, and tries
   * again until that is done. Never for a connection that failed.
   */
  shutOut(): Promise<void>
  /** Writes what is left. Answers whether all that this window has is in the copy. */
  close(): Promise<boolean>
}

/** All copies in one store. */
export interface Copies {
  open(place: Place, lock: Lock, merge: Merge): Copy
  /** Every copy there is, to ask the service whether the person may still have it. */
  all(): Promise<readonly CopyAt[]>
  /**
   * Deletes one, and tries again until that is done. An open window can't write to it any
   * more.
   */
  drop(place: Place, key: string): Promise<void>
}

export function copies(parts: CopiesParts): Copies {
  const { store } = parts
  return {
    open: (place, lock, merge) => new OpenCopy(place, lock, merge, parts),
    all: () => store.copies(),
    drop: (place, key) => dropped(place, key, parts),
  }
}

class OpenCopy implements Copy {
  #copy: State = awayCopy
  #pass = 0
  /** The copy that this window last knew, also while it looks again. */
  #number: number | undefined
  /** What the newest look returned. */
  #shown: Shown | undefined
  /** Counts looks and refusals. A look that was overtaken by either changes nothing. */
  #turn = 0
  #isWriting = false
  #writing: Promise<void> = Promise.resolve()
  /** Ends the wait for more to write, or to try again. */
  #stop: (() => void) | undefined
  #failures = 0
  #dropping: Promise<void> | undefined
  #closed: Promise<boolean> | undefined
  readonly #listeners = new Set<() => void>()

  constructor(
    readonly place: Place,
    readonly lock: Lock,
    readonly merge: Merge,
    readonly parts: CopiesParts,
  ) {}

  view(): CopyView {
    const { stage, isWritten, owed } = this.#copy
    return { isStale: stage === "stale", isWhole: isWritten && owed.length === 0 }
  }

  onChange(listener: () => void): () => void {
    const own = () => listener()
    this.#listeners.add(own)
    return () => void this.#listeners.delete(own)
  }

  async look(): Promise<Shown> {
    if (this.#closed !== undefined) throw new Error("the copy is closed")
    this.#shown = undefined
    // What it heard before the connection was lost isn't anywhere else on this computer.
    await this.#flush()
    const turn = this.#leave()
    await this.#writing
    await this.#dropping
    const { place, lock } = this
    const found = await this.parts.store.look(place, lock.key)
    const pieces = await opened(found.pieces ?? [], place, lock)
    const unsent = await opened(found.unsent, place, lock)
    if (turn !== this.#turn) return { pieces: undefined, unsent: changes(unsent) }
    const startsOver = pieces.some(({ bytes }) => bytes === undefined)
    this.#pass = found.pass
    this.#set(
      lookedAt({
        number: found.number,
        pieces: pieces.length,
        startsOver,
      }),
    )
    const isShown = found.pieces !== undefined && !startsOver
    this.#shown = {
      pieces: isShown ? changes(pieces).map(({ bytes }) => bytes) : undefined,
      unsent: changes(unsent),
    }
    return this.#shown
  }

  letIn(shown: Shown, whole: Uint8Array, { startsOver = false } = {}): void {
    if (shown !== this.#shown) return
    this.#set(letIn(this.#copy, whole.slice(), startsOver))
  }

  heard(bytes: Uint8Array): void {
    this.#set(heard(this.#copy, bytes.slice()))
  }

  arrived(changes: readonly Uint8Array[]): number | undefined {
    const number = this.#number
    this.#set(changes.reduce(heard, this.#copy))
    return number
  }

  shutOut(): Promise<void> {
    this.#leave()
    // One that is on its way may have reached the disk before the newest look.
    const dropping = Promise.resolve(this.#dropping)
      .then(() => dropped(this.place, this.lock.key, this.parts))
      .finally(() => {
        if (this.#dropping === dropping) this.#dropping = undefined
      })
    this.#dropping = dropping
    return dropping
  }

  close(): Promise<boolean> {
    this.#closed ??= this.#close()
    return this.#closed
  }

  /** Writes what is owed now, once. */
  async #flush(): Promise<void> {
    await this.#writing
    this.#stopWaiting()
    this.#start()
    await this.#writing
  }

  async #close(): Promise<boolean> {
    await this.#flush()
    const { isWhole } = this.view()
    this.#leave()
    return isWhole
  }

  /** Writes nothing more for the access it had. */
  #leave(): number {
    this.#stopWaiting()
    this.#shown = undefined
    this.#set(awayCopy)
    this.#turn += 1
    return this.#turn
  }

  #set(copy: State): void {
    if (copy === this.#copy) return
    this.#copy = copy
    if (copy.stage === "looked" || copy.stage === "in") this.#number = copy.number
    this.#write()
    for (const listener of [...this.#listeners]) {
      try {
        listener()
      } catch (error) {
        this.#threw(error)
      }
    }
  }

  /** Brings the disk up to the window, one step at a time. */
  #write(): void {
    if (this.#isWriting || this.#stop !== undefined) return
    const step = copyStep(this.#copy, MOST_PIECES)
    if (step === undefined) return
    if (step.do === "add" && this.#closed === undefined) this.#later(GATHER_MS)
    else this.#start(step)
  }

  #start(step = copyStep(this.#copy, MOST_PIECES)): void {
    if (this.#isWriting || step === undefined) return
    this.#isWriting = true
    this.#writing = this.#steps(step)
  }

  /** Goes on without waiting while there is more, since that came while it wrote. */
  async #steps(first: CopyStep): Promise<void> {
    let step: CopyStep | undefined = first
    while (step !== undefined) {
      const turn = this.#turn
      const next = await this.#step(step)
      if (turn === this.#turn) {
        if (next === undefined) {
          this.#later(waitOf(this.#failures))
          this.#failures += 1
          break
        }
        this.#failures = 0
        this.#set(next(this.#copy))
      }
      step = copyStep(this.#copy, MOST_PIECES)
    }
    this.#isWriting = false
  }

  /** What the step changes, or undefined when the disk didn't do it. */
  async #step(step: CopyStep): Promise<((copy: State) => State) | undefined> {
    try {
      const now = await this.#ask(step)
      if (now.answer === "done") return (copy) => stepped(copy, step, now)
      return now.answer === "stale" ? stale : undefined
    } catch (error) {
      this.#threw(error)
      return undefined
    }
  }

  async #ask(step: CopyStep): Promise<CopyAnswer> {
    const { store } = this.parts
    const { place, lock } = this
    const claim = { place, key: lock.key, pass: this.#pass, number: this.#copy.number }
    if (step.do === "whole") {
      return await store.begin(claim, await this.#sealed(step.owed), step.startsOver)
    }
    if (step.do === "add") return await store.keep(claim, await this.#sealed(step.owed))
    const found = await store.look(place, lock.key)
    if (found.pass !== claim.pass || found.number !== claim.number) {
      return { answer: "stale" }
    }
    const pieces = await opened(found.pieces ?? [], place, lock)
    const readable = changes(pieces)
    // Only the service can say what it was. The next look sees that it has to start over.
    if (readable.length < pieces.length) return { answer: "stale" }
    if (pieces.length < 2) {
      return { answer: "done", number: found.number, pieces: pieces.length }
    }
    const one = await this.#sealed(readable.map(({ bytes }) => bytes))
    const instead = pieces.map(({ id }) => id)
    return await store.keep(claim, one, instead)
  }

  async #sealed(pieces: readonly Uint8Array[]): Promise<Sealed> {
    const [only, ...others] = pieces
    const bytes = only && others.length === 0 ? only : this.merge(pieces)
    const id = (this.parts.newId ?? newId)()
    return { id, sealed: await this.lock.seal(bytes, this.place, id) }
  }

  #later(ms: number): void {
    if (this.#closed !== undefined) return
    this.#stop = (this.parts.after ?? after)(ms, () => {
      this.#stop = undefined
      this.#start()
    })
  }

  #stopWaiting(): void {
    this.#stop?.()
    this.#stop = undefined
  }

  #threw(error: unknown): void {
    ;(this.parts.onError ?? console.error)(error)
  }
}

interface Opened {
  readonly id: string
  readonly bytes: Uint8Array | undefined
}

async function opened(
  all: readonly Sealed[],
  place: Place,
  lock: Lock,
): Promise<readonly Opened[]> {
  return await Promise.all(
    all.map(async ({ id, sealed }) => ({
      id,
      bytes: await lock.open(sealed, place, id),
    })),
  )
}

/** A copy must not outlast a refusal because the disk failed once. */
async function dropped(place: Place, key: string, parts: CopiesParts): Promise<void> {
  for (let failures = 0; ; failures += 1) {
    try {
      return await parts.store.drop(place, key)
    } catch (error) {
      ;(parts.onError ?? console.error)(error)
      await new Promise<void>((go) => (parts.after ?? after)(waitOf(failures), go))
    }
  }
}

/** Those that could be opened. */
function changes(all: readonly Opened[]): readonly Change[] {
  return all.filter((one): one is Change => one.bytes !== undefined)
}

function waitOf(failures: number): number {
  return Math.min(LONGEST_RETRY_MS, FIRST_RETRY_MS * 2 ** failures)
}
