/** Where changes go: whose they are and at which service, and to which of its things. */
export interface Place {
  /** One person at one service. Forgetting takes a whole scope. */
  readonly scope: string
  /** One thing of it that changes are made to, in order. */
  readonly stream: string
}

/** The host's way to seal bytes, so that nothing readable is on disk. */
export interface Lock {
  /** A public name for the key. Only changes sealed under the same name are read. */
  readonly key: string
  seal(bytes: Uint8Array, place: Place, id: string): Promise<Uint8Array>
  /**
   * Undefined when they never will open. The others are still taken over then, and these
   * stay on disk. Rejects when they may open later, and then none of them are taken.
   */
  open(sealed: Uint8Array, place: Place, id: string): Promise<Uint8Array | undefined>
}

/** Who writes, and what must still be true for it to count. */
export interface Claim {
  readonly place: Place
  readonly key: string
  /** One opened outbox. A name is never used twice. */
  readonly maker: string
  /** The scope's number, as {@link OutboxStore.pass} gave it. */
  readonly pass: number
}

export interface Sealed {
  readonly id: string
  readonly sealed: Uint8Array
  /** Why it was refused for good. */
  readonly reason?: string
}

export interface ArrivedChange {
  readonly id: string
  /** The number of the copy that the window knew when the answer came, if it knew one. */
  readonly copy?: number | undefined
}

/** What became of changes that are on disk. */
export interface Settled {
  readonly arrived: readonly ArrivedChange[]
  readonly dropped: readonly string[]
  readonly refused: readonly { readonly id: string; readonly reason: string }[]
}

/** What was found under an id. */
export type Found = Pick<Sealed, "id" | "reason">

export interface Kept extends Sealed {
  readonly maker: string
}

/** What is on disk for one place under one key. */
export interface Left extends Place {
  readonly key: string
  readonly makers: readonly string[]
  readonly unsent: number
  readonly aside: number
}

/**
 * Forgotten: the scope has another number by now. Taken: another window counted the
 * claim's maker as gone and has all it left. Nothing is written then, also when the
 * window that died still had a write on its way. That could otherwise land after its
 * other changes were taken over, and be sent before them.
 */
export type StoreAnswer = "done" | "full" | "forgotten" | "taken"

/** Changed: there isn't exactly what was named. */
export type TakeAnswer = "done" | "changed" | "forgotten" | "taken"

/**
 * Keeps sealed changes on disk, for all windows together. Each call happens whole or not
 * at all, also when the window dies during it, and a promise is only fulfilled once what
 * it did is on disk. A call that fails rejects. `checkStore` runs a store through what
 * it must do.
 */
export interface OutboxStore {
  /** The scope's number. It changes whenever the scope is forgotten. */
  pass(scope: string): Promise<number>
  /** All changes for a place under a key, in the order they were first put. */
  read(
    place: Place,
    key: string,
  ): Promise<{ readonly pass: number; readonly kept: readonly Kept[] }>
  /**
   * Gives all changes of the makers `from` in the claim's place and under its key to the
   * claim's maker, when those are exactly `found`, reasons included. Their order stays. From then on `from`
   * are taken: they can't put or take anything.
   */
  take(
    claim: Claim,
    from: readonly string[],
    found: readonly Found[],
  ): Promise<TakeAnswer>
  /** Puts new changes after all others. An id that is there already is passed over. */
  put(claim: Claim, changes: readonly Sealed[]): Promise<StoreAnswer>
  /**
   * Clears what arrived and what was dropped, and marks what was refused. Where there is a
   * copy of the claim's place and key, a change that arrived becomes a piece of it, under
   * its id, unless it names another copy's number: that copy went, and the new one may be
   * of a thing that never had the change. Ids that aren't there are passed over. On a full
   * disk copies go first, and it is only "full" when that didn't help. Never "taken": what
   * arrived or was refused is so whoever has it.
   */
  settle(claim: Claim, settled: Settled): Promise<StoreAnswer>
  /** What there is, for all places. */
  left(): Promise<readonly Left[]>
  /** Deletes a scope and refuses every claim made before. */
  forget(scope: string): Promise<void>
}

/** Which copy a window may write to. Every drop changes the numbers. */
export interface CopyClaim {
  readonly place: Place
  readonly key: string
  readonly pass: number
  readonly number: number
}

/**
 * Stale: the copy was dropped or started over since the claim's number was read, or the scope
 * was forgotten. Nothing is written then.
 */
export type CopyAnswer =
  | { readonly answer: "done"; readonly number: number; readonly pieces: number }
  | { readonly answer: "full" | "stale" }

/** What is on disk for a place under a key. */
export interface OnDisk {
  readonly pass: number
  readonly number: number
  /** The whole thing, together. Undefined when there is no copy. */
  readonly pieces: readonly Sealed[] | undefined
  /** What waits to be sent, of all makers, in the order it was put. */
  readonly unsent: readonly Sealed[]
}

export interface CopyAt extends Place {
  readonly key: string
}

/**
 * Keeps sealed copies beside the unsent changes, in the same database, under the same
 * `forget`. When there is no room for a write, whole copies go first, those that were
 * looked at longest ago, and never the one that is written to. An unsent change is never
 * refused while there is a copy that could go. Copies that went stay gone when the write
 * then fails, since they can be fetched again.
 */
export interface CopyStore {
  /** Also makes the copy the last one to go. */
  look(place: Place, key: string): Promise<OnDisk>
  /**
   * Adds the whole thing, and makes the copy if there is none. With `startsOver` it takes
   * the place of all there was, under a new number.
   */
  begin(claim: CopyClaim, whole: Sealed, startsOver: boolean): Promise<CopyAnswer>
  /** Adds a piece to a copy, and deletes those that it stands for. */
  keep(claim: CopyClaim, piece: Sealed, instead?: readonly string[]): Promise<CopyAnswer>
  /** Deletes a copy, if there is one, and refuses every claim made before. */
  drop(place: Place, key: string): Promise<void>
  /** All there are. */
  copies(): Promise<readonly CopyAt[]>
}

/** Knows which makers are still there. */
export interface Makers {
  /**
   * Says that a maker is here, until the returned function is called or the window is
   * gone, however it went.
   */
  here(maker: string): Promise<() => void>
  /** Those of `makers` that are gone. */
  gone(makers: readonly string[]): Promise<readonly string[]>
}
