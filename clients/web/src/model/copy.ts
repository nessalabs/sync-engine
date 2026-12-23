/**
 * One window's part in keeping a copy of a thing on disk. A copy is a set of pieces that
 * can be put together in any order, and some of them more than once. It never has what the
 * service doesn't.
 */
export interface Copy {
  /**
   * Away: nothing is kept. Looked: it has the copy's number and asks the service. In: the
   * service let it in, so it may write. Stale: the copy was dropped since it looked, and
   * it has to look and ask again.
   */
  readonly stage: "away" | "looked" | "in" | "stale"
  /** The copy's number when it looked. A write with an older one is refused. */
  readonly number: number
  /** What the service has and this window still has to write. The whole thing goes first. */
  readonly owed: readonly Uint8Array[]
  /** Whether the whole thing was written. */
  readonly isWritten: boolean
  /** Whether what is on disk is wrong, and has to go when the whole thing is written. */
  readonly startsOver: boolean
  /** How many pieces there were when the disk last said. */
  readonly pieces: number
  /** Whether the whole thing was just added to what was there, which mostly is the same. */
  readonly isDouble: boolean
}

/** What a look found on disk. */
export interface Looked {
  readonly number: number
  readonly pieces: number
  /** Some of it can't be opened. */
  readonly startsOver: boolean
}

export type CopyStep =
  | {
      readonly do: "whole"
      readonly owed: readonly Uint8Array[]
      readonly startsOver: boolean
    }
  | { readonly do: "add"; readonly owed: readonly Uint8Array[] }
  | { readonly do: "merge" }

/** What the disk said to a step: the copy's number and how many pieces there are now. */
export interface Stepped {
  readonly number: number
  readonly pieces: number
}

export const awayCopy: Copy = {
  stage: "away",
  number: 0,
  owed: [],
  isWritten: false,
  startsOver: false,
  pieces: 0,
  isDouble: false,
}

/** Has to come before the service is asked. A drop after it then stops every write. */
export function lookedAt(found: Looked): Copy {
  return { ...awayCopy, stage: "looked", ...found }
}

/**
 * The service let the window in and gave it the whole thing. With `startsOver` nothing of
 * the copy so far is right any more, which only counts right after a look: the window may
 * have written something of the old thing since.
 */
export function letIn(copy: Copy, whole: Uint8Array, startsOver: boolean): Copy {
  if (copy.stage === "in" && startsOver) return stale(copy)
  if (copy.stage !== "looked") return heard(copy, [whole])
  return {
    ...copy,
    stage: "in",
    owed: [whole, ...copy.owed],
    startsOver: copy.startsOver || startsOver,
  }
}

/**
 * What the service has. It can come before the window is let in, and the whole
 * thing may be older than it.
 */
export function heard(copy: Copy, pieces: readonly Uint8Array[]): Copy {
  if (copy.stage !== "looked" && copy.stage !== "in") return copy
  return { ...copy, owed: [...copy.owed, ...pieces] }
}

/** What the copy on disk lacks. With more than `mostPieces` they are put together. */
export function copyStep(copy: Copy, mostPieces: number): CopyStep | undefined {
  if (copy.stage !== "in") return undefined
  const { owed, isWritten, startsOver } = copy
  if (!isWritten) return { do: "whole", owed, startsOver }
  if (owed.length > 0) return { do: "add", owed }
  return copy.pieces > (copy.isDouble ? 1 : mostPieces) ? { do: "merge" } : undefined
}

export function stepped(copy: Copy, step: CopyStep, now: Stepped): Copy {
  if (copy.stage !== "in") return copy
  if (step.do === "merge") return { ...copy, ...now, isDouble: false }
  const rest = { ...copy, ...now, owed: copy.owed.slice(step.owed.length) }
  return step.do === "add"
    ? rest
    : { ...rest, isWritten: true, startsOver: false, isDouble: true }
}

/** The copy was dropped since the window looked, or can't be used. */
export function stale(copy: Copy): Copy {
  return copy.stage === "away" ? copy : { ...awayCopy, stage: "stale" }
}
