/** Something somebody did, as bytes that only the host can read. */
export interface Change {
  /** Stays the same after a restart, so a receiver can recognise a repeat. */
  readonly id: string
  readonly bytes: Uint8Array
}

/** A change that was refused for good. It is never sent again. */
export interface Aside extends Change {
  readonly reason: string
}

/** Changes that are out. An answer names the batch, so a late one changes nothing. */
export interface Batch {
  readonly number: number
  readonly changes: readonly Change[]
}

/**
 * Why changes aren't on disk: there is no key to seal them with yet, there is no room,
 * or the disk failed.
 */
export type Trouble = "locked" | "full" | "failed"

/** What is on disk under each id: a refusal's reason, or undefined while it waits. */
type Disk = ReadonlyMap<string, string | undefined>

/** What to do to the disk next. */
export type DiskStep =
  | {
      readonly do: "settle"
      readonly clear: readonly string[]
      readonly mark: readonly Aside[]
    }
  | { readonly do: "put"; readonly changes: readonly (Change | Aside)[] }

/** One window's unsent changes to one stream. The only owner of what is unsent. */
export interface Queue {
  /** In the order they were made. */
  readonly unsent: readonly Change[]
  readonly aside: readonly Aside[]
  /** The changes at the front that are out. */
  readonly out?: Batch
  readonly trouble?: Trouble
  readonly isForgotten: boolean
  readonly batches: number
  readonly disk: Disk
}

export const lockedQueue: Queue = {
  unsent: [],
  aside: [],
  trouble: "locked",
  isForgotten: false,
  batches: 0,
  disk: new Map(),
}

export function added(queue: Queue, change: Change): Queue {
  if (queue.isForgotten) return queue
  return { ...queue, unsent: [...queue.unsent, change] }
}

/** There is a key now, so changes can be written. */
export function unlocked(queue: Queue): Queue {
  return queue.trouble === "locked" ? without(queue, "trouble") : queue
}

/**
 * Takes over what a window that is gone left on disk. It goes before what isn't out
 * yet, since what is made from now on may build on it.
 */
export function tookOver(queue: Queue, left: readonly (Change | Aside)[]): Queue {
  if (queue.isForgotten) return queue
  const held = new Set([...queue.unsent, ...queue.aside].map(({ id }) => id))
  const news = left.filter(({ id }) => !queue.disk.has(id) && !held.has(id))
  const count = queue.out?.changes.length ?? 0
  const disk = new Map(queue.disk)
  for (const change of left) disk.set(change.id, reasonOf(change))
  return {
    ...queue,
    disk,
    unsent: [
      ...queue.unsent.slice(0, count),
      ...news.filter((change) => !isAside(change)),
      ...queue.unsent.slice(count),
    ],
    aside: [...queue.aside, ...news.filter(isAside)],
  }
}

/**
 * The next batch: the first changes that are on disk, or that can't be put there, up to
 * `maxBytes` and at least one. Nothing while another batch is out.
 */
export function handedOut(queue: Queue, maxBytes: number): readonly [Queue, Batch?] {
  if (queue.out !== undefined) return [queue]
  const changes: Change[] = []
  let bytes = 0
  for (const change of queue.unsent) {
    if (!queue.disk.has(change.id) && queue.trouble === undefined) break
    bytes += change.bytes.length
    if (changes.length > 0 && bytes > maxBytes) break
    changes.push(change)
  }
  if (changes.length === 0) return [queue]
  const out = { number: queue.batches + 1, changes }
  return [{ ...queue, out, batches: out.number }, out]
}

/** The receiver has the batch. */
export function answered(queue: Queue, batch: Batch): Queue {
  if (queue.out?.number !== batch.number) return queue
  const unsent = queue.unsent.slice(queue.out.changes.length)
  return { ...without(queue, "out"), unsent }
}

/** Nobody knows whether the receiver has the batch. It goes out again. */
export function unanswered(queue: Queue, batch: Batch): Queue {
  return queue.out?.number === batch.number ? without(queue, "out") : queue
}

/**
 * The batch was refused for good. With `andLater` everything after it is set aside too,
 * because it builds on the batch.
 */
export function refused(
  queue: Queue,
  batch: Batch,
  reason: string,
  andLater: boolean,
): Queue {
  if (queue.out?.number !== batch.number) return queue
  const count = andLater ? queue.unsent.length : queue.out.changes.length
  const aside = queue.unsent.slice(0, count).map((change) => ({ ...change, reason }))
  return {
    ...without(queue, "out"),
    unsent: queue.unsent.slice(count),
    aside: [...queue.aside, ...aside],
  }
}

/** Nothing will ever be taken here, whether or not a batch is out. All is set aside. */
export function givenUp(queue: Queue, reason: string): Queue {
  if (queue.unsent.length === 0) return queue
  const aside = queue.unsent.map((change) => ({ ...change, reason }))
  return { ...without(queue, "out"), unsent: [], aside: [...queue.aside, ...aside] }
}

/** The person has seen these refused changes. */
export function dropped(queue: Queue, ids: readonly string[]): Queue {
  return { ...queue, aside: queue.aside.filter(({ id }) => !ids.includes(id)) }
}

/** Everything of this scope was deleted. Nothing is kept or handed out any more. */
export function forgotten(queue: Queue): Queue {
  const rest = without(without(queue, "out"), "trouble")
  return { ...rest, unsent: [], aside: [], disk: new Map(), isForgotten: true }
}

/**
 * What the disk lacks. Clearing goes first and alone, so that a full disk gets room.
 * All missing changes go in one step, so the disk never has a change without those
 * made before it.
 */
export function diskStep(queue: Queue): DiskStep | undefined {
  if (queue.isForgotten || queue.trouble === "locked") return undefined
  const wanted: readonly (Change | Aside)[] = [...queue.aside, ...queue.unsent]
  const ids = new Set(wanted.map(({ id }) => id))
  const clear = [...queue.disk.keys()].filter((id) => !ids.has(id))
  const mark = queue.aside.filter(
    ({ id, reason }) => queue.disk.has(id) && queue.disk.get(id) !== reason,
  )
  if (clear.length > 0 || mark.length > 0) return { do: "settle", clear, mark }
  const changes = wanted.filter(({ id }) => !queue.disk.has(id))
  return changes.length > 0 ? { do: "put", changes } : undefined
}

/** The disk did the step. */
export function written(queue: Queue, step: DiskStep): Queue {
  if (queue.isForgotten) return queue
  const disk = new Map(queue.disk)
  if (step.do === "settle") {
    for (const id of step.clear) disk.delete(id)
    for (const { id, reason } of step.mark) disk.set(id, reason)
    const next = { ...queue, disk }
    return isKept(next) ? without(next, "trouble") : next
  }
  for (const change of step.changes) disk.set(change.id, reasonOf(change))
  return { ...without(queue, "trouble"), disk }
}

/**
 * Another window counted this one as gone and took what it had on disk. It happens only
 * where windows can't see each other. Both send it, and this one writes its own again.
 */
export function tookFrom(queue: Queue): Queue {
  return { ...queue, disk: new Map() }
}

/** A change that is known to be on disk. */
export function onDisk(queue: Queue): string | undefined {
  return queue.disk.keys().next().value
}

/** The disk didn't do the step. Changes may go out without it. */
export function notWritten(queue: Queue, trouble: "full" | "failed"): Queue {
  return queue.isForgotten ? queue : { ...queue, trouble }
}

/** Whether everything would be as it is now after a restart, a refusal's reason too. */
export function isKept({ unsent, aside, disk }: Queue): boolean {
  return [...unsent, ...aside].every(
    (change) => disk.has(change.id) && disk.get(change.id) === reasonOf(change),
  )
}

function isAside(change: Change | Aside): change is Aside {
  return "reason" in change
}

function reasonOf(change: Change | Aside): string | undefined {
  return isAside(change) ? change.reason : undefined
}

function without<Key extends "out" | "trouble">(queue: Queue, key: Key): Queue {
  const { [key]: _, ...rest } = queue
  return rest as Queue
}
