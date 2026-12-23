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

/**
 * What was put on disk under each id: a refusal's reason, or undefined while it waits.
 * Another window may have taken it, and clears it only when it arrived or was dropped.
 */
type Disk = ReadonlyMap<string, string | undefined>

/** What to do to the disk next. */
export type DiskStep =
  | {
      readonly do: "settle"
      readonly arrived: readonly {
        readonly id: string
        readonly copy?: number | undefined
      }[]
      readonly dropped: readonly string[]
      readonly refused: readonly Aside[]
    }
  | { readonly do: "put"; readonly changes: readonly (Change | Aside)[] }

/** One window's unsent changes to one stream. The only owner of what is unsent. */
export interface Queue {
  /** In the order they were made. */
  readonly unsent: readonly Change[]
  readonly aside: readonly Aside[]
  /** The changes at the front that are out. */
  readonly out?: Batch
  /** Up to the last one that was taken over. What is taken over later goes after these. */
  readonly taken: number
  readonly trouble?: Trouble
  readonly isForgotten: boolean
  readonly batches: number
  readonly disk: Disk
  /** Refused changes that the person has seen. Anything else that goes has arrived. */
  readonly dropped: ReadonlySet<string>
  /** For changes that arrived: the number of the copy that the window knew then. */
  readonly copies: ReadonlyMap<string, number>
}

export const lockedQueue: Queue = {
  unsent: [],
  aside: [],
  taken: 0,
  trouble: "locked",
  isForgotten: false,
  batches: 0,
  disk: new Map(),
  dropped: new Set(),
  copies: new Map(),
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
 * Takes over what windows that are gone left on disk, in the order it is there. It goes
 * before this window's own changes, which are newer, unless they are out. It goes after
 * what was taken over earlier, since a window that isn't really gone may have made both.
 */
export function tookOver(queue: Queue, left: readonly (Change | Aside)[]): Queue {
  if (queue.isForgotten) return queue
  const held = new Set([...queue.unsent, ...queue.aside].map(({ id }) => id))
  const news = left.filter(({ id }) => !queue.disk.has(id) && !held.has(id))
  const at = Math.max(queue.taken, queue.out?.changes.length ?? 0)
  const unsent = news.filter((change) => !isAside(change))
  const disk = new Map(queue.disk)
  for (const change of left) disk.set(change.id, reasonOf(change))
  return {
    ...queue,
    disk,
    taken: unsent.length > 0 ? at + unsent.length : queue.taken,
    unsent: [...queue.unsent.slice(0, at), ...unsent, ...queue.unsent.slice(at)],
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
export function answered(queue: Queue, batch: Batch, copy?: number): Queue {
  if (queue.out?.number !== batch.number) return queue
  const { changes } = queue.out
  const copies = new Map(queue.copies)
  if (copy !== undefined) for (const { id } of changes) copies.set(id, copy)
  return { ...withoutFirst(queue, changes.length), copies }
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
    ...withoutFirst(queue, count),
    aside: [...queue.aside, ...aside],
  }
}

/** Nothing will ever be taken here, whether or not a batch is out. All is set aside. */
export function givenUp(queue: Queue, reason: string): Queue {
  if (queue.unsent.length === 0) return queue
  const aside = queue.unsent.map((change) => ({ ...change, reason }))
  return {
    ...withoutFirst(queue, queue.unsent.length),
    aside: [...queue.aside, ...aside],
  }
}

/** The person has seen these refused changes. */
export function dropped(queue: Queue, ids: readonly string[]): Queue {
  const seen = queue.aside.filter(({ id }) => ids.includes(id)).map(({ id }) => id)
  return {
    ...queue,
    aside: queue.aside.filter(({ id }) => !ids.includes(id)),
    dropped: new Set([...queue.dropped, ...seen]),
  }
}

/** Everything of this scope was deleted. Nothing is kept or handed out any more. */
export function forgotten(queue: Queue): Queue {
  const rest = without(withoutFirst(queue, queue.unsent.length), "trouble")
  return { ...rest, aside: [], disk: new Map(), isForgotten: true }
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
  const refused = queue.aside.filter(
    ({ id, reason }) => queue.disk.has(id) && queue.disk.get(id) !== reason,
  )
  if (clear.length > 0 || refused.length > 0) {
    const isDropped = (id: string) => queue.dropped.has(id)
    const arrived = clear
      .filter((id) => !isDropped(id))
      .map((id) => ({ id, copy: queue.copies.get(id) }))
    return { do: "settle", arrived, dropped: clear.filter(isDropped), refused }
  }
  const changes = wanted.filter(({ id }) => !queue.disk.has(id))
  return changes.length > 0 ? { do: "put", changes } : undefined
}

/** The disk did the step. */
export function written(queue: Queue, step: DiskStep): Queue {
  if (queue.isForgotten) return queue
  const disk = new Map(queue.disk)
  if (step.do === "settle") {
    const gone = [...step.arrived.map(({ id }) => id), ...step.dropped]
    for (const id of gone) disk.delete(id)
    for (const { id, reason } of step.refused) disk.set(id, reason)
    const next = settling({ ...queue, disk })
    return isKept(next) ? without(next, "trouble") : next
  }
  for (const change of step.changes) disk.set(change.id, reasonOf(change))
  return settling({ ...without(queue, "trouble"), disk })
}

/** The disk didn't do the step. Changes may go out without it. */
export function notWritten(queue: Queue, trouble: "full" | "failed"): Queue {
  return queue.isForgotten ? queue : settling({ ...queue, trouble })
}

/** After a step nothing is on its way to disk. How a change that isn't there went is moot. */
function settling(queue: Queue): Queue {
  const { disk, dropped, copies } = queue
  return {
    ...queue,
    dropped: new Set([...dropped].filter((id) => disk.has(id))),
    copies: new Map([...copies].filter(([id]) => disk.has(id))),
  }
}

/** Whether everything would be as it is now after a restart, a refusal's reason too. */
export function isKept({ unsent, aside, disk }: Queue): boolean {
  return [...unsent, ...aside].every(
    (change) => disk.has(change.id) && disk.get(change.id) === reasonOf(change),
  )
}

/** Nothing is out then either. */
function withoutFirst(queue: Queue, count: number): Queue {
  return {
    ...without(queue, "out"),
    unsent: queue.unsent.slice(count),
    taken: Math.max(0, queue.taken - count),
  }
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
