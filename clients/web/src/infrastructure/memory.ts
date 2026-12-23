import type {
  Claim,
  CopyAnswer,
  CopyClaim,
  CopyStore,
  Makers,
  OutboxStore,
  Place,
  Sealed,
  StoreAnswer,
  TakeAnswer,
} from "../application/ports.ts"
import { isSame, leftOf } from "./left.ts"

interface Row extends Omit<Sealed, "id"> {
  readonly scope: string
  readonly stream: string
  readonly key: string
  readonly maker: string
}

interface CopyRow extends Place {
  readonly key: string
  number: number
  /** When it was last looked at. */
  used: number
  pieces: Sealed[] | undefined
}

/** Keeps everything for as long as the object lives. For tests, and to compare with. */
export function memoryOutboxStore({ maxBytes = Infinity } = {}): OutboxStore & CopyStore {
  const rows = new Map<string, Row>()
  const passes = new Map<string, number>()
  /** With their scope. */
  const taken = new Map<string, string>()
  const passOf = (scope: string) => passes.get(scope) ?? 0
  const isStale = ({ place, pass }: Pick<Claim, "place" | "pass">) =>
    passOf(place.scope) !== pass
  const copies = new Map<string, CopyRow>()
  let uses = 0

  function copyAt({ scope, stream }: Place, key: string): CopyRow {
    const name = JSON.stringify([scope, stream, key])
    const none = { number: 0, used: 0, pieces: undefined }
    const copy = copies.get(name) ?? { scope, stream, key, ...none }
    copies.set(name, copy)
    return copy
  }

  function clear(copy: CopyRow): void {
    Object.assign(copy, { number: copy.number + 1, pieces: undefined })
  }

  /** Makes room by dropping copies, if that is enough. */
  function hasRoom(news: readonly Sealed[], own?: CopyRow): boolean {
    const bytesOf = (all: Iterable<Pick<Sealed, "sealed">>) =>
      [...all].reduce((sum, { sealed }) => sum + sealed.length, 0)
    const others = [...copies.values()].filter((one) => one.pieces && one !== own)
    others.sort((one, other) => one.used - other.used)
    let room =
      maxBytes - bytesOf(rows.values()) - bytesOf(news) - bytesOf(own?.pieces ?? [])
    if (room < 0) return false
    for (const copy of others.reverse()) {
      room -= bytesOf(copy.pieces ?? [])
      if (room < 0) clear(copy)
    }
    return true
  }

  function current(claim: CopyClaim): CopyRow | undefined {
    const copy = copyAt(claim.place, claim.key)
    return isStale(claim) || copy.number !== claim.number ? undefined : copy
  }

  function add(
    copy: CopyRow,
    piece: Sealed,
    instead: readonly string[] | "over",
  ): CopyAnswer {
    const before = copy.pieces
    copy.pieces =
      instead === "over" ? [] : (before ?? []).filter(({ id }) => !instead.includes(id))
    if (!hasRoom([piece], copy)) {
      copy.pieces = before
      return { answer: "full" }
    }
    copy.pieces.push(piece)
    if (instead === "over") copy.number += 1
    return { answer: "done", number: copy.number, pieces: copy.pieces.length }
  }

  return {
    pass: async (scope) => passOf(scope),
    async read({ scope, stream }, key) {
      const kept = [...rows]
        .filter(([, row]) => row.scope === scope && row.stream === stream)
        .filter(([, row]) => row.key === key)
        .map(([id, { maker, sealed, reason }]) =>
          reason === undefined ? { id, maker, sealed } : { id, maker, sealed, reason },
        )
      return { pass: passOf(scope), kept }
    },
    async take(claim, from, found): Promise<TakeAnswer> {
      if (isStale(claim)) return "forgotten"
      const { place, key, maker } = claim
      if (taken.has(maker)) return "taken"
      const theirs = [...rows].filter(
        ([, row]) =>
          from.includes(row.maker) &&
          row.key === key &&
          row.scope === place.scope &&
          row.stream === place.stream,
      )
      if (
        !isSame(
          found,
          theirs.map(([id, row]) => ({ ...row, id })),
        )
      )
        return "changed"
      for (const [id, row] of theirs) rows.set(id, { ...row, maker })
      for (const one of from) taken.set(one, place.scope)
      return "done"
    },
    async put(claim, changes): Promise<StoreAnswer> {
      if (isStale(claim)) return "forgotten"
      const { place, key, maker } = claim
      if (taken.has(maker)) return "taken"
      const news = changes.filter(({ id }) => !rows.has(id))
      if (!hasRoom(news)) return "full"
      for (const { id, ...rest } of news) rows.set(id, { ...place, key, maker, ...rest })
      return "done"
    },
    async settle(claim, { arrived, dropped, refused }): Promise<StoreAnswer> {
      if (isStale(claim)) return "forgotten"
      const copy = copyAt(claim.place, claim.key)
      for (const { id, copy: number = copy.number } of arrived) {
        const row = rows.get(id)
        const isPart = row !== undefined && number === copy.number
        if (isPart) copy.pieces?.push({ id, sealed: row.sealed })
        rows.delete(id)
      }
      for (const id of dropped) rows.delete(id)
      for (const { id, reason } of refused) {
        const row = rows.get(id)
        if (row !== undefined) rows.set(id, { ...row, reason })
      }
      return "done"
    },
    async left() {
      return leftOf(rows.values())
    },
    async forget(scope) {
      passes.set(scope, passOf(scope) + 1)
      for (const [id, row] of rows) if (row.scope === scope) rows.delete(id)
      for (const [maker, of] of taken) if (of === scope) taken.delete(maker)
      for (const [name, copy] of copies) if (copy.scope === scope) copies.delete(name)
    },
    async look(place, key) {
      const copy = copyAt(place, key)
      if (copy.pieces) copy.used = uses += 1
      const { number, pieces } = copy
      const unsent = [...rows]
        .map(([id, row]) => ({ id, ...row }))
        .filter((row) => row.scope === place.scope && row.stream === place.stream)
        .filter((row) => row.key === key && row.reason === undefined)
      return {
        pass: passOf(place.scope),
        number,
        pieces: pieces && [...pieces],
        unsent: unsent.map(({ id, sealed }) => ({ id, sealed })),
      }
    },
    async begin(claim, whole, startsOver) {
      const copy = current(claim)
      if (copy === undefined) return { answer: "stale" }
      const answer = add(copy, whole, startsOver ? "over" : [])
      if (answer.answer === "done") copy.used = uses += 1
      return answer
    },
    async keep(claim, piece, instead = []) {
      const copy = current(claim)
      return copy?.pieces ? add(copy, piece, instead) : { answer: "stale" }
    },
    async drop(place, key) {
      clear(copyAt(place, key))
    },
    async copies() {
      const there = [...copies.values()].filter(({ pieces }) => pieces !== undefined)
      return there.map(({ scope, stream, key }) => ({ scope, stream, key }))
    },
  }
}

/** Makers that are here until they say otherwise. */
export function memoryMakers(): Makers {
  const here = new Set<string>()
  return {
    async here(maker) {
      here.add(maker)
      return () => void here.delete(maker)
    },
    gone: async (makers) => makers.filter((maker) => !here.has(maker)),
  }
}
