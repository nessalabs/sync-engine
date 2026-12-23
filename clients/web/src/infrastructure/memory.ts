import type {
  Claim,
  Makers,
  OutboxStore,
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

/** Keeps changes for as long as the object lives. For tests, and to compare with. */
export function memoryOutboxStore({ maxBytes = Infinity } = {}): OutboxStore {
  const rows = new Map<string, Row>()
  const passes = new Map<string, number>()
  /** With their scope. */
  const taken = new Map<string, string>()
  const passOf = (scope: string) => passes.get(scope) ?? 0
  const isStale = ({ place, pass }: Claim) => passOf(place.scope) !== pass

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
      const sizes = [...rows.values(), ...news].map(({ sealed }) => sealed.length)
      if (sizes.reduce((sum, size) => sum + size, 0) > maxBytes) return "full"
      for (const { id, ...rest } of news) rows.set(id, { ...place, key, maker, ...rest })
      return "done"
    },
    async settle(claim, clear, mark): Promise<StoreAnswer> {
      if (isStale(claim)) return "forgotten"
      for (const id of clear) rows.delete(id)
      for (const { id, reason } of mark) {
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
