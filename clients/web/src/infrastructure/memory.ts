import type {
  Claim,
  Makers,
  OutboxStore,
  Sealed,
  StoreAnswer,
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
    async take(claim, from, ids) {
      if (isStale(claim)) return false
      const { place, key } = claim
      const theirs = [...rows].filter(
        ([, row]) =>
          row.maker === from &&
          row.key === key &&
          row.scope === place.scope &&
          row.stream === place.stream,
      )
      if (
        !isSame(
          ids,
          theirs.map(([id]) => id),
        )
      )
        return false
      for (const [id, row] of theirs) rows.set(id, { ...row, maker: claim.maker })
      return true
    },
    async put(claim, changes): Promise<StoreAnswer> {
      if (isStale(claim)) return "forgotten"
      const { place, key, maker, holds } = claim
      if (holds !== undefined && rows.get(holds)?.maker !== maker) return "taken"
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
