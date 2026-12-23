import type { Found, Left, Place } from "../application/ports.ts"

interface Row extends Place {
  readonly key: string
  readonly maker: string
  readonly reason?: string
}

/** What the rows come to for each place and key. */
export function leftOf(rows: Iterable<Row>): readonly Left[] {
  const left = new Map<string, Left>()
  for (const { scope, stream, key, maker, reason } of rows) {
    const name = JSON.stringify([scope, stream, key])
    const one = left.get(name) ?? { scope, stream, key, makers: [], unsent: 0, aside: 0 }
    left.set(name, {
      ...one,
      makers: one.makers.includes(maker) ? one.makers : [...one.makers, maker],
      unsent: one.unsent + (reason === undefined ? 1 : 0),
      aside: one.aside + (reason === undefined ? 0 : 1),
    })
  }
  return [...left.values()]
}

/** Whether both are the same changes with the same reasons, in any order. */
export function isSame(some: readonly Found[], others: readonly Found[]): boolean {
  const reasons = new Map(some.map(({ id, reason }) => [id, reason]))
  return (
    reasons.size === others.length &&
    others.every(({ id, reason }) => reasons.has(id) && reasons.get(id) === reason)
  )
}
