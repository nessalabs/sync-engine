import type { Claim, OutboxStore, Place, Sealed } from "../application/ports.ts"

const page: Place = { scope: "ana", stream: "page" }
const sealed = (id: string, ...bytes: number[]): Sealed => ({
  id,
  sealed: new Uint8Array(bytes),
})

function must(isTrue: boolean, what: string): asserts isTrue {
  if (!isTrue) throw new Error(`the store must ${what}`)
}

function same(found: unknown, expected: unknown, what: string): void {
  must(JSON.stringify(found) === JSON.stringify(expected), what)
}

/** Takes an empty store through what every {@link OutboxStore} must do. Throws if not. */
export async function checkStore(store: OutboxStore): Promise<void> {
  const claim = (maker: string, pass = 0, place = page, holds?: string): Claim => ({
    place,
    key: "k",
    maker,
    pass,
    holds,
  })
  const ids = async (place = page, key = "k") =>
    (await store.read(place, key)).kept.map(({ id, maker, reason }) => [
      id,
      maker,
      reason,
    ])

  same(await store.read(page, "k"), { pass: 0, kept: [] }, "start empty")
  same(await store.left(), [], "start with nothing left")

  const first = claim("m1")
  same(await store.put(first, [sealed("b", 1), sealed("a", 2, 3)]), "done", "put changes")
  same(await store.put(claim("m2"), [sealed("0", 4)]), "done", "put another maker's")
  same(await store.put(first, [sealed("b", 9), sealed("c")]), "done", "pass over an id")
  const order = [
    ["b", "m1"],
    ["a", "m1"],
    ["0", "m2"],
    ["c", "m1"],
  ]
  same(
    await ids(),
    order.map(([id, maker]) => [id, maker, undefined]),
    "keep the order",
  )
  const bytes = (await store.read(page, "k")).kept.map((one) => Array.from(one.sealed))
  same(bytes, [[1], [2, 3], [4], []], "give back the bytes that were put first")

  same(await ids(page, "other"), [], "show only what one key sealed")
  const elsewhere = { scope: "ana", stream: "other" }
  same(await ids(elsewhere), [], "keep streams apart")
  const other = { scope: "ben", stream: "page" }
  await store.put(claim("m3", 0, other), [sealed("d", 5)])
  same(await ids(other), [["d", "m3", undefined]], "keep scopes apart")

  const taker = claim("m4")
  same(await store.take(taker, "m1", ["b", "a"]), false, "take all of a maker or nothing")
  same(
    await store.take(taker, "m1", ["b", "a", "c", "x"]),
    false,
    "take only what is there",
  )
  same(await store.take(taker, "m1", ["c", "a", "b"]), true, "take all of a maker")
  same(await store.take(claim("m5"), "m1", ["b", "a", "c"]), false, "let one taker win")
  const late = claim("m1", 0, page, "b")
  same(await store.put(late, [sealed("late")]), "taken", "refuse who was taken over")
  same(await store.settle(late, [], []), "done", "let anybody settle")

  const settled = store.settle(
    claim("m4", 0, page, "c"),
    ["a", "gone"],
    [
      { id: "b", reason: "large" },
      { id: "gone", reason: "large" },
    ],
  )
  same(await settled, "done", "settle")
  const after = [
    ["b", "m4", "large"],
    ["0", "m2", undefined],
    ["c", "m4", undefined],
  ]
  same(await ids(), after, "clear, mark, and keep the order")
  const left = [...(await store.left())].sort((a, b) => (a.scope < b.scope ? -1 : 1))
  same(
    left.map(({ makers, ...one }) => [one, [...makers].sort()]),
    [
      [{ ...page, key: "k", unsent: 2, aside: 1 }, ["m2", "m4"]],
      [{ ...other, key: "k", unsent: 1, aside: 0 }, ["m3"]],
    ],
    "say what is left",
  )

  await store.forget("ana")
  same([await store.pass("ana"), await store.pass("ben")], [1, 0], "number each scope")
  same(await store.read(page, "k"), { pass: 1, kept: [] }, "forget all of a scope")
  same(await store.put(first, [sealed("e")]), "forgotten", "refuse a claim from before")
  same(await store.settle(first, [], []), "forgotten", "refuse to settle after it")
  same(await store.take(first, "m2", ["0"]), false, "let nobody take after it")
  same(await ids(other), [["d", "m3", undefined]], "forget no other scope")
  same(await store.put(claim("m6", 1), [sealed("e")]), "done", "take new claims after it")
  await store.forget("ana")
  await store.forget("ben")
  same(await store.left(), [], "have nothing after everything was forgotten")
}
