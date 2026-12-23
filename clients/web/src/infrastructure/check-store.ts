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
  const claim = (maker: string, pass = 0, place = page): Claim => ({
    place,
    key: "k",
    maker,
    pass,
  })
  const ids = async (place = page, key = "k") =>
    (await store.read(place, key)).kept.map(({ id, maker, reason }) => [
      id,
      maker,
      reason,
    ])
  const found = (ids: readonly string[]) => ids.map((id) => ({ id }))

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
  same(
    await store.take(taker, ["m1"], found(["b", "a"])),
    "changed",
    "take all of a maker or nothing",
  )
  same(
    await store.take(taker, ["m1"], found(["b", "a", "c", "x"])),
    "changed",
    "take only what is there",
  )
  same(
    await store.take(taker, ["m1"], found(["c", "a", "b"])),
    "done",
    "take all of a maker",
  )
  same(
    await store.take(claim("m5"), ["m1"], found(["b", "a", "c"])),
    "changed",
    "let one taker win",
  )
  same(await store.put(first, [sealed("late")]), "taken", "refuse who was taken over")
  same(
    await store.take(first, ["m2"], found(["0"])),
    "taken",
    "let nobody take who was taken",
  )
  same(await store.settle(first, [], []), "done", "let anybody settle")

  const settled = store.settle(
    taker,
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
  const marked = [{ id: "b", reason: "large" }, { id: "c" }]
  const last = claim("m5")
  same(await store.take(last, ["m4"], found(["b", "c"])), "changed", "see a new reason")
  same(await store.take(last, ["m4"], marked), "done", "take reasons along")
  const left = [...(await store.left())].sort((a, b) => (a.scope < b.scope ? -1 : 1))
  same(
    left.map(({ makers, ...one }) => [one, [...makers].sort()]),
    [
      [{ ...page, key: "k", unsent: 2, aside: 1 }, ["m2", "m5"]],
      [{ ...other, key: "k", unsent: 1, aside: 0 }, ["m3"]],
    ],
    "say what is left",
  )

  await store.forget("ana")
  same([await store.pass("ana"), await store.pass("ben")], [1, 0], "number each scope")
  same(await store.read(page, "k"), { pass: 1, kept: [] }, "forget all of a scope")
  same(await store.put(first, [sealed("e")]), "forgotten", "refuse a claim from before")
  same(await store.settle(first, [], []), "forgotten", "refuse to settle after it")
  same(
    await store.take(first, ["m2"], found(["0"])),
    "forgotten",
    "let nobody take after it",
  )
  same(await ids(other), [["d", "m3", undefined]], "forget no other scope")

  const many = { scope: "cleo", stream: "page" }
  const by = (maker: string) => claim(maker, 0, many)
  await store.put(by("m7"), [sealed("f")])
  await store.put(by("m8"), [sealed("g")])
  await store.put(by("m7"), [sealed("h")])
  const makers = ["m7", "m8"]
  same(
    await store.take(by("m9"), makers, found(["f", "h"])),
    "changed",
    "take all of all makers",
  )
  same(
    await store.take(by("m9"), makers, found(["f", "g", "h"])),
    "done",
    "take of many at once",
  )
  const taken = ["f", "g", "h"].map((id) => [id, "m9", undefined])
  same(await ids(many), taken, "keep the order across makers")
  same(await store.put(claim("m6", 1), [sealed("e")]), "done", "take new claims after it")
  await store.forget("ana")
  await store.forget("ben")
  await store.forget("cleo")
  same(await store.left(), [], "have nothing after everything was forgotten")
}
