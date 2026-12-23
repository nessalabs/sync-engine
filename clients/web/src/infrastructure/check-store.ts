import type {
  Claim,
  CopyAnswer,
  CopyClaim,
  CopyStore,
  OutboxStore,
  Place,
  Sealed,
  Settled,
} from "../application/ports.ts"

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

const nothing: Settled = { arrived: [], dropped: [], refused: [] }

/** Takes an empty store through what every store must do. Throws if it doesn't. */
export async function checkStore(store: OutboxStore & CopyStore): Promise<void> {
  await checkChanges(store)
  await checkCopies(store)
}

async function checkChanges(store: OutboxStore): Promise<void> {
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
  same(await store.settle(first, nothing), "done", "let anybody settle")

  const settled = store.settle(taker, {
    arrived: [{ id: "a" }],
    dropped: ["gone"],
    refused: [
      { id: "b", reason: "large" },
      { id: "gone", reason: "large" },
    ],
  })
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
  same(await store.settle(first, nothing), "forgotten", "refuse to settle after it")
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

/** For a store in which nothing is left of the scopes "dora" and "emil". */
async function checkCopies(store: OutboxStore & CopyStore): Promise<void> {
  const place: Place = { scope: "dora", stream: "page" }
  const elsewhere: Place = { scope: "emil", stream: "page" }
  const maker: Claim = { place, key: "k", maker: "m1", pass: await store.pass("dora") }
  const found = async (at = place, key = "k") => {
    const { pass, number, pieces, unsent } = await store.look(at, key)
    const ids = pieces?.map(({ id }) => id).sort()
    return { claim: { place: at, key, pass, number }, ids, unsent }
  }
  const has = async (ids: readonly string[] | undefined, what: string) =>
    same((await found()).ids, ids, what)
  const answers = async (answer: Promise<CopyAnswer>, is: string, what: string) =>
    same((await answer).answer, is, what)

  const old = (await found()).claim
  const { number } = old
  await has(undefined, "start without a copy")
  await answers(store.keep(old, sealed("p0")), "stale", "add nothing to no copy")
  await store.put(maker, [sealed("a", 1), sealed("b", 2), sealed("c", 3)])
  await store.settle(maker, { ...nothing, arrived: [{ id: "a" }] })
  await has(undefined, "make no copy of what arrived")

  const begun = await store.begin(old, sealed("p1", 4), false)
  same(begun, { answer: "done", number, pieces: 1 }, "begin a copy")
  const refused = [{ id: "c", reason: "large" }]
  await store.settle(maker, {
    arrived: [{ id: "b", copy: number }],
    dropped: ["x"],
    refused,
  })
  await has(["b", "p1"], "make what arrived a piece")
  const { pieces = [] } = await store.look(place, "k")
  const bytes = pieces.map((one) => Array.from(one.sealed)).sort()
  same(bytes, [[2], [4]], "keep the bytes of pieces")
  await store.settle(maker, { ...nothing, dropped: ["c"] })
  await has(["b", "p1"], "make nothing of what was dropped")
  const again = await store.begin(old, sealed("p2", 5), false)
  same(again, { answer: "done", number, pieces: 3 }, "add to a copy that is there")
  const merged = await store.keep(old, sealed("p3", 6), ["b", "p1", "gone"])
  same(merged, { answer: "done", number, pieces: 2 }, "count the pieces")
  await has(["p2", "p3"], "put a piece in place of others")
  await store.put(maker, [sealed("d", 7), sealed("e", 8)])
  await store.settle(maker, { ...nothing, refused: [{ id: "d", reason: "large" }] })
  const waits = async (what: string) =>
    same(
      (await found()).unsent.map((one) => [one.id, Array.from(one.sealed)]),
      [["e", [8]]],
      what,
    )
  await waits("show what waits to be sent")

  same((await found(place, "other")).ids, undefined, "keep copies of keys apart")
  await store.begin((await found(elsewhere)).claim, sealed("p4"), false)
  const names = (await store.copies()).map((one) => [one.scope, one.stream, one.key])
  const both = [
    ["dora", "page", "k"],
    ["emil", "page", "k"],
  ]
  same(names.sort(), both, "name all copies")

  const next = await store.begin(old, sealed("p5"), true)
  must(next.answer === "done" && next.number !== number, "number a copy started over")
  await has(["p5"], "leave nothing when it starts over")
  await answers(store.keep(old, sealed("p6")), "stale", "refuse the number before that")
  await store.put(maker, [sealed("f"), sealed("g")])
  const arrived = [{ id: "f", copy: number }, { id: "g" }]
  await store.settle(maker, { ...nothing, arrived })
  await has(["g", "p5"], "add nothing that arrived for an earlier copy")
  await answers(store.begin(old, sealed("p6"), true), "stale", "refuse to begin with it")

  const dropped: CopyClaim = (await found()).claim
  await store.drop(place, "never there")
  await has(["g", "p5"], "leave a copy under another key alone")
  await store.drop(place, "k")
  await has(undefined, "drop a copy")
  await answers(store.keep(dropped, sealed("p7")), "stale", "refuse to add after a drop")
  await answers(
    store.begin(dropped, sealed("p7"), false),
    "stale",
    "refuse to begin after a drop",
  )
  await waits("drop no unsent change")
  await store.settle(maker, { ...nothing, arrived: [{ id: "e" }] })
  await has(undefined, "make no piece without a copy")

  const last = (await found()).claim
  await store.begin(last, sealed("p8"), false)
  await store.forget("dora")
  await has(undefined, "forget copies")
  await answers(store.keep(last, sealed("p9")), "stale", "refuse to add after forgetting")
  await answers(
    store.begin(last, sealed("p9"), false),
    "stale",
    "refuse to begin after forgetting",
  )
  same((await found(elsewhere)).ids, ["p4"], "forget no copy of another scope")
  await store.forget("emil")
  same(await store.copies(), [], "have no copy after everything was forgotten")
}
