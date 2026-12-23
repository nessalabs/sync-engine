import { IDBFactory, IDBObjectStore } from "fake-indexeddb"
import { describe, expect, test } from "vitest"
import { indexedDbOutboxStore, type Claim, type CopyClaim } from "../src/index.ts"
import { checkStore, memoryOutboxStore } from "../src/testing.ts"
import { page } from "./world.ts"

const claim: Claim = { place: page, key: "k", maker: "m", pass: 0 }
const sized = (id: string, size: number) => ({ id, sealed: new Uint8Array(size) })

describe.each([
  ["memory", (maxBytes?: number) => memoryOutboxStore(maxBytes ? { maxBytes } : {})],
  [
    "IndexedDB",
    (maxBytes?: number) =>
      indexedDbOutboxStore({
        factory: new IDBFactory(),
        ...(maxBytes ? { maxBytes } : {}),
      }),
  ],
])("the store in %s", (_, made) => {
  test("does what a store must", async () => {
    await checkStore(made())
  })

  test("is full, takes nothing of it, and has room again", async () => {
    const store = made(10)
    expect(await store.put(claim, [sized("a", 6)])).toBe("done")
    expect(await store.put(claim, [sized("b", 1), sized("c", 4)])).toBe("full")
    expect((await store.read(page, "k")).kept).toHaveLength(1)
    expect(await store.put(claim, [sized("a", 6), sized("b", 4)])).toBe("done")
    await store.settle(claim, {
      arrived: [{ id: "a" }, { id: "a" }],
      dropped: [],
      refused: [],
    })
    expect(await store.put(claim, [sized("c", 7)])).toBe("full")
    expect(await store.put(claim, [sized("c", 6)])).toBe("done")
    await store.forget("ana")
    expect(await store.put({ ...claim, pass: 1 }, [sized("d", 10)])).toBe("done")
  })

  test("drops the copy that was looked at longest ago when it needs room", async () => {
    const store = made(20)
    const at = (stream: string) => ({ scope: "ana", stream })
    const claimOf = (stream: string): CopyClaim => ({
      place: at(stream),
      key: "k",
      pass: 0,
      number: 0,
    })
    const names = async () => (await store.copies()).map(({ stream }) => stream).sort()
    for (const name of ["one", "two", "three"]) {
      await store.begin(claimOf(name), sized(name, 6), false)
    }
    await store.look(at("one"), "k")
    expect((await store.keep(claimOf("three"), sized("more", 6))).answer).toBe("done")
    expect(await names()).toEqual(["one", "three"])
    expect(await store.keep(claimOf("two"), sized("late", 1))).toEqual({
      answer: "stale",
    })
    expect(await store.keep(claimOf("three"), sized("most", 21))).toEqual({
      answer: "full",
    })
    expect(await store.begin(claimOf("three"), sized("most", 21), true)).toEqual({
      answer: "full",
    })
    expect((await store.look(at("three"), "k")).pieces).toHaveLength(2)
    expect(await store.put(claim, [sized("a", 21)])).toBe("full")
    expect(await names()).toEqual(["one", "three"])
    expect(await store.put(claim, [sized("a", 8)])).toBe("done")
    expect(await names()).toEqual(["three"])
    await store.settle(claim, { arrived: [{ id: "a" }], dropped: [], refused: [] })
    expect(await store.put(claim, [sized("b", 20)])).toBe("done")
    expect(await names()).toEqual([])
    expect(await store.put(claim, [sized("c", 1)])).toBe("full")
  })
})

test("two windows and a restart share one database", async () => {
  const factory = new IDBFactory()
  const [one, other] = [
    indexedDbOutboxStore({ factory }),
    indexedDbOutboxStore({ factory }),
  ]
  await Promise.all([one.put(claim, [sized("a", 1)]), other.put(claim, [sized("b", 1)])])
  const found = await indexedDbOutboxStore({ factory }).read(page, "k")
  expect(found.kept.map(({ id }) => id).sort()).toEqual(["a", "b"])
})

test.each([
  ["memory", () => memoryOutboxStore({ maxBytes: 12 })],
  ["IndexedDB", () => indexedDbOutboxStore({ factory: new IDBFactory(), maxBytes: 12 })],
])("a new copy counts as looked at in %s", async (_, made) => {
  const store = made()
  for (const stream of ["one", "two"]) {
    const place = { scope: "ana", stream }
    const { pass, number } = await store.look(place, "k")
    await store.begin({ place, key: "k", pass, number }, sized(stream, 6), false)
    if (stream === "one") await store.look(place, "k")
  }
  await store.put(claim, [sized("a", 1)])
  expect((await store.copies()).map(({ stream }) => stream)).toEqual(["two"])
})

test("copies go when the disk itself is full", async () => {
  const store = indexedDbOutboxStore({ factory: new IDBFactory() })
  const copy = { place: { scope: "ana", stream: "old" }, key: "k", pass: 0, number: 0 }
  await store.begin(copy, sized("p", 5), false)
  const add = IDBObjectStore.prototype.add
  let isFull = true
  IDBObjectStore.prototype.add = function (...given) {
    if (isFull) throw new DOMException("no room", "QuotaExceededError")
    return add.apply(this, given)
  }
  try {
    const put = store.put(claim, [sized("a", 1)])
    await expect.poll(() => store.copies()).toEqual([])
    isFull = false
    expect(["done", "full"]).toContain(await put)
    expect(await store.put(claim, [sized("a", 1)])).toBe("done")
    isFull = true
    expect(await store.put(claim, [sized("b", 1)])).toBe("full")
  } finally {
    IDBObjectStore.prototype.add = add
  }
})

test("a full disk clears what arrived, and opens a copy still", async () => {
  const store = indexedDbOutboxStore({ factory: new IDBFactory() })
  for (const stream of ["other", "page"]) {
    const at = { place: { scope: "ana", stream }, key: "k", pass: 0, number: 0 }
    await store.begin(at, sized(stream, 5), false)
  }
  await store.put(claim, [sized("a", 1)])
  const { add, put } = IDBObjectStore.prototype
  const full = () => {
    throw new DOMException("no room", "QuotaExceededError")
  }
  try {
    IDBObjectStore.prototype.put = full
    expect((await store.look(page, "k")).pieces).toHaveLength(1)
    IDBObjectStore.prototype.put = put
    IDBObjectStore.prototype.add = full
    const arrived = [{ id: "a" }]
    expect(await store.settle(claim, { arrived, dropped: [], refused: [] })).toBe("done")
  } finally {
    Object.assign(IDBObjectStore.prototype, { add, put })
  }
  expect((await store.read(page, "k")).kept).toEqual([])
  expect(await store.copies()).toEqual([])
})

test("a write that breaks halfway leaves nothing", async () => {
  const store = indexedDbOutboxStore({ factory: new IDBFactory() })
  const broken = { id: "b", sealed: (() => {}) as unknown as Uint8Array }
  await expect(store.put(claim, [sized("a", 1), broken])).rejects.toThrow()
  expect((await store.read(page, "k")).kept).toEqual([])
  expect(await store.put(claim, [sized("a", 1)])).toBe("done")
})
