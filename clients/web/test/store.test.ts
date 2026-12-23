import { IDBFactory } from "fake-indexeddb"
import { describe, expect, test } from "vitest"
import { indexedDbOutboxStore, type Claim } from "../src/index.ts"
import { checkStore, memoryOutboxStore } from "../src/testing.ts"
import { page } from "./world.ts"

const claim: Claim = { place: page, key: "k", maker: "m", pass: 0, holds: undefined }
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
    await store.settle(claim, ["a", "a"], [])
    expect(await store.put(claim, [sized("c", 7)])).toBe("full")
    expect(await store.put(claim, [sized("c", 6)])).toBe("done")
    await store.forget("ana")
    expect(await store.put({ ...claim, pass: 1 }, [sized("d", 10)])).toBe("done")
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

test("a write that breaks halfway leaves nothing", async () => {
  const store = indexedDbOutboxStore({ factory: new IDBFactory() })
  const broken = { id: "b", sealed: (() => {}) as unknown as Uint8Array }
  await expect(store.put(claim, [sized("a", 1), broken])).rejects.toThrow()
  expect((await store.read(page, "k")).kept).toEqual([])
  expect(await store.put(claim, [sized("a", 1)])).toBe("done")
})
