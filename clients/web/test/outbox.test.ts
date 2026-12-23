import { expect, test } from "vitest"
import { indexedDbOutboxStore, outboxes, webLockMakers } from "../src/index.ts"
import { memoryOutboxStore } from "../src/testing.ts"
import { IDBFactory } from "fake-indexeddb"
import { bytes, Computer, lock, page, settle, text, texts, type Break } from "./world.ts"

async function unlocked(computer: Computer, breaks?: ReadonlyMap<number, Break>) {
  const window = await computer.window(breaks)
  await window.box.unlock(lock())
  return window
}

const onDisk = async ({ store }: Computer) => (await store.read(page, "k")).kept

test("a change goes to disk before it goes out", async () => {
  const computer = new Computer()
  const { box } = await unlocked(computer)
  box.add(bytes("one"))
  expect(box.next(100)).toBeUndefined()
  expect(box.view()).toMatchObject({ isKept: false, trouble: undefined })
  await settle()
  expect(box.view().isKept).toBe(true)
  const batch = box.next(100)!
  expect(texts(batch.changes)).toEqual(["one"])
  expect(await onDisk(computer)).toHaveLength(1)
  box.answered(batch)
  await settle()
  expect(await onDisk(computer)).toEqual([])
})

test("nothing readable is on disk", async () => {
  const computer = new Computer()
  const { box } = await unlocked(computer)
  box.add(bytes("secret"))
  await settle()
  const [kept] = await onDisk(computer)
  expect(text(kept!.sealed)).not.toContain("secret")
})

test("one batch is out, up to the size asked for and at least one change", async () => {
  const { box } = await unlocked(new Computer())
  for (const word of ["1234", "56", "789"]) box.add(bytes(word))
  await settle()
  const first = box.next(6)!
  expect(texts(first.changes)).toEqual(["1234", "56"])
  expect(box.next(6)).toBeUndefined()
  box.unanswered(first)
  const alone = box.next(0)!
  expect(texts(alone.changes)).toEqual(["1234"])
  expect(alone.changes[0]!.id).toBe(first.changes[0]!.id)
  box.answered(first)
  expect(texts(box.view().unsent)).toEqual(["1234", "56", "789"])
  box.answered(alone)
  expect(texts(box.next(100)!.changes)).toEqual(["56", "789"])
})

test("what is typed while a write runs goes together in the next one", async () => {
  const window = await unlocked(new Computer())
  const before = window.calls
  for (const word of ["1", "2", "3", "4"]) window.box.add(bytes(word))
  await settle()
  expect(window.calls - before).toBe(2)
  expect(window.box.view().isKept).toBe(true)
})

test("without a key changes go out from memory, and are written once there is one", async () => {
  const computer = new Computer()
  const { box } = await computer.window()
  box.add(bytes("one"))
  await settle()
  expect(box.view()).toMatchObject({ isKept: false, trouble: "locked" })
  const batch = box.next(100)!
  expect(batch.changes).toHaveLength(1)
  await box.unlock(lock())
  await settle()
  expect(await onDisk(computer)).toHaveLength(1)
  expect(box.view()).toMatchObject({ isKept: true, trouble: undefined, isSending: true })
  await expect(box.unlock(lock("other"))).rejects.toThrow()
})

test.each<Break>(["fail", "full"])(
  "a disk that says %s doesn't stop sending",
  async (how) => {
    const computer = new Computer()
    const window = await unlocked(computer, new Map([[2, how]]))
    const { box } = window
    box.add(bytes("one"))
    await settle()
    expect(box.view()).toMatchObject({
      isKept: false,
      trouble: how === "fail" ? "failed" : "full",
    })
    expect(texts(box.next(100)!.changes)).toEqual(["one"])
    window.tick()
    await settle()
    expect(box.view()).toMatchObject({ isKept: true, trouble: undefined })
    expect(await onDisk(computer)).toHaveLength(1)
  },
)

test("a disk that failed gets all it lacks at once, in order", async () => {
  const computer = new Computer()
  const { box } = await unlocked(computer, new Map([[2, "fail"]]))
  box.add(bytes("one"))
  await settle()
  box.add(bytes("two"))
  await settle()
  const ids = box.view().unsent.map(({ id }) => id)
  expect((await onDisk(computer)).map(({ id }) => id)).toEqual(ids)
})

test("an outbox that is too large keeps clearing, and writes again when there is room", async () => {
  const computer = new Computer()
  const box = await outboxes({
    store: computer.store,
    makers: computer.makers,
    maxBytes: 5,
    after: () => () => {},
  }).open(page)
  await box.unlock(lock())
  box.add(bytes("1234"))
  await settle()
  box.add(bytes("5678"))
  await settle()
  expect(box.view()).toMatchObject({ trouble: "full", isKept: false })
  const batch = box.next(4)!
  box.answered(batch)
  await settle()
  expect(box.view()).toMatchObject({ trouble: undefined, isKept: true })
  expect(await onDisk(computer)).toHaveLength(1)
})

test("a refused change is kept with its reason until the person saw it", async () => {
  const computer = new Computer()
  const first = await unlocked(computer)
  for (const word of ["bad", "later"]) first.box.add(bytes(word))
  await settle()
  first.box.refused(first.box.next(0)!, "large", { andLater: true })
  expect(first.box.next(100)).toBeUndefined()
  await settle()
  first.kill()
  const { box } = await computer.window()
  expect(await box.unlock(lock())).toEqual({ unsent: 0, aside: 2, unreadable: 0 })
  const { aside } = box.view()
  expect(aside.map(({ reason }) => reason)).toEqual(["large", "large"])
  expect(texts(aside)).toEqual(["bad", "later"])
  box.dropAside(aside.map(({ id }) => id))
  await settle()
  expect(await onDisk(computer)).toEqual([])
})

test("a refusal that isn't on disk yet isn't kept", async () => {
  const computer = new Computer()
  const window = await unlocked(
    computer,
    new Map([
      [3, "fail"],
      [4, "fail"],
    ]),
  )
  const { box } = window
  box.add(bytes("bad"))
  await settle()
  box.refused(box.next(0)!, "large")
  expect(box.view().isKept).toBe(false)
  await settle()
  expect(box.view()).toMatchObject({ isKept: false, trouble: "failed" })
  window.tick()
  await settle()
  expect(box.view()).toMatchObject({ isKept: false, trouble: "failed" })
  window.tick()
  await settle()
  expect(box.view()).toMatchObject({ isKept: true, trouble: undefined })
  expect((await onDisk(computer)).map(({ reason }) => reason)).toEqual(["large"])
})

test("one change that never opens doesn't hold back the others, and a lock that fails takes none", async () => {
  const computer = new Computer()
  const dead = await unlocked(computer)
  for (const word of ["broken", "fine"]) dead.box.add(bytes(word))
  await settle()
  dead.kill()
  const opens = lock()
  const { box } = await computer.window()
  const away = { ...opens, open: () => Promise.reject(new Error("no key")) }
  await expect(box.unlock(away)).rejects.toThrow("no key")
  expect((await onDisk(computer)).every(({ maker }) => maker === dead.maker)).toBe(true)
  const open = async (...sealed: Parameters<typeof opens.open>) => {
    const plain = await opens.open(...sealed)
    return plain && text(plain) === "broken" ? undefined : plain
  }
  expect(await box.unlock({ ...opens, open })).toEqual({
    unsent: 1,
    aside: 0,
    unreadable: 1,
  })
  expect(texts(box.view().unsent)).toEqual(["fine"])
  expect(await box.close()).toBe(true)
  const later = await unlocked(computer)
  expect(texts(later.box.view().unsent)).toEqual(["broken", "fine"])
})

test("a refusal takes nothing else along unless told to", async () => {
  const { box } = await unlocked(new Computer())
  for (const word of ["bad", "good"]) box.add(bytes(word))
  await settle()
  box.refused(box.next(0)!, "large")
  expect(texts(box.next(100)!.changes)).toEqual(["good"])
})

test("giving up sets everything aside, with a batch out or a write on its way", async () => {
  const computer = new Computer()
  const window = await unlocked(computer, new Map([[3, "slow"]]))
  const { box } = window
  box.add(bytes("one"))
  await settle()
  const batch = box.next(100)!
  box.add(bytes("two"))
  box.giveUp("deleted")
  expect(box.view()).toMatchObject({ unsent: [], isSending: false })
  box.answered(batch)
  await settle()
  window.goOn()
  await settle()
  expect(texts(box.view().aside)).toEqual(["one", "two"])
  expect((await onDisk(computer)).map(({ reason }) => reason)).toEqual([
    "deleted",
    "deleted",
  ])
  box.add(bytes("three"))
  await settle()
  expect(texts(box.next(100)!.changes)).toEqual(["three"])
})

test("an unlock that fails halfway can be done again, but not past a forgetting", async () => {
  const computer = new Computer()
  const dead = await unlocked(computer)
  dead.box.add(bytes("dead"))
  await settle()
  dead.kill()
  for (const isForgotten of [false, true]) {
    const { box } = await computer.window(new Map([[1, "fail"]]))
    box.add(bytes("typed"))
    await expect(box.unlock(lock())).rejects.toThrow()
    if (isForgotten) await computer.store.forget("ana")
    expect(await box.unlock(lock())).toMatchObject({ unsent: isForgotten ? 0 : 1 })
    await settle()
    expect(texts(box.view().unsent)).toEqual(isForgotten ? [] : ["dead", "typed"])
    expect(box.view().isForgotten).toBe(isForgotten)
    if (!isForgotten) expect(await onDisk(computer)).toHaveLength(2)
  }
})

test("an outbox can leave the rest to another one", async () => {
  const computer = new Computer()
  const dead = await unlocked(computer)
  dead.box.add(bytes("dead"))
  await settle()
  dead.kill()
  const editor = await computer.window()
  const taken = await editor.box.unlock(lock(), { takeOver: false })
  expect(taken).toEqual({ unsent: 0, aside: 0, unreadable: 0 })
  editor.box.add(bytes("new"))
  await settle()
  expect(texts(editor.box.next(100)!.changes)).toEqual(["new"])
  const { box } = await unlocked(computer)
  expect(texts(box.view().unsent)).toEqual(["dead"])
  await computer.store.forget("ana")
  await editor.box.takeOver()
  editor.box.add(bytes("late"))
  await settle()
  expect(editor.box.view().isForgotten).toBe(true)
})

test("what a dead window left goes before new changes, and a living window keeps its own", async () => {
  const computer = new Computer()
  const [dead, alive] = [await unlocked(computer), await unlocked(computer)]
  dead.box.add(bytes("dead"))
  alive.box.add(bytes("alive"))
  await settle()
  dead.kill()
  const { box } = await computer.window()
  box.add(bytes("new"))
  expect(await box.unlock(lock())).toEqual({ unsent: 1, aside: 0, unreadable: 0 })
  await settle()
  expect(texts(box.next(100)!.changes)).toEqual(["dead", "new"])
  expect(texts(alive.box.view().unsent)).toEqual(["alive"])
  expect(await alive.box.takeOver()).toEqual({ unsent: 0, aside: 0, unreadable: 0 })
})

test("only one of two windows takes over", async () => {
  const computer = new Computer()
  const dead = await unlocked(computer)
  dead.box.add(bytes("dead"))
  await settle()
  dead.kill()
  const [one, other] = [await computer.window(), await computer.window()]
  const taken = await Promise.all([one.box.unlock(lock()), other.box.unlock(lock())])
  expect(taken.reduce((sum, { unsent }) => sum + unsent, 0)).toBe(1)
})

test("a dead window's last write doesn't land once its other changes were taken", async () => {
  const computer = new Computer()
  const dead = await unlocked(computer, new Map([[3, "slow"]]))
  dead.landsLate = true
  for (const word of ["one", "two"]) {
    dead.box.add(bytes(word))
    await settle()
  }
  dead.kill()
  const { box } = await unlocked(computer)
  dead.goOn()
  await settle()
  expect(texts(box.view().unsent)).toEqual(["one"])
  expect(await onDisk(computer)).toHaveLength(1)
})

test("a dead window's last write that lands during a takeover is taken too", async () => {
  const computer = new Computer()
  const dead = await unlocked(computer, new Map([[3, "slow"]]))
  dead.landsLate = true
  for (const word of ["one", "two"]) {
    dead.box.add(bytes(word))
    await settle()
  }
  dead.kill()
  const { box } = await computer.window()
  const opens = lock()
  const taken = await box.unlock({
    ...opens,
    open: async (...sealed) => {
      dead.goOn()
      await settle()
      return await opens.open(...sealed)
    },
  })
  expect(taken).toEqual({ unsent: 2, aside: 0, unreadable: 0 })
  expect(texts(box.view().unsent)).toEqual(["one", "two"])
})

test("windows that can't see each other both send, and both finish", async () => {
  const computer = new Computer()
  const blind = {
    here: async () => () => {},
    gone: async (all: readonly string[]) => all,
  }
  const parts = { store: computer.store, makers: blind }
  const one = await outboxes(parts).open(page)
  await one.unlock(lock())
  one.add(bytes("one"))
  await settle()
  const other = await outboxes(parts).open(page)
  await other.unlock(lock())
  one.add(bytes("two"))
  await settle()
  expect(texts(one.view().unsent)).toEqual(["one", "two"])
  expect(one.view().isKept).toBe(true)
  expect(texts(other.view().unsent)).toEqual(["one"])
  await one.takeOver()
  await settle()
  expect(texts(one.view().unsent)).toEqual(["one", "two"])
  for (const box of [one, other]) {
    for (let batch = box.next(99); batch; batch = box.next(99)) {
      box.answered(batch)
      await settle()
    }
  }
  expect(await onDisk(computer)).toEqual([])
})

test("what comes later from a window that wasn't gone goes after what was taken from it", async () => {
  const computer = new Computer(memoryOutboxStore(), true)
  const first = await unlocked(computer)
  first.box.add(bytes("A"))
  await settle()
  const second = await computer.window()
  second.box.add(bytes("own"))
  await second.box.unlock(lock())
  first.box.add(bytes("B"))
  await settle()
  await second.box.takeOver()
  expect(texts(second.box.view().unsent)).toEqual(["A", "B", "own"])
  second.box.answered(second.box.next(1)!)
  first.box.add(bytes("C"))
  await settle()
  await second.box.takeOver()
  const again = texts(second.box.view().unsent).filter((word) => word !== "A")
  expect(again).toEqual(["B", "C", "own"])
})

test("an outbox has one key, also when two are given at once", async () => {
  const computer = new Computer()
  const { box } = await computer.window()
  box.add(bytes("one"))
  const both = await Promise.allSettled([box.unlock(lock()), box.unlock(lock("other"))])
  expect(both.map(({ status }) => status)).toEqual(["fulfilled", "rejected"])
  box.add(bytes("two"))
  await settle()
  expect(await onDisk(computer)).toHaveLength(2)
  await expect(box.unlock(lock())).resolves.toMatchObject({ unsent: 0 })
})

test("another key's changes stay, and so do those that don't open", async () => {
  const computer = new Computer()
  const dead = await unlocked(computer)
  dead.box.add(bytes("dead"))
  await settle()
  dead.kill()
  const other = await computer.window()
  expect(await other.box.unlock(lock("other"))).toMatchObject({
    unsent: 0,
    unreadable: 0,
  })
  const broken = await computer.window()
  const opens = { ...lock(), open: async () => undefined }
  expect(await broken.box.unlock(opens)).toEqual({ unsent: 0, aside: 0, unreadable: 1 })
  const right = await computer.window()
  expect(await right.box.unlock(lock())).toMatchObject({ unsent: 1 })
})

test("says what is left, for changes nobody holds", async () => {
  const computer = new Computer()
  const window = await unlocked(computer)
  const all = outboxes({ store: computer.store, makers: computer.makers })
  window.box.add(bytes("one"))
  await settle()
  expect(await all.left()).toEqual([])
  expect(await window.box.close()).toBe(true)
  expect(await all.left()).toMatchObject([{ ...page, key: "k", unsent: 1, aside: 0 }])
})

test("closing waits for the disk, tries once more, and says when it didn't work", async () => {
  for (const [breaks, isKept] of [
    [new Map<number, Break>(), true],
    [new Map<number, Break>([[2, "fail"]]), true],
    [
      new Map<number, Break>([
        [2, "fail"],
        [3, "fail"],
      ]),
      false,
    ],
  ] as const) {
    const { box } = await unlocked(new Computer(), breaks)
    box.add(bytes("one"))
    expect(await box.close()).toBe(isKept)
    expect(box.add(bytes("two"))).toBeUndefined()
    expect(box.next(100)).toBeUndefined()
    await expect(box.takeOver()).rejects.toThrow()
  }
})

test("forgetting ends open outboxes, and a late write brings nothing back", async () => {
  const computer = new Computer()
  const window = await unlocked(computer, new Map([[2, "slow"]]))
  window.box.add(bytes("one"))
  await settle()
  await computer.store.forget("ana")
  window.goOn()
  await settle()
  expect(window.box.view()).toMatchObject({ unsent: [], isForgotten: true })
  expect(window.box.add(bytes("two"))).toBeUndefined()
  expect(window.box.next(100)).toBeUndefined()
  expect(await onDisk(computer)).toEqual([])
  const again = await unlocked(computer)
  again.box.add(bytes("new"))
  await settle()
  expect(await onDisk(computer)).toHaveLength(1)
})

test("a listener that fails stops nothing", async () => {
  const { box, errors } = await unlocked(new Computer())
  let told = 0
  box.onChange(() => {
    throw new Error("the host's")
  })
  const stop = box.onChange(() => (told += 1))
  box.add(bytes("one"))
  await settle()
  expect(box.view().isKept).toBe(true)
  expect([told, errors.length]).toEqual([2, 2])
  stop()
  box.answered(box.next(100)!)
  expect(told).toBe(2)
})

test("works over IndexedDB, with and without Web Locks", async () => {
  const held = new Map<string, () => void>()
  const locks = {
    request: async (name: string, work: () => Promise<void>) => {
      held.set(name, () => held.delete(name))
      await work()
      held.delete(name)
    },
    query: async () => ({ held: [...held.keys()].map((name) => ({ name })) }),
  } as unknown as LockManager
  for (const makers of [webLockMakers(locks), webLockMakers(undefined)]) {
    const all = outboxes({
      store: indexedDbOutboxStore({ factory: new IDBFactory() }),
      makers,
    })
    const box = await all.open(page)
    await box.unlock(lock())
    box.add(bytes("one"))
    expect(await box.close()).toBe(true)
    await settle()
    const next = await all.open(page)
    expect(await next.unlock(lock())).toMatchObject({ unsent: 1 })
    expect(texts(next.next(100)!.changes)).toEqual(["one"])
  }
})

test("what was answered or refused while a write found the disk changed is settled still", async () => {
  const computer = new Computer(memoryOutboxStore(), true)
  const window = await unlocked(computer, new Map([[4, "slow"]]))
  for (const word of ["one", "two", "three"]) window.box.add(bytes(word))
  await settle()
  const other = await unlocked(computer)
  other.kill()
  window.box.add(bytes("four"))
  await settle()
  window.box.answered(window.box.next(1)!)
  window.box.refused(window.box.next(1)!, "large")
  window.goOn()
  await settle()
  expect(window.box.view().isKept).toBe(true)
  const found = (await onDisk(computer)).map(({ sealed, reason }) => [
    sealed.length,
    reason,
  ])
  expect(found).toEqual([
    [3, "large"],
    [5, undefined],
    [4, undefined],
  ])
})
