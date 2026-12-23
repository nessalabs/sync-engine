import { expect, test } from "vitest"
import { awayCopy, heard, lookedAt } from "../src/model/copy.ts"
import {
  added,
  answered,
  diskStep,
  handedOut,
  lockedQueue,
  notWritten,
  unlocked,
  written,
} from "../src/model/queue.ts"

const change = (id: string) => ({ id, bytes: new Uint8Array(1) })

test("which copy a change was for is forgotten once no disk step needs it", () => {
  const queue = notWritten(added(unlocked(lockedQueue), change("a")), "failed")
  const [out, batch] = handedOut(queue, 9)
  const late = answered(out, batch!, 7)
  expect(late.copies.get("a")).toBe(7)
  expect(notWritten(late, "failed").copies.size).toBe(0)

  const landed = written(late, { do: "put", changes: [change("a")] })
  const step = diskStep(landed)!
  expect(step).toMatchObject({ do: "settle", arrived: [{ id: "a", copy: 7 }] })
  expect(written(landed, step).copies.size).toBe(0)
})

test("a very large batch is heard at once", () => {
  const pieces = Array.from({ length: 1_000_000 }, () => new Uint8Array(1))
  const copy = heard(lookedAt({ number: 0, pieces: 0, startsOver: false }), pieces)
  expect(copy.owed).toHaveLength(pieces.length)
  expect(heard(awayCopy, pieces)).toBe(awayCopy)
})
