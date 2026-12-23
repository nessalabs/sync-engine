import type {
  Claim,
  CopyAnswer,
  CopyClaim,
  CopyStore,
  Kept,
  OutboxStore,
  Place,
  Sealed,
  StoreAnswer,
  TakeAnswer,
} from "../application/ports.ts"
import { isSame, leftOf } from "./left.ts"

const CHANGES = "unsent"
const SCOPES = "scopes"
const SIZES = "sizes"
const TAKEN = "taken"
const COPIES = "copies"
const PIECES = "pieces"
const TABLES = [CHANGES, SCOPES, SIZES, TAKEN, COPIES, PIECES]
const BY_ID = "id"
const BY_PLACE = "place"
const BY_SCOPE = "scope"

export const DATABASE = "nessa.sync"
export const MOST_BYTES = 256 * 1024 * 1024

interface Row extends Sealed, Place {
  readonly key: string
  readonly maker: string
  /** The order they were put in, given by the database. */
  readonly order?: number
}

interface PieceRow extends Sealed, Place {
  readonly key: string
  readonly order?: number
}

/** Stays when the copy is dropped, so that its number is never given out again. */
interface CopyRow extends Place {
  readonly key: string
  readonly number: number
  readonly isThere: boolean
  /** Of all its pieces. */
  readonly bytes: number
  /** When it was last looked at. */
  readonly used: number
}

type Use = (table: string) => IDBObjectStore

/**
 * Keeps changes and copies in IndexedDB, which all windows of one origin share. Asks the browser to
 * put every write on the disk itself before it answers.
 */
export function indexedDbOutboxStore({
  name = DATABASE,
  maxBytes = MOST_BYTES,
  factory = globalThis.indexedDB,
}: {
  readonly name?: string
  /** The most bytes of all scopes together. */
  readonly maxBytes?: number
  readonly factory?: IDBFactory
} = {}): OutboxStore & CopyStore {
  const database = opener(factory, name)

  async function run<Result>(
    mode: IDBTransactionMode,
    work: (use: Use) => Promise<Result>,
  ): Promise<Result> {
    const open = await database()
    const transaction = open.transaction(TABLES, mode, { durability: "strict" })
    const done = new Promise<void>((resolve, reject) => {
      const fail = () => reject(transaction.error ?? new Error("the disk refused"))
      transaction.oncomplete = () => resolve()
      transaction.onabort = fail
      transaction.onerror = fail
    })
    done.catch(() => undefined)
    try {
      const result = await work((table) => transaction.objectStore(table))
      await done
      return result
    } catch (error) {
      try {
        transaction.abort()
      } catch {
        // It was over already.
      }
      throw error
    }
  }

  /** Does `work` unless the scope was forgotten since the claim. */
  function claimed<Answer>(
    claim: Claim,
    work: (use: Use) => Promise<Answer>,
  ): Promise<Answer | "forgotten"> {
    return run("readwrite", async (use) => {
      const pass = await passOf(use(SCOPES), claim.place.scope)
      return pass === claim.pass ? await work(use) : "forgotten"
    })
  }

  /** Also the disk itself can be full, whatever `maxBytes` says. Then copies go as well. */
  async function withRoom<Answer>(
    full: Answer,
    work: () => Promise<Answer>,
    own?: CopyClaim,
  ): Promise<Answer> {
    for (;;) {
      try {
        return await work()
      } catch (error) {
        if (!isFull(error)) throw error
        if (!(await run("readwrite", (use) => dropOldest(use, own)))) return full
      }
    }
  }

  /** Counts what is added. Drops copies when there is room for it only then. */
  async function counted(use: Use, bytes: number, own?: CopyClaim): Promise<boolean> {
    const size = (await sizeOf(use(SIZES))) + bytes
    if (bytes > 0 && size > maxBytes) {
      const others = await otherCopies(use, own)
      const most = others.reduce((sum, copy) => sum + copy.bytes, 0)
      if (size - most > maxBytes) return false
      for (let over = size - maxBytes; over > 0;) {
        const oldest = others.shift()!
        await clear(use, oldest)
        over -= oldest.bytes
      }
    }
    await answer(use(SIZES).put((await sizeOf(use(SIZES))) + bytes, CHANGES))
    return true
  }

  function add(
    claim: CopyClaim,
    piece: Sealed,
    instead: readonly string[] | "over",
    mayBegin: boolean,
  ): Promise<CopyAnswer> {
    const { place, key } = claim
    const { scope, stream } = place
    return withRoom<CopyAnswer>(
      { answer: "full" },
      () =>
        run("readwrite", async (use) => {
          const pass = await passOf(use(SCOPES), scope)
          const copy = await copyOf(use, place, key)
          const isCurrent = pass === claim.pass && copy.number === claim.number
          if (!isCurrent || !(copy.isThere || mayBegin)) return { answer: "stale" }
          const there = use(PIECES).index(BY_PLACE)
          const where = [scope, stream, key]
          const count = await answer(there.count(where))
          const old: PieceRow[] =
            instead.length > 0 ? await answer(there.getAll(where)) : []
          const gone = old.filter(({ id }) => instead === "over" || instead.includes(id))
          const more = piece.sealed.length - bytesOf(gone)
          if (!(await counted(use, more, claim))) return { answer: "full" }
          for (const { order } of gone) {
            if (order !== undefined) await answer(use(PIECES).delete(order))
          }
          await answer(use(PIECES).add({ ...sealed(piece), scope, stream, key }))
          const number = copy.number + (instead === "over" ? 1 : 0)
          const used = mayBegin ? await nextUse(use) : copy.used
          await write(use, {
            ...copy,
            number,
            isThere: true,
            bytes: copy.bytes + more,
            used,
          })
          return { answer: "done", number, pieces: count - gone.length + 1 }
        }),
      claim,
    )
  }

  return {
    pass: (scope) => run("readonly", (use) => passOf(use(SCOPES), scope)),
    read: ({ scope, stream }, key) =>
      run("readonly", async (use) => {
        const pass = await passOf(use(SCOPES), scope)
        const rows: Row[] = await answer(
          use(CHANGES).index(BY_PLACE).getAll([scope, stream, key]),
        )
        rows.sort((one, other) => (one.order ?? 0) - (other.order ?? 0))
        return { pass, kept: rows.map(kept) }
      }),
    take: (claim, from, found) =>
      claimed<TakeAnswer>(claim, async (use) => {
        const { scope, stream } = claim.place
        if (await isTaken(use(TAKEN), claim.maker)) return "taken"
        const changes = use(CHANGES)
        const rows: Row[] = await answer(
          changes.index(BY_PLACE).getAll([scope, stream, claim.key]),
        )
        const theirs = rows.filter(({ maker }) => from.includes(maker))
        if (!isSame(found, theirs)) return "changed"
        for (const row of theirs)
          await answer(changes.put({ ...row, maker: claim.maker }))
        for (const maker of from) await answer(use(TAKEN).put({ maker, scope }))
        return "done"
      }),
    put: (claim, news) =>
      withRoom<StoreAnswer>("full", () =>
        claimed<StoreAnswer>(claim, async (use) => {
          const { place, key, maker } = claim
          if (await isTaken(use(TAKEN), maker)) return "taken"
          const changes = use(CHANGES)
          const { scope, stream } = place
          const rows: Row[] = []
          for (const change of news) {
            if ((await rowOf(changes, change.id)) !== undefined) continue
            rows.push({ ...change, scope, stream, key, maker })
          }
          if (!(await counted(use, bytesOf(rows)))) return "full"
          for (const row of rows) await answer(changes.add(row))
          return "done"
        }),
      ),
    settle: (claim, { arrived, dropped, refused }) =>
      withRoom<StoreAnswer>("full", () =>
        claimed<StoreAnswer>(claim, async (use) => {
          const changes = use(CHANGES)
          const copy = await copyOf(use, claim.place, claim.key)
          let bytes = copy.bytes
          const gone = [...arrived, ...dropped.map((id) => ({ id, copy: -1 }))]
          for (const { id, copy: number = copy.number } of gone) {
            const row = await rowOf(changes, id)
            if (row?.order === undefined) continue
            await answer(changes.delete(row.order))
            const { scope, stream, key, sealed } = row
            if (copy.isThere && number === copy.number) {
              await answer(use(PIECES).add({ id, scope, stream, key, sealed }))
              bytes += sealed.length
            } else await counted(use, -sealed.length)
          }
          if (bytes > copy.bytes) await write(use, { ...copy, bytes })
          for (const { id, reason } of refused) {
            const row = await rowOf(changes, id)
            if (row !== undefined) await answer(changes.put({ ...row, reason }))
          }
          return "done"
        }),
      ),
    left: () =>
      run("readonly", async (use) =>
        leftOf((await answer(use(CHANGES).getAll())) as Row[]),
      ),
    forget: (scope) =>
      run("readwrite", async (use) => {
        const changes = use(CHANGES)
        const rows: Row[] = await answer(changes.index(BY_SCOPE).getAll(scope))
        for (const { order } of rows) {
          if (order !== undefined) await answer(changes.delete(order))
        }
        const taken = use(TAKEN)
        for (const maker of await answer(taken.index(BY_SCOPE).getAllKeys(scope)))
          await answer(taken.delete(maker))
        const copies: CopyRow[] = await answer(use(COPIES).index(BY_SCOPE).getAll(scope))
        for (const copy of copies) {
          await clear(use, copy)
          await answer(use(COPIES).delete([copy.scope, copy.stream, copy.key]))
        }
        await counted(use, -bytesOf(rows))
        const pass = await passOf(use(SCOPES), scope)
        await answer(use(SCOPES).put(pass + 1, scope))
      }),
    async look(place, key) {
      const found = (isCounted: boolean) =>
        run(isCounted ? "readwrite" : "readonly", async (use) => {
          const { scope, stream } = place
          const copy = await copyOf(use, place, key)
          if (copy.isThere && isCounted) {
            await write(use, { ...copy, used: await nextUse(use) })
          }
          const where = [scope, stream, key]
          const pieces: PieceRow[] = await answer(
            use(PIECES).index(BY_PLACE).getAll(where),
          )
          const rows: Row[] = await answer(use(CHANGES).index(BY_PLACE).getAll(where))
          rows.sort((one, other) => (one.order ?? 0) - (other.order ?? 0))
          return {
            pass: await passOf(use(SCOPES), scope),
            number: copy.number,
            pieces: copy.isThere ? pieces.map(sealed) : undefined,
            unsent: rows.filter(({ reason }) => reason === undefined).map(sealed),
          }
        })
      try {
        return await found(true)
      } catch (error) {
        // A full disk can still be read.
        if (!isFull(error)) throw error
        return await found(false)
      }
    },
    begin: (claim, whole, startsOver) =>
      add(claim, whole, startsOver ? "over" : [], true),
    keep: (claim, piece, instead = []) => add(claim, piece, instead, false),
    drop: (place, key) =>
      run("readwrite", async (use) => {
        await clear(use, await copyOf(use, place, key))
      }),
    copies: () =>
      run("readonly", async (use) => {
        const copies: CopyRow[] = await answer(use(COPIES).getAll())
        return copies
          .filter(({ isThere }) => isThere)
          .map(({ scope, stream, key }) => ({ scope, stream, key }))
      }),
  }
}

/** Whether the disk itself has no room. */
function isFull(error: unknown): boolean {
  return (error as Partial<Error> | null)?.name === "QuotaExceededError"
}

/** Opens the database once, and again after it was closed from outside. */
function opener(factory: IDBFactory, name: string): () => Promise<IDBDatabase> {
  let open: Promise<IDBDatabase> | undefined
  return () => {
    open ??= new Promise<IDBDatabase>((resolve, reject) => {
      const request = factory.open(name, 1)
      request.onupgradeneeded = () => {
        const { result } = request
        const changes = result.createObjectStore(CHANGES, {
          keyPath: "order",
          autoIncrement: true,
        })
        changes.createIndex(BY_ID, "id", { unique: true })
        changes.createIndex(BY_PLACE, ["scope", "stream", "key"])
        changes.createIndex(BY_SCOPE, "scope")
        result.createObjectStore(SCOPES)
        result.createObjectStore(SIZES)
        const taken = result.createObjectStore(TAKEN, { keyPath: "maker" })
        taken.createIndex(BY_SCOPE, "scope")
        const copies = result.createObjectStore(COPIES, {
          keyPath: ["scope", "stream", "key"],
        })
        copies.createIndex(BY_SCOPE, "scope")
        const pieces = result.createObjectStore(PIECES, {
          keyPath: "order",
          autoIncrement: true,
        })
        pieces.createIndex(BY_PLACE, ["scope", "stream", "key"])
      }
      request.onerror = () => reject(request.error)
      request.onsuccess = () => {
        const { result } = request
        const again = () => {
          open = undefined
        }
        result.onclose = again
        result.onversionchange = () => {
          again()
          result.close()
        }
        resolve(result)
      }
    }).catch((error: unknown) => {
      open = undefined
      throw error
    })
    return open
  }
}

function answer<Result>(request: IDBRequest<Result>): Promise<Result> {
  return new Promise((resolve, reject) => {
    request.onsuccess = () => resolve(request.result)
    request.onerror = () => reject(request.error)
  })
}

function rowOf(changes: IDBObjectStore, id: string): Promise<Row | undefined> {
  return answer(changes.index(BY_ID).get(id))
}

async function isTaken(taken: IDBObjectStore, maker: string): Promise<boolean> {
  return (await answer(taken.getKey(maker))) !== undefined
}

async function passOf(scopes: IDBObjectStore, scope: string): Promise<number> {
  return ((await answer(scopes.get(scope))) as number | undefined) ?? 0
}

async function sizeOf(sizes: IDBObjectStore): Promise<number> {
  return ((await answer(sizes.get(CHANGES))) as number | undefined) ?? 0
}

function bytesOf(rows: readonly Sealed[]): number {
  return rows.reduce((sum, { sealed }) => sum + sealed.length, 0)
}

function kept({ id, maker, sealed, reason }: Row): Kept {
  return reason === undefined ? { id, maker, sealed } : { id, maker, sealed, reason }
}

function sealed({ id, sealed }: Sealed): Sealed {
  return { id, sealed }
}

async function copyOf(use: Use, place: Place, key: string): Promise<CopyRow> {
  const { scope, stream } = place
  const none = { number: 0, isThere: false, bytes: 0, used: 0 }
  const found = await answer(use(COPIES).get([scope, stream, key]))
  return (found as CopyRow | undefined) ?? { scope, stream, key, ...none }
}

async function write(use: Use, copy: CopyRow): Promise<void> {
  await answer(use(COPIES).put(copy))
}

/** Counts how often copies were looked at, to know which was longest ago. */
async function nextUse(use: Use): Promise<number> {
  const uses = (((await answer(use(SIZES).get(COPIES))) as number | undefined) ?? 0) + 1
  await answer(use(SIZES).put(uses, COPIES))
  return uses
}

/** Deletes a copy and gives its place the next number. */
async function clear(use: Use, copy: CopyRow): Promise<void> {
  const { scope, stream, key } = copy
  const pieces = await answer(
    use(PIECES).index(BY_PLACE).getAllKeys([scope, stream, key]),
  )
  for (const order of pieces) await answer(use(PIECES).delete(order))
  await answer(use(SIZES).put((await sizeOf(use(SIZES))) - copy.bytes, CHANGES))
  await write(use, { ...copy, number: copy.number + 1, isThere: false, bytes: 0 })
}

/** The copies that may go, the one that was looked at longest ago first. */
async function otherCopies(use: Use, own?: CopyClaim): Promise<CopyRow[]> {
  const copies: CopyRow[] = await answer(use(COPIES).getAll())
  const isOwn = ({ scope, stream, key }: CopyRow) =>
    key === own?.key && scope === own.place.scope && stream === own.place.stream
  const others = copies.filter((copy) => copy.isThere && !isOwn(copy))
  return others.sort((one, other) => one.used - other.used)
}

/** False when there is none. */
async function dropOldest(use: Use, own?: CopyClaim): Promise<boolean> {
  const [oldest] = await otherCopies(use, own)
  if (oldest !== undefined) await clear(use, oldest)
  return oldest !== undefined
}
