import type {
  Claim,
  Kept,
  OutboxStore,
  Place,
  Sealed,
  StoreAnswer,
} from "../application/ports.ts"
import { isSame, leftOf } from "./left.ts"

const CHANGES = "unsent"
const SCOPES = "scopes"
const SIZES = "sizes"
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

/**
 * Keeps changes in IndexedDB, which all windows of one origin share. Asks the browser to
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
} = {}): OutboxStore {
  const database = opener(factory, name)

  async function run<Result>(
    mode: IDBTransactionMode,
    work: (use: (table: string) => IDBObjectStore) => Promise<Result>,
  ): Promise<Result> {
    const open = await database()
    const tables = [CHANGES, SCOPES, SIZES]
    const transaction = open.transaction(tables, mode, { durability: "strict" })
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
  function claimed(
    claim: Claim,
    work: (changes: IDBObjectStore, sizes: IDBObjectStore) => Promise<StoreAnswer>,
  ): Promise<StoreAnswer> {
    return run("readwrite", async (use) => {
      const pass = await passOf(use(SCOPES), claim.place.scope)
      if (pass !== claim.pass) return "forgotten"
      return await work(use(CHANGES), use(SIZES))
    })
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
    take: (claim, from, ids) =>
      run("readwrite", async (use) => {
        const { scope, stream } = claim.place
        if ((await passOf(use(SCOPES), scope)) !== claim.pass) return false
        const changes = use(CHANGES)
        const rows: Row[] = await answer(
          changes.index(BY_PLACE).getAll([scope, stream, claim.key]),
        )
        const theirs = rows.filter(({ maker }) => maker === from)
        if (
          !isSame(
            ids,
            theirs.map(({ id }) => id),
          )
        )
          return false
        for (const row of theirs)
          await answer(changes.put({ ...row, maker: claim.maker }))
        return true
      }),
    put: (claim, news) =>
      claimed(claim, async (changes, sizes) => {
        const { place, key, maker, holds } = claim
        if (holds !== undefined && (await rowOf(changes, holds))?.maker !== maker) {
          return "taken"
        }
        const { scope, stream } = place
        const rows: Row[] = []
        for (const change of news) {
          if ((await rowOf(changes, change.id)) !== undefined) continue
          rows.push({ ...change, scope, stream, key, maker })
        }
        const size = (await sizeOf(sizes)) + bytesOf(rows)
        if (size > maxBytes) return "full"
        for (const row of rows) await answer(changes.add(row))
        await answer(sizes.put(size, CHANGES))
        return "done"
      }).catch((error: unknown) => {
        if ((error as Partial<Error> | null)?.name === "QuotaExceededError") return "full"
        throw error
      }),
    settle: (claim, clear, mark) =>
      claimed(claim, async (changes, sizes) => {
        const gone: Row[] = []
        for (const id of clear) {
          const row = await rowOf(changes, id)
          if (row?.order === undefined) continue
          await answer(changes.delete(row.order))
          gone.push(row)
        }
        for (const { id, reason } of mark) {
          const row = await rowOf(changes, id)
          if (row !== undefined) await answer(changes.put({ ...row, reason }))
        }
        await answer(sizes.put((await sizeOf(sizes)) - bytesOf(gone), CHANGES))
        return "done"
      }),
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
        const size = (await sizeOf(use(SIZES))) - bytesOf(rows)
        await answer(use(SIZES).put(size, CHANGES))
        const pass = await passOf(use(SCOPES), scope)
        await answer(use(SCOPES).put(pass + 1, scope))
      }),
  }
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

async function passOf(scopes: IDBObjectStore, scope: string): Promise<number> {
  return ((await answer(scopes.get(scope))) as number | undefined) ?? 0
}

async function sizeOf(sizes: IDBObjectStore): Promise<number> {
  return ((await answer(sizes.get(CHANGES))) as number | undefined) ?? 0
}

function bytesOf(rows: readonly Row[]): number {
  return rows.reduce((sum, { sealed }) => sum + sealed.length, 0)
}

function kept({ id, maker, sealed, reason }: Row): Kept {
  return reason === undefined ? { id, maker, sealed } : { id, maker, sealed, reason }
}
