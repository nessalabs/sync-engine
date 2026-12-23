import type { Makers } from "../application/ports.ts"

const PREFIX = "nessa-sync.maker:"

/**
 * Makers by Web Locks, which the browser lets go when a window ends, also when it was
 * killed. Where there are none (a page that didn't come over HTTPS) every other maker
 * counts as gone. A change can then be sent by two windows, each in order.
 */
export function webLockMakers(
  locks: LockManager | undefined = globalThis.navigator?.locks,
): Makers {
  if (locks === undefined) {
    return { here: async () => () => {}, gone: async (makers) => makers }
  }
  return {
    here: (maker) =>
      new Promise((resolve, reject) => {
        const held = locks.request(
          PREFIX + maker,
          () => new Promise<void>((letGo) => resolve(letGo)),
        )
        held.catch(reject)
      }),
    async gone(makers) {
      if (makers.length === 0) return []
      const { held = [] } = await locks.query()
      const here = new Set(held.map(({ name }) => name))
      return makers.filter((maker) => !here.has(PREFIX + maker))
    },
  }
}
