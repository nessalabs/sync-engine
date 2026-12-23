/**
 * Keeps what somebody did in a window on that computer's disk until the service has it.
 * Bytes only: what they mean, how they are sent and how they are sealed is the host's.
 */
export type { Aside, Batch, Change, Trouble } from "./model/queue.ts"
export type {
  Claim,
  Kept,
  Left,
  Lock,
  Makers,
  OutboxStore,
  Place,
  Sealed,
  StoreAnswer,
  TakeAnswer,
} from "./application/ports.ts"
export {
  FIRST_RETRY_MS,
  LONGEST_RETRY_MS,
  outboxes,
  type Outbox,
  type Outboxes,
  type OutboxParts,
  type OutboxView,
  type TakenOver,
} from "./application/outbox.ts"
export {
  DATABASE,
  indexedDbOutboxStore,
  MOST_BYTES,
} from "./infrastructure/indexed-db.ts"
export { webLockMakers } from "./infrastructure/web-locks.ts"
