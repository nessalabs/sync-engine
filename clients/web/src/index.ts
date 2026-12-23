/**
 * Keeps what somebody did in a window on that computer's disk until the service has it,
 * and a sealed copy of what they had open, to show without a connection.
 * Bytes only: what they mean, how they are sent and how they are sealed is the host's.
 */
export type { Answered } from "./model/copy.ts"
export type { Aside, Batch, Change, Trouble } from "./model/queue.ts"
export type {
  Claim,
  CopyAnswer,
  CopyAt,
  CopyClaim,
  CopyStore,
  Kept,
  Left,
  Lock,
  Makers,
  OnDisk,
  OutboxStore,
  Place,
  Sealed,
  Settled,
  StoreAnswer,
  TakeAnswer,
} from "./application/ports.ts"
export {
  copies,
  GATHER_MS,
  MOST_PIECES,
  type Copies,
  type CopiesParts,
  type Copy,
  type CopyView,
  type Merge,
  type Shown,
} from "./application/copy.ts"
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
