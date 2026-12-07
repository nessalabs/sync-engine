# Implementation plan: verifiable vertical slices

The #49 [native reset recovery](design/catalogue-reset.md) now owns a finite
generation-bound candidate worklist through Enumerate/Reconcile/Finish. The
[native atomic collection boundary](design/catalogue-collection.md) composes with
v2 horizon admission and explicit same-scope recovery.

The #49 [source-retirement prerequisite](design/catalogue-retirement.md) separates
permanent source identity from manifest membership in the native catalogue. All
markers were initially served by this migration; explicit checked native
collection now removes serving membership while retaining permanent identities.

**Status: seven reference slices are implemented.**
The core, optional SQLite and loopback adapters, examples and seven verification
labs run in independent CI. The [parent tracker #1](https://github.com/nessalabs/sync-engine/issues/1)
records this milestone. The [ADR](adr/1-reusable-local-first-sync-engine.md)
and [product target contract](design/sync-engine.md) also cover later Nessa
integration; the reference adapters do not supply its pairing, permissions,
command execution or backup.

## Proposed next work

[Session transport #54](design/session-protocol.md) begins with a measured loopback
baseline, proposed state/ownership contract, bounded control codec and passive
binding lifecycle and current-policy authorizer prerequisite labs. Binding
metadata grants no authority; the authorizer delegates current host policy on
every admitted call. The [serialized record adapter](design/session-records.md)
now carries real scoped reads over host-authenticated streams, with direct and
raw-relayed TCP/SQLite fixture E2E checks and paired measurements. Production
channel security, catalogue/history/artifact routes and multiplexed
scheduling remain open. The strict E2E completion gate still refuses completion;
these narrower passing checks do not close #54. Opt-in bounded Open now combines
first hello/binding metadata while retaining every current-policy and head check;
its matched E2E measurements include the complete cold/warm/reconnect workload.
The opt-in [open-target first-page slice](design/session-open-page.md) now extends
the application port explicitly, rather than caching a binding head, with both
pre-read access checks, canonical validation and unchanged durable-apply ownership.
The [interruptible I/O prerequisite](design/session-io.md) now supplies unique split
owners and an independent close path. The opt-in [persistent follow adapter](design/session-follow.md)
now adds one bounded reader dispatcher and advisory wake slot while retaining
current per-operation authorization. Its real direct/opaque-relay TCP/SQLite lab
compares push with explicit polling and verifies lost-hint fallback, coalescing
and reopened-cache correctness. This one-scope slice does not close the remaining
secure-channel, route, multiplexing or outage qualification gaps.
The opt-in [dedicated secure Follow](design/session-secure-follow.md) uses a
separate pinned-TLS hint connection and existing authenticated record reads. It
uses an explicit finite wait lease and requires host-owned fallback and joining;
it does not close #54.
The opt-in [secure artifact manifest](design/session-artifact-manifest.md) now
reuses the verified serialized TLS record session for read-only metadata under
a separate current exact-artifact grant. Content transfer and product permissions
remain separate.

[SourceHead capability acceptance](design/source-head-acceptance.md) maps the
implemented #47 contract to native admission, durable record/catalogue publication,
and explicit version1 record/catalogue wire paths. Unknown reader requirements
stop before payload admission; writer-only requirements permit read-only clients.
Known optional masks remain zero. Legacy bare-head entry points remain separate;
hosts must explicitly select capability-aware APIs and fence old writers during
schema upgrades. The acceptance map records these boundaries and the independent
production transport work still tracked by #54.

[Live record delivery](design/live-record-delivery.md) offers one standing, bounded
page read from the durable cursor over a serialized authenticated channel.

[Capability follow prerequisite](design/capability-follow.md) now composes the
existing capability read codec and freshness owner on the sole follow connection;
[Live-policy qualification](design/live-freshness.md) now retains one scope owner
across replaceable channels and compares Never/Always/Within cached reads, with
actual interruption, retry, grouped hints and durable uncertainty contracts.

[Record freshness #52](design/freshness.md) now has an opt-in per-scope owner with
an injected clock, local-only Within reads, finite-pass coordination and one
jittered backoff deadline. Hosts explicitly connect wake scheduling; existing
transport loops and other resource families remain separate integration work.

## Outcome we are building toward

An app opens its saved data immediately. One device can disconnect while another
keeps receiving changes. The disconnected device later catches up from its own
saved progress, without downloading unchanged record payloads or reapplying
already saved facts as new changes.
The same core serves a transcript app and a task-board app whose payloads differ.

Reading a cached screen requires no remote record fetch. Small head checks,
notifications, authentication and connection maintenance still consume network.
Initial loading, uncached ranges and compatible recovery snapshots also transfer
data. Measure **record payload bytes separately from protocol bytes**. Zero new
records is not a claim of zero total network traffic.

## Milestones and stopping points

| Slice | Verified reference result | Command | Issue |
| --- | --- | --- | --- |
| 1. Bounded replication | Two receivers converge and reject invalid batches | `./scripts/verify-slice-1` | [#2](https://github.com/nessalabs/sync-engine/issues/2) |
| 2. Durable replicas | Separate process restart recovers transcript and checkpoint from SQLite | `python3 scripts/verify-slice-2.py` | [#3](https://github.com/nessalabs/sync-engine/issues/3) |
| 3. Loopback connection | Source server and two receiver processes recover dropped hints and faults | `python3 scripts/verify-slice-3.py` | [#4](https://github.com/nessalabs/sync-engine/issues/4) |
| 4. Two applications | Transcript and task-board browser views read local caches | `python3 scripts/verify-slice-4.py` | [#5](https://github.com/nessalabs/sync-engine/issues/5) |
| 5. Long history | Recent tail and older pages keep separate durable progress | `python3 scripts/verify-slice-5.py` | [#6](https://github.com/nessalabs/sync-engine/issues/6) |
| 6. Changing catalogue | A 600-entry list finishes finite passes and recovers interruptions | `python3 scripts/verify-slice-6.py` | [#7](https://github.com/nessalabs/sync-engine/issues/7) |
| 7. Networked catalogue | Two durable receivers complete bounded loopback passes and recover interrupted replies | `python3 scripts/verify-slice-7.py` | [#18](https://github.com/nessalabs/sync-engine/issues/18) |

**Milestone 1 ended after slice 4; slices 5–7 are also complete as reference
implementations.** Slice 7 carries catalogue passes over the development
loopback adapter. Pairing, remote command admission, encrypted relays, Nessa
adapters and backups remain separate integration work.

The separate [artifact contract](design/artifact-contract.md) and [bounded
transfer lab](design/artifact-transfer.md) follow these record/catalogue slices.
They establish a reference cache and loopback transfer, while Nessa file
authorization and backup remain product work.

```mermaid
flowchart LR
    S0["Repository scaffold"] --> S1["1. Two-device lab"]
    S1 --> S2["2. Durable restart"]
    S2 --> S3["3. Real connection and faults"]
    S3 --> S4["4. Two local-first apps"]
    S4 --> M1["Milestone 1, stop and review evidence"]
    M1 --> S5["5. Tail snapshots and lazy loading"]
    M1 --> S6["6. Finite catalogue passes"]
    S6 --> S7["7. Catalogue over loopback"]
```

## How each slice is delivered

Each issue is a vertical deliverable, including its contract changes, implementation,
example, failure tests, documentation and CI evidence. Do not make separate domain,
transport and UI PRs that each require unfinished work to demonstrate their purpose.
A slice may have several commits. Keep one bounded deliverable reviewable at a time.

1. Read its starting point and the relevant sequence/state table in the
   [walkthrough](design/core-walkthrough.md).
2. Define any new states, identities and orderings before adding behavior.
3. Implement the smallest path through core, adapter and runnable example.
4. Add a checked-in `scripts/verify-slice-N` runner using the appropriate language.
   Its README command is the same command CI runs. The runner exits nonzero on
   failure and outputs structured observations and counters.
5. Prove the failure rows as well as the happy path. Use deterministic gates and
   fault injection at real adapter boundaries; avoid timing-only assertions.
6. Run formatting, lint, tests, Rustdoc and the slice runner on the final tree.
   Check a core build with optional infrastructure disabled.
7. Review the diff against the contracts, fix findings and record limitations.
   Open the implementation PR against its GitHub issue. Stop at its stated finish
   line. Update its status only when the published evidence actually passes.

All seven `verify-slice-N` runners are checked in and run by CI. The root
[README](../README.md) gives the copyable commands and current capability
boundaries. The briefs below record the acceptance criteria used for each
completed slice; they are not pending work orders.

## Slice-specific execution briefs

### 1 — Source to two replicas, with explicit limits

Own `replication/domain`, `replication/application` and test-only/in-memory adapters.
Start with immutable opaque records and host-selected identities. The reusable
library knows no conversation, task, provider or user model. A pure validation
step produces a commit plan; application code coordinates the narrow source,
authorization and replica-store ports. Do not build a universal effect interpreter.

The lab creates a small source, gives two receivers separate stores, catches both
up, leaves one offline, adds changes, and brings it back. A source mutation during
a pass must not move that pass's finish line. Add store failures and malformed
responses. Assert exact data, checkpoint and source-read counts.

**Finish:** a default-feature build runs the lab and all state/order tests without
SQLite, networking, an account, the Nessa repo or credentials.

### 2 — The same behavior survives process restart

Introduce optional SQLite infrastructure and its schema contract. Records and
progress share one transaction; compare-and-swap happens inside that transaction.
An exact repeat is distinguished from conflicting reuse of identity. A failed apply
must not leave a checkpoint without its data. If a commit reply is lost, retry
reloads durable progress before deciding what to request.

The transcript example stores generic records. Its host decoder provides the text
view. Keep the source adapter illustrative: integrating `nessalabs/event-stream`
is an adapter decision, not permission to grow another production event store.
Use bounded source reads and indexed identities. Do not scan or serialize the
whole replica on each appended chunk.

**Finish:** a script starts fresh processes against temporary files, restarts them,
compares output and proves transaction rollback and uncertain-commit recovery.
User-supplied paths must never be deleted by a demo reset.

### 3 — Actual network and recoverable notifications

Add a loopback development server and independently running receivers. The server
checks host policy before source reads. Receiver-selected names or epochs never
serve as credentials. This example needs an explicit local trust setup; production
pairing, TLS and remote exposure are not silently implemented by it.

Notify/fetch is the baseline. Subscribe before catch-up, finish the captured pass,
then recheck the head before waiting. An injected host timer recovers missed hints;
choose intervals by experiment rather than baking a latency claim into the core.
One receiver's request/byte budget must not block another receiver or source writes.

Add a fault harness outside the production core: dropped hints, delay, truncation,
outages, retry and throttled bandwidth. Keep frame limits and decompression limits
separate from decoded-record limits. Separate deterministic correctness assertions
from slower real-time measurement runs.

**Finish:** real processes converge, including when all hints are dropped, and emit
an evidence report with payload/protocol/duplicate bytes, request counts and lag.
An unchanged head transfers zero record payload bytes. Report weak-link profiles
and exclusions without calling them a 99.99% availability proof.

### 4 — Reuse demonstrated in two apps

Build a transcript viewer and a small task board. Each has an authoritative example
source and two receiver identities. A receiver service can host a small browser UI
from its local store; browser-to-localhost traffic is distinct from remote source
traffic in the counters. Keep UI technology light and outside the Rust core.

Task creation, title changes, completion and deletion are host-defined records.
Show record-derived task state and transcript text without adding special cases to
the core. Source mutations are explicit. Receiver views remain read-only in this
milestone; a local draft is labeled pending and cannot masquerade as accepted work.

**Finish:** source online/offline controls, two cached views, freshness and byte
counters make the test scenarios inspectable. The test runner also asserts their
outcomes without relying on screenshots. Cached navigation, restart and one-record
updates are measured. No field/property autosave, generic merge or agent execution
is implied by these examples.

### 5 — Large history and hydration

This changes the record recovery contract, so settle snapshot bounds, reset
ownership, pruning and historical range identity first. Live catch-up and historical
backfill maintain different progress. A historical page cannot rewind live state.
A snapshot must be compatible with its tail deltas; delayed reset/backfill replies
must not overwrite newer state or pass deletion/scope fences.

The host read model distinguishes unloaded, loading, partial, complete-empty,
failed and stale data. Coalesce duplicate/overlapping reads with bounded queues.
Prefetch is optional and metered-network aware, rather than mandatory background
loading. Protect pending local data and fences during schema/reset changes.

**Finish:** a long-history example transfers only a recent tail at startup, safely
loads older pages after restart, and exposes deterministic request-count evidence
for overlapping hydration. Implementing safe fences is part of this slice, not
something a test may assume from a future auth integration.

### 6 — A list that keeps changing while it is downloaded

Catalogue replication is not transcript history. Use current entry values with
per-entry revisions, retained deletion markers and a stable paging order. A pass
captures a boundary and finishes even when current values advance beyond it. The
next pass picks up changes, including changes behind the cursor.

Resolve payloads before page progress commits. The reference adapter uses
an explicit epoch/reset generation and retains deletion markers. On a scope
reset it erases old live cache values before starting a full pass, so it never
infers deletion from partial absence. Nessa's ownership-aware post-pass absence
classification remains in the [product target contract](design/sync-engine.md).

**Finish:** continuous churn, changed/deleted payloads, interrupted pages and stale
responses all have direct tests. The list finishes a pass rather than repeatedly
starting over. Record logical manifest and changed-payload bytes separately.
The slice 6 local catalogue lab does not measure wire request overhead. Slice 7
measures framed requests and responses across a loopback socket.

## Code organization and dependencies

Current feature structure:

```text
src/replication/
  domain/          stream identities, bounds and page validation
  application/     finite record catch-up and injected ports
  history/         recent-tail and older-page contracts
  catalogue/       current-entry passes and revisions
  infrastructure/  memory, optional SQLite and loopback reference adapters
examples/          host-specific transcript and task-board applications
scripts/           end-to-end verification runners
```

Module maps explain arrow direction and ownership. Test modules follow the same
feature/layer vocabulary. The default library dependency graph excludes product
models, Nessa, provider SDKs, UI frameworks and optional databases/transports.
The host supplies clocks, credentials, policy and transport lifecycle. The opt-in
freshness owner supplies its single retry deadline; the host owns waking it.
Use typed errors and immutable value objects. Do not introduce empty abstraction
layers or a global service locator.

Dependency versions and the minimum supported Rust version must be verified when
introduced. The crate's Rust 1.85 floor is checked in CI. Do not silently raise it
to accommodate an example dependency. The development adapter's durability claim
is limited to its demonstrated transaction/restart guarantees; storage hardware
failure and production transport security need their own evidence.

## CI isolation

This repository has its own workflow, lockfile and build cache. No workflow change
is made in `nessa-agent`, and no dependency from that repo is added by this work.
GitHub-hosted runner capacity and organization quotas may still be shared.

The workflow checks all seven slice labs and their tests. Add OS jobs
when a real filesystem/process adapter needs platform coverage. A later Nessa
integration pins a reviewed version and runs its own adapter compatibility tests;
core commits must not automatically advance that dependency.

The native [catalogue horizon prerequisite](design/catalogue-horizon.md) adds explicit
v2 coverage admission and durable exact-scope observations. Positive publication
and atomic native marker collection are now explicit source-owner operations;
the [explicit v2 development route](design/catalogue-horizon-wire.md) now
qualifies head/manifest/value/reset contracts. Secure production catalogue
transport remains #54 work.

The [native v2 reset composition](design/catalogue-horizon-reset.md) now uses the
same candidate journal after typed horizon expiry, including atomic cold start and
commit-time horizon fences. Checked native activation/collection shares the
source transaction. Explicit development-wire mixed-version qualification now
uses those same owners; final #49 acceptance audit remains. Issue #49 remains open.
