# Nessa Sync Engine

`nessa-sync` is a reusable Rust library for moving committed data into local
caches. An app reads its cache immediately, even when its source is unreachable;
when connected, it fetches bounded changes from each receiver's saved progress.
The library keeps payload meaning, authorization policy, scheduling, and agent
execution in the host application.

**Status:** seven record/catalogue slices and a reference artifact transfer
are implemented and checked in this repository's CI. The crate is unpublished
(`publish = false`). The loopback network adapter
and example credentials are for local development. There is no Nessa gateway or
mobile integration, production pairing, encrypted relay, or production service
availability claim yet.

## What is implemented

| Capability | Implemented reference path | Verify |
| --- | --- | --- |
| Ordered immutable records | Exact source/scope identity, bounded pages, finite catch-up, atomic apply and checkpoint; two independent in-memory receivers | `./scripts/verify-slice-1` |
| Durable records | SQLite source and receiver, restart recovery, transaction rollback and immutable ID checks | `python3 scripts/verify-slice-2.py` |
| Network recovery | Loopback-only framed transport, authorized source reads, wake hints, fallback checks and fault injection | `python3 scripts/verify-slice-3.py` |
| Two host applications | Transcript and task-board views over the same core, with local browser reads and separate freshness state | `python3 scripts/verify-slice-4.py` |
| Long transcript history | Bounded recent tail, separate live and older-history positions, coalesced older reads, reset generations and deletion fences | `python3 scripts/verify-slice-5.py` |
| Changing catalogues | Current entries with per-entry revisions, retained deletion markers and finite resumable passes | `python3 scripts/verify-slice-6.py` |
| Networked catalogues | Bounded loopback head, manifest and payload reads; two persisted receivers, interruption/restart and wire accounting | `python3 scripts/verify-slice-7.py` |
| Unsent changes of a web client ([`clients/web`](clients/web/README.md), TypeScript) | Each change is on the window's own disk before it is sent, unless the disk refuses, which the host can see. It is cleared once it was answered. What a closed or killed window left is taken over whole, in order | `npm ci && npm test` in `clients/web` |
| Publishing to a remote shelf | One entry for each item, kept right through lost and late answers, restarts, sign-outs and a second device; the host seals what the shelf can't read, and its other devices read it from there. A memory store and a check for a host's own | `python3 scripts/verify-publishing.py` |
| One log for many writers | Each change is checked, merged, saved together with the host's own fact, and only then shown; requests done once, saved copies, people from outside, limits. A memory store, a check for a host's own, and a Yjs merge behind the feature `yrs` | `python3 scripts/verify-shared-log.py` |
| A log carried to a room elsewhere | For people who reach only a room that numbers changes and can't read them. It says what to take, send, save and replace, and does no I/O | `python3 scripts/verify-shared-log.py` |
| Artifact bytes | On-demand 64 KiB chunks, durable staging, complete SHA-256 verification before publication, version/deletion fences and scope revocation | `python3 scripts/verify-artifact-transfer.py` |

Each command runs from the repository root and exits nonzero on failure. CI runs
all seven numbered labs and the artifact transfer lab. Optional weak-link
profiles are available with
`python3 scripts/verify-slice-3.py --profiles`.

## How it fits together

```mermaid
flowchart LR
    A["Host application: payloads, policy, scheduling"] --> C["nessa-sync: validation and pass coordination"]
    C --> S["Source port"]
    C --> D["Atomic receiver store port"]
    S --> R["Reference adapters: memory, SQLite, loopback"]
    D --> R
    D --> V["Host projection and local view"]
```

A source adapter can call pure `validate_page_request(request, limits)` before
external reads. This checks the generic range and configured request budgets;
`validate_page` consumes the same rule and additionally checks the receiver
checkpoint and returned records. Physical source identity, current authority,
and wire framing remain host responsibilities.

The host calls `begin_pass` and drives bounded record pages. The source assigns
committed positions; each receiver saves its own checkpoint with the applied
records. A wake hint only asks the host to check again. Lost hints are recovered
by reconnect and host-scheduled head checks. Opening a cached view does not
fetch its unchanged record payload. Head checks, authentication, hints and
connection maintenance still use network bytes.

Transcript history and a changing list have **different progress**. A long
transcript can start with a small recent tail and load older records on demand
without rewinding its live head. A catalogue pages current entries in stable
creation order through a captured revision boundary; edits made during the pass
are discovered by the next pass. The [walkthrough](docs/design/core-walkthrough.md)
and [detailed slice notes](docs/implementation-plan.md) show the sequences and
failure cases.

## Generate host wire bounds

`Id::new` borrows input for validation and retains accepted text in compact
immutable storage. `MAX_ID_BYTES` owns the UTF-8 byte ceiling. SQLite record
reads follow the [representation/bounds table](docs/design/core-walkthrough.md#sqlite-record-representation-and-bounds)
for database encodings, borrowed text and payload acquisition.
The existing catalogue request ceilings are `MAX_CATALOGUE_ENTRIES` and
`MAX_CATALOGUE_PAYLOAD_BYTES` (decoded payload bytes). Hosts can consume the
owner values without retyping them:

```sh
cargo run --locked --quiet --no-default-features --example wire_contract
python3 scripts/verify-wire-contract.py
```

The first command writes one JSON object to stdout with flat keys
`id_max_utf8_bytes`, `catalogue_max_entries`, and `catalogue_max_payload_bytes`.
Generate and check host schemas against the export from their pinned core
revision. A host can impose smaller physical or wire limits; this example
publishes no generic record count or payload policy.

## Use the examples

Start with the default-feature, two-receiver lab:

```sh
./scripts/verify-slice-1
```

For a local transcript stored across process restarts, run:

```sh
python3 scripts/verify-slice-2.py
```

The [transcript and task-board example](docs/design/example-apps.md) has a
loopback source, two cached receivers and local browser views. The
[history lab](docs/design/tail-history.md) exercises networked tail and older
reads. The [catalogue lab](docs/design/catalogue-pass.md) runs transcript-list
and task-list host modes against separate local SQLite source and receiver
files; that lab's byte counters are logical metadata and payload sizes. The
[network catalogue lab](docs/design/catalogue-pass.md) uses the bounded loopback
adapter and reports manifest, payload and protocol bytes over the wire. It uses
development credentials and does not establish production transport security.

The default build needs no SQLite or socket dependency. `sqlite` adds local
reference storage. `transport` adds the loopback-only network client and a
read-only server for host-owned `RecordSource` implementations without a SQLite
dependency. Enable both features for the SQLite reference server and network
labs. The crate requires Rust 1.85 or newer. The
feature `yrs` needs what the `yrs` crate needs, which is newer: Rust 1.95.

`python3 scripts/verify-record-server.py` runs a memory-backed source and
receiver in separate processes with only `transport` enabled.

## Boundaries and next work

The source and receiver adapters are reference implementations. They demonstrate
specific transaction, restart and loopback fault behavior; they do not prove
power-loss recovery, backup consistency, mobile background execution, or remote
security. An unchanged stream sends no new **record payload** in the examples;
it can still require a small head check. Data that a receiver has not cached
must be transferred when requested.

Nessa can later adapt committed [event-stream](https://github.com/nessalabs/event-stream)
reads to the `RecordSource` port. This repository does not depend on that crate
or use it as the sync protocol. Nessa must also supply its canonical record
fold, conversation catalogue, current authorization, pairing, command receipts,
artifact policy and backup/restore before a linked phone can safely control an
agent. The [ADR](docs/adr/1-reusable-local-first-sync-engine.md) and
[product target contract](docs/design/sync-engine.md) describe that broader
direction; their unimplemented requirements are not guarantees of this crate.

The [artifact manifest and availability contract](docs/design/artifact-contract.md)
has a small runnable example: `cargo run --locked --example artifact_contract`.
The [transfer lab](docs/design/artifact-transfer.md) adds bounded loopback bytes
and a persistent reference cache. Its development credentials and SQLite files
do not provide production device trust, Nessa file permissions or backup.

The [artifact synchronization parent](https://github.com/nessalabs/sync-engine/issues/19)
links the standalone contract and transfer work to the remaining Nessa file
adapter. The Nessa
product work is grouped under [linked-device reads](https://github.com/nessalabs/nessa-agent/issues/257),
[pairing and connectivity](https://github.com/nessalabs/nessa-agent/issues/263),
[remote commands](https://github.com/nessalabs/nessa-agent/issues/267), and
[backup and restore](https://github.com/nessalabs/nessa-agent/issues/270).

## Development and CI

```sh
cargo fmt --all -- --check
cargo clippy --locked --all-features --all-targets -- -D warnings
cargo test --locked --no-default-features --all-targets
cargo test --locked --all-features --all-targets
cargo test --locked --all-features --doc
RUSTDOCFLAGS="-D warnings" cargo doc --locked --all-features --no-deps
cargo +1.85.0 check --locked --no-default-features --features sqlite,tls,publishing,shared_log --all-targets
```

CI runs these checks plus the numbered labs and artifact examples on source
changes. A Markdown-only pull
request runs the path-classification test and skips Rust setup and checks.
The repository has its own workflow and build cache; a Nessa integration would
pin a reviewed core revision and test its own adapter. See
[CONTRIBUTING.md](CONTRIBUTING.md) before making changes.

## State and verification atlas

Start with [the task-oriented Nessa Docs atlas](docs/state/README.md) for feature owners, recovery decisions and selected bounded models with negative controls.

## Experimental session record reads

The [record-session contract](docs/design/session-records.md) documents the first
real serialized session read adapter and its ownership boundaries. Run
`python3 scripts/verify-session-e2e.py` for actual direct/raw-relayed TCP paths to
reopened SQLite caches. Add `--profiles --repetitions 2` for paired loopback/session
measurements across loopback, separate Hello/Bind session and opt-in bounded Open,
including the combined cold/warm/reconnect workload and a separate idle row.
The optional [first-page path](docs/design/session-open-page.md) uses
`--modes session-open session-page` for matched weak-link before/after runs.
Timings are observations,
not CI thresholds. This uses plaintext
loopback fixture authentication, not production device trust or an encrypted relay.
`--require-complete` remains nonzero until the documented #54 coverage gaps close.

The [session I/O ownership prerequisite](docs/design/session-io.md) adds explicit
interruptible constructors and native split channel owners for the future hint
reader. Compare `--modes session-page session-io` with the same E2E runner. Persistent
hints/follow and notification-to-applied measurements remain pending.

The opt-in [record freshness owner](docs/design/freshness.md) keeps cache reads
local under `Within` and exposes independent head/apply times. Run its deterministic
contracts and native SQLite read comparison with `python3 scripts/verify-freshness.py`;
use `--repetitions 5` for timing evidence. It creates no background worker.

Run `python3 scripts/verify-session-freshness.py` for the [live freshness policy
qualifier](docs/design/live-freshness.md); add `--profiles --repetitions 2` for
real-clock direct/opaque-relay measurements. The application owner survives
connection replacement; no production secure-channel or phone runtime is supplied.
