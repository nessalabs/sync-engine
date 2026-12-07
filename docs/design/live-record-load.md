# Live record delivery under load

LivePage grants one bounded reply per accepted request. The source is inspected
under the authenticated reader's current policy. The receiver applies records
and advances its checkpoint together in its own SQLite database. Slow delivery
must preserve that boundary.

Issues [#124](https://github.com/nessalabs/sync-engine/issues/124) and
[#125](https://github.com/nessalabs/sync-engine/issues/125) measure this
contract over real loopback TCP with a shaped link. The scope-pair comparison
uses two separately authenticated serialized channels sharing one bottleneck.
A host assigns foreground and history at admission. Each channel acquires
credit independently and can be interrupted independently. This models a
shared link with typed resource boundaries and leaves single-connection
multiplexing as separate protocol work.

The fanout comparison gives each authorized reader an independent link and
durable checkpoint. It applies a lower bandwidth limit to one reader while
leaving offered traffic unchanged. A test cutoff can interrupt that reader
while retaining its observed progress.

## Reproduce

Use the locked Rust dependencies and run workloads sequentially on one machine.

```sh
cargo build --locked --release --all-features --example session_follow
python3 -B scripts/test-live-load-shaper.py
python3 -B scripts/measure-live-load.py --sessions 3 --output /tmp/live-record-load.json.gz
python3 -B scripts/measure-live-load.py --workload pair --sessions 3 --no-interruptions --history-page-kib 64 --output /tmp/live-history-64.json.gz
python3 -B scripts/measure-live-load.py --workload fanout --drain-slow --sessions 3 --output /tmp/live-slow-drain.json.gz
```

The paired workload sends 15 foreground commits of 256 bytes at one per second.
The competing scope starts 8 MiB of backfill across 512 records.
The host can give history a smaller payload budget with the existing LivePage
request limits. The paired comparison changes only that budget from 128 KiB
to 64 KiB. Independent interruption probes shut down either scope's TCP
connection after the third foreground commit. The other scope must continue
and converge.

The fanout workload sends 60 commits of 1,024 bytes at 25 commits per second.
It runs with 1, 10, and 50 independently admitted readers, with all healthy
or with one link shaped to 32 kbit/s. The slow case ends after the healthy
readers reach the final checkpoint and retains the slow reader's partial
progress. The one-reader slow case has zero eligible healthy readers. The
separate drain option keeps the slow 50th reader connected through its final
durable apply after the publisher stops.

Healthy rates are 10 Mbit/s with 100 ms RTT in both workloads. Frame bytes
are serialized through a shared full-duplex bottleneck for the pair and
through independent full-duplex links for fanout. Propagation follows
serialization and can overlap later frames. At most 2,097,160 bytes and
16,384 frames are admitted per direction and connection. That allowance covers the 62,500-byte one-way pipe at 10 Mbit/s
and 50 ms, so serial bandwidth can be used while earlier frames are in flight.
Origin reply staging is checked against 192 KiB per read, including wire
metadata. The reply counter observes the first fragment only. Application
bytes at the proxy exclude the fixture authentication preamble and TCP kernel
buffers.

One Rust monotonic clock timestamps the origin transaction return and the
receiver's successful SQLite apply. A page can apply several commits with
one timestamp. Percentiles use nearest rank for the expected eligible
updates and rank missing updates above observed ones. The report separates
origin source opens, head and page operations, encoded replies, payload and
wire bytes, and Rust process CPU. Summed source-call elapsed time can overlap
across readers.

The [cloud measurement receipt](../verification/live-record-load/README.md)
contains the paired comparisons, separate interruption observations, and full
per-reader raw fanout results.
