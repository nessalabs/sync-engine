# Live record load receipt

One 4 vCPU, 12 GiB Modal Linux x86-64 worker ran all 39 qualified scenarios
sequentially. Every eligible healthy update applied. The archives contain
per-commit, per-reader, and per-link data, commands, and provenance. All runs
used clean harness source `bf198010dcbf6a67d7ba36d4e16d49dcb8b4039c` and the same executable
`dcbaf7b244c2beacc03b9debe66ab9d1b7dc1fe8ee4f0c0f9acbce908d2aaabe` (SHA-256) built with rustc 1.100.1 (20ddd0171 2026-11-25).
All use runtime code from `423c1a51af66f4c4e5e318f140975d044c7e0fa1`.

| Raw report | Cases |
| --- | ---: |
| [128 KiB pair and cutoff fanout](live-record-load.json.gz) | 30 |
| [64 KiB pair and isolated control](live-history-64.json.gz) | 6 |
| [50-reader slow drain](live-slow-drain.json.gz) | 3 |

See the [workload, bounds, and commands](../../design/live-record-load.md).
Latency includes the first delivery and uses one monotonic clock from
origin commit return to successful receiver SQLite apply. Percentiles
rank missing healthy updates above observed ones. Application bytes
exclude the fixture handshake, TCP framing and kernel buffers.
The original proxy and reply-count results at `859a66a` were superseded after
review. The corrected shaper lets serialization proceed during propagation
and counts one encoding at the first fragment of each reply.

## Foreground beside history on one shaped link

Three fresh sessions per cell each send 15 foreground commits of 256 bytes
at one per second. The competing channel backfills 512 records (8 MiB) on
the same 100 ms RTT, 10 Mbit/s full-duplex bottleneck. The host uses a
separate authenticated channel and page budget for each scope.

| History budget | Foreground condition | Applied / expected | Pooled p95 (ms) | Pooled p99 (ms) | p95 ratio vs isolated |
| --- | --- | ---: | ---: | ---: | ---: |
| 128 KiB | Isolated control | 45 / 45 | 352.92 | 356.44 | — |
| 128 KiB | Competing history | 45 / 45 | 348.69 | 351.58 | 0.988 |
| 64 KiB | Isolated control | 45 / 45 | 350.71 | 356.05 | — |
| 64 KiB | Competing history | 45 / 45 | 348.87 | 358.94 | 0.995 |

| Budget | Session 1 ratio | Session 2 ratio | Session 3 ratio | History records during foreground (by session) | History finish | Peak staged reply (B) |
| --- | ---: | ---: | ---: | --- | ---: | ---: |
| 128 KiB | 0.987 | 0.992 | 0.978 | 264.00, 264.00, 264.00 | 26.63–26.64 s | 131,845 |
| 64 KiB | 1.001 | 0.995 | 1.008 | 152.00, 152.00, 152.00 | 46.32–46.38 s | 65,985 |

The 1.25 per-session p95 target was exceeded in 0/3 matched sessions
at 128 KiB and 0/3 at 64 KiB. The smaller host budget changes mean
history completion from 26.64 to 46.36 seconds.
Per-binding fairness in a single multiplexed connection is tracked by
[#54](https://github.com/nessalabs/sync-engine/issues/54).

| 3 sessions per condition | Foreground downstream / upstream B | History downstream / upstream B |
| --- | ---: | ---: |
| Isolated (either control) | 33,414 / 8,628 | — |
| Competing at 128 KiB | 33,414 / 8,628 | 25,511,310 / 35,961 |
| Competing at 64 KiB | 33,414 / 8,628 | 25,584,846 / 71,673 |
| Cut foreground at 128 KiB | 5,457 / 1,932 | 25,511,310 / 35,961 |
| Cut history at 128 KiB | 33,414 / 8,628 | 1,595,361 / 3,039 |

The interruption probes deliberately severed one channel after the third
foreground commit. Cutting foreground left 2, 2, 2 durable foreground
records by session. The history channel reached 512/512 per session, with
480, 480, 480 additional records after the cut. Cutting history left
32, 32, 32 durable history records. The foreground reached 15/15 per
session with 13, 13, 13 records landing after the cut. The latter
foreground p95/p99 were 329.47/355.48 ms. Deliberately stopped readers
are separate from healthy denominators and timeouts.

## Fanout with one slow reader

Each session sent 60 commits of 1 KiB at 25 per second. The authorized
readers used independent SQLite checkpoints and 100 ms RTT links at
10 Mbit/s or, for the slow reader, 32 kbit/s.

| Audience | Slow | Healthy applied / expected | p95 (ms) | p99 (ms) | Rust CPU (s) | Downstream B | Upstream B |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 0 | 180 / 180 | 359.93 | 368.19 | 0.07 | 210,456 | 4,722 |
| 1 | 1 | 0 / 0 | — | — | 0.06 | 1,059 | 816 |
| 10 | 0 | 1,800 / 1,800 | 358.57 | 371.57 | 1.37 | 2,104,608 | 47,220 |
| 10 | 1 | 1,620 / 1,620 | 356.37 | 369.21 | 1.01 | 1,919,031 | 43,314 |
| 50 | 0 | 9,000 / 9,000 | 361.88 | 392.30 | 10.25 | 10,543,867 | 242,730 |
| 50 | 1 | 8,820 / 8,820 | 366.41 | 856.15 | 26.45 | 10,354,195 | 234,918 |

The 50-reader cutoff cohort's p95 ratio was 1.013
pooled and 0.999, 1.016, 1.033 by session. Its pooled ratio cleared the 1.20
target. Before controlled cutoff, the three 50th readers received
8,552, 8,552, 14,122 application bytes and reached durable positions
0, 0, 12. In the separate drain case they reached
60/60 after 15.83 s, 15.83 s, 15.83 s
from the final origin commit. Healthy readers in the drain applied
8,820/8,820 records with pooled p95/p99 of
365.05/432.19 ms. Drain versus the all-healthy
cohort had p95 ratios of 1.009 pooled and
1.003, 1.015, 1.006 by session.

| Audience | Slow | Origin views / commit | Heads / commit | Pages / commit | Encoded replies / commit | Summed origin source time (ms) | Peak staged reply (B) |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 0 | 0.15 | 0.15 | 0.13 | 0.13 | 17.14 | 9,008 |
| 1 | 1 | 0.03 | 0.03 | 0.02 | 0.02 | 5.66 | 12,329 |
| 10 | 0 | 1.50 | 1.50 | 1.33 | 1.33 | 323.20 | 9,008 |
| 10 | 1 | 1.38 | 1.38 | 1.22 | 1.22 | 404.13 | 13,439 |
| 50 | 0 | 7.69 | 7.69 | 6.86 | 6.86 | 5,518.26 | 10,128 |
| 50 | 1 | 7.46 | 7.46 | 6.63 | 6.63 | 23,303.34 | 35,681 |

Origin source time sums elapsed calls and may overlap across readers.
Rust CPU covers the entire fixture and excludes the Python proxy.
Across all runs the largest observed per-direction proxy queue was
132,661 bytes, below the 2,097,160 byte cap.
The largest staged reply was 131,845 bytes, below 192 KiB. These
are per-link and per-reply bounds. Origin-wide peak resident memory
and larger audiences remain unmeasured.

## Healthy-reader p99 at 50 subscribers

The first three matched pairs produced healthy-reader p99 of 392 ms with all readers healthy and 856 ms with one slow reader. One slow-reader run accounted for most of that difference. Ten additional pairs on a fresh four-CPU Modal Linux worker used the merged engine `39d0facc`, 60 commits per run and the same authenticated connections, link shaping, SQLite transactions and cutoff. The slow-reader rate was 32 kbit/s. Healthy and slow case order alternated each pair.

| Workload | Healthy applied / eligible | Pooled p95 | Pooled p99 | Healthy applies over 500 ms |
| --- | ---: | ---: | ---: | ---: |
| 50 healthy | 30,000/30,000 | 359.56 ms | 377.00 ms | 9 |
| 49 healthy and one slow | 29,400/29,400 | 360.30 ms | 392.52 ms | 43 |

One of ten pairs exceeded a 1.20× healthy-reader p99 ratio. Its p99 moved from 373 to 508 ms. Across all ten pairs the pooled p99 increase was 4.1%. These measurements retain intermittent stalls in the denominator.

A second set of ten pairs added timestamps for each admitted SQLite source view, record page, shaped reply and durable replica transaction. All 59,400 healthy observations correlated to their source batch and ordered wire fragments. In the slow-reader cases, a healthy apply exceeded 500 ms 317 times. The longest observed interval was the replica transaction 174 times, opening the source view 105 times, and the wait from commit to opening the source view 38 times. Each fixture puts the origin and all 50 replicas on one cloud worker. These intervals include time waiting for the OS to schedule the process or complete I/O. The observation run had its own pooled p99 of 409 and 537 ms. The uninstrumented run above remains the latency comparison.

The receiver isolation and durability settings stay in place. A storage change would need evidence that the transaction or source-open delay also occurs on separate receiver hosts. To reproduce the ten paired trials, run the [load benchmark](../../design/live-record-load.md) with `--workload fanout --sessions 10` and select the 50-reader rows. The archived comparison ran only those rows. The stage archive includes its source patch and aggregation script.

[Ten paired runs](healthy-reader-tail.json.gz) · [Stage-level raw observations and analysis](tail-stage-observations.tar.gz) · [Original p99 investigation](https://github.com/nessalabs/sync-engine/issues/125#issuecomment-7469898365)
