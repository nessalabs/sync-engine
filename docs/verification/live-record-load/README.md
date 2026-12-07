# Live record load receipt

One Modal Linux x86-64 worker (4 vCPU, 12 GiB, Rust 1.100.1) ran 39
qualified scenarios sequentially. All 39 exited successfully, with every
eligible healthy update applied. One initial diagnostic drain attempt
failed under the fixture socket timeout and is archived separately. The raw files retain per-commit, per-reader and
per-link observations, the command, and SHA-256 digests of the benchmark
executable and Python harness. The original report's `cpu_count` describes
the 20-CPU affinity inventory. The second report also records the effective
`nproc` of four.

| Raw report | Clean benchmark source | Cases |
| --- | --- | ---: |
| [128 KiB paired workload and fanout](live-record-load.json.gz) | `b09615402eae34266fe671342addcead00fc5b63` | 30 |
| [64 KiB paired workload](live-history-64.json.gz) | `6a5e5843e38c18ed4d6ebd7346006c0b8f9c1ae3` | 6 |
| [50-reader slow drain](live-slow-drain.json.gz) | `b6846324c07c4b4cdced9011cacf6acbe04c0457` | 3 |
| [Initial slow drain diagnostic](live-slow-drain-5s-fixture.json.gz) | `6721a2686131a95f4d3b269a03806266c601cc0d` | 1 |

All use the same runtime source from `423c1a51af66f4c4e5e318f140975d044c7e0fa1`.
See the [workload and commands](../../design/live-record-load.md). Samples
measure origin commit return to successful receiver SQLite apply on a single
monotonic clock. Late or missing eligible records would rank above observed
ones. Application wire bytes exclude the fixture handshake, TCP framing,
and kernel buffers. Both workloads include startup and the initial LivePage
exchange.

## Foreground beside history on one shaped link

Three fresh sessions per cell. Each sends 15 foreground commits of 256 bytes
at one per second. The competing channel adds 512 records (8 MiB) of retained
history on the same 100 ms RTT, 10 Mbit/s full-duplex bottleneck. The host uses
a separate authenticated channel and credit allocation for each scope.

| History budget | Foreground condition | Applied / expected | Pooled p95 | Pooled p99 | p95 ratio vs isolated |
| --- | --- | ---: | ---: | ---: | ---: |
| 128 KiB | Isolated control | 45 / 45 | 339.61 ms | 358.78 ms | — |
| 128 KiB | Competing history | 45 / 45 | 349.79 ms | 453.93 ms | 1.030 |
| 64 KiB | Isolated control | 45 / 45 | 354.53 ms | 356.27 ms | — |
| 64 KiB | Competing history | 45 / 45 | 354.94 ms | 358.05 ms | 1.001 |

| History budget | Session 1 ratio | Session 2 ratio | Session 3 ratio | History applied during foreground, per session | History finish range |
| --- | ---: | ---: | ---: | ---: | ---: |
| 128 KiB | 1.337 | 0.975 | 0.998 | 144 / 512 | 49.29–49.39 s |
| 64 KiB | 1.010 | 0.997 | 0.998 | 100 / 512 | 68.86–68.97 s |

The 128 KiB runs cleared the 1.25 pooled p95 target, with one session above
target. The 64 KiB host budget cleared the target in all three matched sessions
and reduced peak encoded reply staging from 131,845 to 65,985 bytes. It took
roughly 40% longer to finish history. Each competing group applied
25,177,344 bytes of payload.

| 3 sessions per condition | Foreground downstream / upstream B | History downstream / upstream B |
| --- | ---: | ---: |
| Isolated (each budget's control) | 33,414 / 8,628 | — |
| Competing at 128 KiB | 33,414 / 8,628 | 25,511,310 / 35,961 |
| Competing at 64 KiB | 33,414 / 8,628 | 25,584,846 / 71,673 |
| Cut foreground at 128 KiB | 5,457 / 1,932 | 25,511,310 / 35,961 |
| Cut history at 128 KiB | 33,414 / 8,628 | 921,123 / 1,923 |

The existing host option supports this latency and throughput tradeoff.
The evidence is limited to separate channels sharing the link. Per-binding
fairness within a single multiplexed connection is tracked by [#54](https://github.com/nessalabs/sync-engine/issues/54).

Separate interruption probes at 128 KiB severed one channel after the third
foreground commit. When the foreground channel was cut, it retained two
applied commits per session and the surviving history channel applied its
remaining 496 records per session, reaching 512/512 each time. When history
was cut, it retained 16 records per session and foreground reached 15/15
each time, including 13 applications per session after the cut. The latter
foreground p95/p99 were 350.41/359.07 ms. Deliberately stopped readers are
recorded separately from healthy misses and timeouts.

## Fanout with one slow reader

Each session sent 60 commits of 1 KiB at 25 per second to authorized readers
with independent SQLite checkpoints and 100 ms RTT links. The healthy links
were shaped to 10 Mbit/s, the slow link to 32 kbit/s. The fixture stopped the
slow reader after the healthy checkpoints converged, or at the controlled
single-reader cutoff when no reader was healthy.

| Audience | Slow | Healthy applied / expected | p95 | p99 | Rust CPU (s) | Downstream B | Upstream B |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 0 | 180 / 180 | 359.37 ms | 369.59 ms | 0.17 | 210,456 | 4,722 |
| 1 | 1 | 0 / 0 | — | — | 0.08 | 1,059 | 816 |
| 10 | 0 | 1,800 / 1,800 | 359.99 ms | 382.33 ms | 2.17 | 2,104,608 | 47,220 |
| 10 | 1 | 1,620 / 1,620 | 356.72 ms | 370.11 ms | 1.95 | 1,918,935 | 43,314 |
| 50 | 0 | 9,000 / 9,000 | 368.91 ms | 486.27 ms | 10.81 | 10,528,968 | 236,220 |
| 50 | 1 | 8,820 / 8,820 | 364.84 ms | 455.86 ms | 12.05 | 10,345,089 | 232,872 |

The 50-reader p95 ratio with a slow reader was 0.989 pooled and
0.990, 0.926, and 1.000 to three decimal places by session. All cleared the
1.20 target. The slow reader received up to 8,552 application bytes per
session and reached zero durable commits by the deliberate cutoff. These
samples measure healthy isolation during slow delivery. A separate drain
comparison kept the same 50 readers, 32 kbit/s slow link, and 60-commit
publisher workload, and let the slow reader continue after the publisher
stopped. The slow reader reached the final durable position in all three
sessions, in 16.700, 17.063, 15.830 seconds after the final commit. The healthy
readers applied 8,820 / 8,820 records in that group, with pooled p95/p99 of
429.43/2773.47 ms. These drain sessions use an established
25 s origin fixture read window to allow the next request to return after a
shaped reply. The initial 5 s fixture window failed with `Unverifiable`
after 50,043 downstream application bytes on the slow link. The change
adjusts the example socket timeout. The production protocol and defaults
are shared across the runs.

| Audience | Slow | Origin views / commit | Heads / commit | Pages / commit | Encoded replies / commit | Summed origin source time (ms) | Peak staged reply (B) |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 0 | 0.15 | 0.15 | 0.13 | 0.23 | 18.24 | 9,008 |
| 1 | 1 | 0.03 | 0.03 | 0.02 | 0.03 | 5.10 | 13,439 |
| 10 | 0 | 1.50 | 1.50 | 1.33 | 2.34 | 239.74 | 9,008 |
| 10 | 1 | 1.38 | 1.38 | 1.22 | 2.04 | 230.31 | 13,439 |
| 50 | 0 | 7.50 | 7.50 | 6.67 | 11.20 | 10,526.57 | 10,128 |
| 50 | 1 | 7.40 | 7.40 | 6.57 | 11.02 | 7,361.48 | 13,452 |

Origin source time sums elapsed calls across readers and may overlap.
Rust CPU includes the complete fixture process and excludes the Python
proxy. Fanout's largest per-link proxy queue was 13,548 downstream bytes
and 90 upstream bytes. Across the shared-link scenarios the largest
per-link proxy queues were 16,392 and 90 bytes respectively. The fixture
bounds the proxy to two frames per direction per link, and checks total
encoded reply staging against 192 KiB. The reported staging bound covers a
reply on one binding. The run leaves origin-wide peak resident memory
unmeasured.
