# Live record delivery measurements

On an already waiting receiver, the origin sent the next authorized batch with zero further receiver requests before SQLite apply. Each update still consumes one outstanding page request. A receiver that just applied its last page must re-arm. The timing breakdown below shows the cost at both link speeds.

## Baseline before implementation

The unmodified follow fixture at `341c9b8` measured a single seven-record, 4,126-byte warm update on each route. At 800 ms RTT and 32 kbit/s, commit to durable apply took **4,952.726 ms direct** and **4,950.225 ms relayed**. The final head recheck and pass completion added 1,615.845 ms and 1,608.457 ms respectively after apply. Unshaped commit to apply took 3.630 ms and 5.248 ms. See [stock observations](stock.json.gz).

The harness-only change published in `9a4d9d7` supplied repeated measurements before the live selector was implemented. The initial report recorded the base SHA while the harness was still in the working tree. Times are milliseconds. The 100 ms cells show p50 / p95 / p99 and the 800 ms cells show p50 / p95. See [individual pre-change samples](before.json.gz).

| Profile and route | Updates | Original follow |
| --- | --- | --- |
| 100 ms direct | 1000 | 486.2 / 502.6 / 518.7 |
| 100 ms relay | 1000 | 486.3 / 496.6 / 514.0 |
| 800 ms direct | 100 | 4,949.0 / 4,961.4 |
| 800 ms relay | 100 | 4,951.7 / 4,966.2 |

## Matched warm comparison

The 100 ms rows show p50 / p95 / p99. The 800 ms rows show p50 / p95. Both modes used the same executable built at `7e36c1f`. Each route had ten independent TCP sessions with private origin and replica SQLite files. One ordinary update committed a 256-byte record on a 10 Mbit/s link at 100 ms RTT. One slow update committed seven ordered records totaling 4,126 payload bytes on a 32 kbit/s link at 800 ms RTT. The start was the return of the last source append. The stop was the return of the replica apply transaction, on the same monotonic clock. The relay added an opaque loopback hop. Shaping was applied once on both routes.

| Profile and route | Updates per mode | Follow ms | Live ms | p95 reduction |
| --- | --- | --- | --- | --- |
| 100 ms direct | 1000 | 483.4 / 492.4 / 502.9 | 55.1 / 57.2 / 59.0 | 88.4% |
| 100 ms relay | 1000 | 486.3 / 493.4 / 496.0 | 55.2 / 57.7 / 59.0 | 88.3% |
| 800 ms direct | 100 | 4,953.7 / 4,972.4 | 1,682.5 / 1,696.3 | 65.9% |
| 800 ms relay | 100 | 4,958.9 / 4,971.9 | 1,682.3 / 1,692.3 | 66.0% |

The 150 ms and 2.5 s p95 targets and their 50% and 30% relative reductions passed. Each mode finished 2,200 of 2,200 warm updates within 10 s. Reopening every replica verified the checkpoint and every record position, ID and payload. The percentiles use nearest rank. See [follow samples](warm-follow.json.gz) and [live samples](warm-live.json.gz).

| Profile and route | Receiver requests between commit and apply | Largest staged reply, bytes | Session frame bytes / update |
| --- | --- | --- | --- |
| 100 ms direct | 4 → 0 | 472 → 472 | 1,546 → 929 |
| 100 ms relay | 4 → 0 | 472 → 472 | 1,546 → 929 |
| 800 ms direct | 4 → 0 | 4,890 → 4,890 | 6,012 → 5,363 |
| 800 ms relay | 4 → 0 | 4,890 → 4,890 | 6,012 → 5,363 |

Arrows show follow → live. Staged bytes measure the largest encoded page body from reply frame headers. This excludes SQLite, TLS, socket buffers and process RSS. Whole-session frame totals include setup, renewals, replies, payload and control. Per-update packet windows use separate wall-clock timestamps at the proxy.

## Cost outside the warm window

Four additional sessions per route ran four updates each using the timing instrumentation at `722a98e`. The first two columns measure p95 from durable apply until the receiving call returned. Follow performs its final head recheck in that span. Live returns after applying the page. The next two columns measure p95 from the previous apply through the next source commit, including the time to finish the prior pass or authorize and arm the next live read, plus one local fixture append or batch. The first update in each session has no predecessor, leaving twelve intervals per cell. These clocks measure different intervals and their percentiles should not be added. See [follow timing](timing-follow.json.gz) and [live timing](timing-live.json.gz).

| Profile and route | Follow return ms | Live return ms | Follow to next commit ms | Live to next commit ms |
| --- | --- | --- | --- | --- |
| 100 ms direct | 220.2 | 0.0 | 220.7 | 270.3 |
| 100 ms relay | 217.9 | 0.1 | 218.5 | 274.0 |
| 800 ms direct | 1,619.8 | 0.1 | 1,622.1 | 2,025.4 |
| 800 ms relay | 1,618.9 | 0.1 | 1,620.8 | 2,026.4 |

A commit that arrives during renewal can wait for those authorization and page requests. The warm fixtures publish only after the receiver is ready. Free-running chat arrival latency, sustained throughput, production relay geography and UI paint latency require separate measurements.

## Cold open, reconnect and idle

Each mode used four fresh replicas per route. Each replica ran one cold open, one 12-second idle window and five reconnects with one pending 256-byte record. Cold and reconnect clocks include connecting, protocol setup, reopening SQLite and applying the record. Each idle window starts with a caught-up, connected replica. The live fixture checked the origin every two seconds and renewed its standing read after six seconds. The follow fixture used its two-second fallback. Values show follow → live, using nearest-rank p95 within each route.

| Profile and route | Cold open ms (n=4) | Reconnect ms (n=20) | Bytes per 12 s idle (n=4) |
| --- | --- | --- | --- |
| 100 ms direct | 712 → 593 | 709 → 604 | 1,770 → 995 |
| 100 ms relay | 707 → 592 | 710 → 597 | 1,770 → 995 |
| 800 ms direct | 5,405 → 4,600 | 5,414 → 4,595 | 1,062 → 995 |
| 800 ms relay | 5,404 → 4,592 | 5,412 → 4,599 | 1,062 → 995 |

See [follow guardrails](recovery-follow.json.gz) and [live guardrails](recovery-live.json.gz). The completed runs passed the proposed 10% reconnect and idle regression thresholds on both routes. In the [first baseline guardrail run](recovery-follow-first.json.gz), one slow-relay session closed with an unexpected EOF after its idle window. That left five of twenty scheduled reconnects without a result on that route. The table uses the full baseline repeat with the same executable. The live run completed every scheduled reconnect. Integration coverage includes disconnect and policy revocation between fragments, a caught-up wait, a receiver paused during a multi-page burst, and recovery from a reopened durable cursor.

## Reproduction

Measured on Apple M5, macOS 26.6 arm64, Rust 1.98.1, using a debug build. The latency fixture used loopback TCP, development credentials, application-frame latency and byte-rate shaping. Pinned mutual TLS delivery was exercised separately in `tests/session_tls.rs` on direct and opaque-relay routes. Production TLS latency and multi-subscriber fanout are unmeasured. Baseline and candidate comparison runs used independent links on the same machine. Raw reports include the runner arguments, source SHA, shaper configuration, session counts and observations. Matched reports also include the binary and harness SHA-256.

Run the following at the measured revision, with Python 3.10 or newer and an existing output directory. `--binary` can select a fixed copy of the built example.

```sh
cargo build --locked --all-features --example session_follow
for mode in freshness live
do
  python3 scripts/measure-live-records.py --mode "$mode" --sessions 10 --wan 1000 --slow 100 --output "/tmp/warm-$mode.json"
  python3 scripts/measure-live-records.py --mode "$mode" --guardrails --sessions 4 --wan 24 --slow 24 --output "/tmp/guards-$mode.json"
  python3 scripts/measure-live-records.py --mode "$mode" --sessions 4 --wan 16 --slow 16 --output "/tmp/timing-$mode.json"
done
```
