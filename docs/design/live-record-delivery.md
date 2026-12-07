# Live record delivery

A connected receiver that has caught up can leave one bounded page request at the origin. When the origin commits, it sends the authorized records immediately. Protocol support is explicit on both hosts. This path works over the existing serialized, authenticated session, including pinned TLS over an opaque relay.

## Receiver

Connect a `CapabilityRecordSession` on the authenticated channel. Use `live_parts()` with `begin_pass_with_page`. That call checks access, loads the durable checkpoint, checks access again and sends LivePage (NSR1 kind 19). Its request and reply bodies use the existing capability OpenPage encoding. One standing request grants credit for one page within the receiver's byte and record budgets. The receiver validates the entire correlated reply and advances the checkpoint only in the store transaction.

After apply, the host can re-arm from durable progress. When a bounded page stops short of its captured head, the existing `step` / `finish_pass` path can fetch that backlog. Reconnect and uncertain apply start from a freshly loaded checkpoint. A slow receiver bounds further delivery by withholding the next request. The server keeps no per-receiver message queue.

## Origin

The host passes the authenticated peer's current scope and operation policies, a coherent record source factory, and a `LiveRecordWait` to `serve_live_record_session`. Notify its `HintSignal` after commit and on policy changes. The server captures the signal version **before** opening the source view. A commit racing the first head read therefore either appears in the read or makes the wait immediately ready.

| State | Input | Result |
|---|---|---|
| Read admitted | Head ahead of cursor | Return one bounded page from the captured view. Check Head and Page access before acquisition and each outbound fragment. |
| Read admitted | At cursor | Drop the source view before sleeping. A changed signal or the local fallback timer triggers a fresh authorization and read within the same request. |
| Read admitted | Source behind, incompatible or denied | Return the existing typed outcome. Preserve the local checkpoint. |
| Waiting | Overall wait expires | Reopen and recheck once. An empty response confirms an unchanged head. |
| Sending | Revocation or mid-page loss | A refusal or incomplete page cannot be applied. Reconnect and reload committed progress. |
| Client holds a complete page | Close or uncertain local transaction | The store owns its outcome. Reload before retrying. |

The host sets a local recheck interval for missed notifications, a finite standing wait of up to 30 seconds and a socket deadline long enough for the wait and transfer. An idle disconnected peer releases server resources by that wait and the host's finite I/O deadline. Current policy is decided again at egress. The existing non-atomic boundary between data already delivered and a later policy change still applies.

## Measuring it

`scripts/measure-live-records.py` runs the same TCP routes, frame shaper, payloads and SQLite settings for capability follow (`freshness`) and LivePage (`live`). The warm clock starts at source commit and stops after SQLite apply returns, on one process-wide monotonic timebase. A separate wall-clock window counts packets at the local proxy. The fixture arms the subscription before publishing a measured update. Timings for an append that arrives while the receiver is re-arming include additional request time. The warm comparison does not impose an unlimited ingress rate.

Build with `cargo build --locked --all-features --example session_follow`. Run both modes with the same `--sessions 10 --wan 1000 --slow 100`, passing a separate `--output` file for each. Repeat with `--guardrails --sessions 4 --wan 24 --slow 24` for cold open, reconnect and equal 12-second idle windows. The raw report preserves per-session counts, positions, observations and misses. Times depend on the host. The shaping fixture uses local development credentials. A separate integration test exercises pinned TLS with both direct and relayed peers.

See the [measured direct and relay results, guardrails and raw samples](../verification/live-record-delivery/README.md).

The [live-load measurements](live-record-load.md) exercise the same durable API
with competing scopes on a shared link and fanout to independently shaped readers.
