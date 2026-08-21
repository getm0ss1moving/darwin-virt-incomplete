# Correlated Node and DMA Tracing

`darwin-node-rs` exposes opt-in JSONL tracing for the Node command path and the Linux DMA backend.
Tracing is disabled by default and does not change the Darwin wire protocol.

## Enable tracing

Write records from one process to stderr:

```bash
DARWIN_TRACE=1 darwin-node-lab serve-mock ...
```

Append records to a file:

```bash
DARWIN_TRACE_JSONL=/tmp/darwin-trace.jsonl darwin-node-lab serve-linux ...
```

`DARWIN_TRACE_JSONL=-` also selects stderr. Cluster and Node may append to the same regular file:
each event is serialized and issued as one append write, so complete JSONL records stay contiguous.
The destination directory must already exist.

## Schema and join keys

Every event has `schema=darwin.trace.v1`, Unix and process-relative monotonic nanosecond timestamps,
component, stage, outcome, and PID. Optional fields are omitted instead of written as `null`.

| Field | Meaning |
|---|---|
| `timestamp_unix_ns` | Wall-clock timestamp used to correlate separate processes |
| `timestamp_monotonic_ns` | Nanoseconds since this process first emitted a trace event; order with `pid`, never across PIDs |
| `request_id` | 64-bit `DrwMessage` request ID rendered as fixed-width hexadecimal; primary Cluster/Node/DMA join key |
| `task_id` | Darwin task ID decoded from the request |
| `command` | Protocol command such as `Deploy`, `Spk`, or `Read` |
| `dma_phase` | Runtime DMA phase such as `Deploy`, `Spike`, `Read`, or `TimeParityAlign` |
| `dma_port` | Physical DMA proxy port for Linux DMA events |
| `duration_us` | Local monotonic elapsed time for this stage |
| byte/flit/event/tick fields | Work performed at that layer, when known |
| `detail` | Error or placement/cache context; it is not a spike payload dump |

## Node stages

| Component/stage | Boundary |
|---|---|
| `node:command_decode` | ZMQ command bytes received through successful or failed `DrwMessage` parsing |
| `node:execute` | Entire Node runtime command, including all required sync and DMA rounds |
| `node:reply_send` | Encoded reply submission to the ZMQ reply socket |
| `node:reply_transport` | Failed reply send retry and eventual peer reconnection |
| `node:chip_sync` | One pre- or post-SPK AXI/global synchronization operation |
| `node:time_parity_align` | Empty-tick parity repair when task and board phase differ |
| `node:dma_round` | Logical multi-port DMA round through the selected backend |
| `dma:tx` | One Linux DMA port's TX submission |
| `dma:rx` | One Linux DMA port's blocking RX worker, including wait for Darwin and return transfer |
| `dma:transact` | One Linux DMA port's complete TX/RX transaction |

The per-port `dma:*` stages exist only for `LinuxDma`. `MockDma` emits `node:dma_round`, which is a
protocol/control-flow measurement and is not hardware performance evidence.

## Measurement limits

- Durations are nested and must not be added blindly. For example, `node:execute` contains
  `node:dma_round`, and `dma:transact` contains TX and RX work.
- `dma:rx` includes driver blocking time, chip execution/NoC propagation, and the return path. The
  existing hardware interface does not expose a timestamp for pure Darwin compute time.
- Unix timestamps correlate processes but may move with wall-clock adjustment. Both
  `timestamp_monotonic_ns` and `duration_us` use a monotonic clock within each process; the former
  is process-relative and must not be directly compared between PIDs.
- Tracing records counts and identifiers, not weights, state flits, or individual input spikes.

The Host-side join from RuntimeOS `spk_id` to `request_id` is documented in the Cluster repository's
`docs/UNIFIED_TRACING.md`.
