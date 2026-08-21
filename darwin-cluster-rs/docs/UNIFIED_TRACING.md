# RuntimeOS to DMA Unified Tracing

The Rust Cluster and Node share the opt-in `darwin.trace.v1` JSONL schema. It gives one causal path
from RuntimeOS RPC through task scheduling and `DrwMessage` transport to Node/DMA execution without
changing the official RPC or Node wire formats.

## Correlation chain

No single identifier exists at every layer. The bridge is the Cluster inference event:

```text
RuntimeOS task_input_spike / task_output_spike
  (task_id, spk_id)
       |
       v
cluster:inference
  (task_id, spk_id, request_id)
       |
       v
cluster:node_send / node_receive
node:command_decode / execute / reply_send
node:dma_round
dma:tx / rx / transact
  (task_id, request_id; DMA events also carry phase and port)
```

Use `(task_id, spk_id)` at the App/RuntimeOS boundary and the 64-bit hexadecimal `request_id` below
Cluster. `rpc_call_id` is retained for diagnostics but is not assumed to be globally unique; the
installed SDK commonly sends `0`.

## Cluster stages

| Component/stage | Boundary |
|---|---|
| `app_rpc:dispatch` | Complete RuntimeOS RPC handling, including a blocking output wait |
| `cluster:placement` | create-time core allocation |
| `cluster:bundle_prepare` | DPK config conversion or content-addressed cache lookup |
| `cluster:deploy_queue` | wait in the single-board worker queue before deployment starts |
| `cluster:deploy` | complete Node deployment lifecycle for one task |
| `cluster:inference_queue` | wait before a task's inference starts |
| `cluster:spike_encode` | tick/global-neuron events to exact SPK `DrwMessage` |
| `cluster:node_send` | submit one Node request |
| `cluster:node_receive` | wait for and validate one Node reply |
| `cluster:spike_decode` | Node SPK reply to output ticks/global IDs |
| `cluster:tick_domain_demux` | Physical TickDomain output to member-owned logical output ticks |
| `cluster:inference` | complete inference and the `spk_id` to `request_id` bridge |

The Python encoder runs before `task_input_spike` reaches Cluster, so `app_rpc:dispatch` does not
measure that encoder. An App may report its own encode/decode timing, as the persistent-stream DVS
benchmark does. See the Node repository's `docs/TRACING.md` for Node and DMA stages.

Every Rust event also includes a process-relative `timestamp_monotonic_ns`. Use it with `pid` for
ordering within Cluster or Node; retain `timestamp_unix_ns` for cross-process correlation. Stage
`duration_us` values are monotonic measurements and remain the latency source of truth.

## Use

Both processes can append to one destination:

```bash
export DARWIN_TRACE_JSONL=/tmp/darwin-full.jsonl
darwin-node-lab serve-linux ...
darwin-cluster-lab rpc-serve-recipes-apps ...
```

The DVS RuntimeOS conformance runner configures both child processes and checks every inference join:

```bash
tests/dpk_runtime_stream_conformance.py \
  --cluster-binary target/debug/darwin-cluster-lab \
  --node-binary ../darwin-node-rs/target/debug/darwin-node-lab \
  --dpk /path/to/dvsgc81_persistent_stream_benchmark.dpk \
  --recipe-config /path/to/dvsgc-compiled-config \
  --fixed-offset 0 11 \
  --input-edge bottom \
  --input-dma-port 3 \
  --preferred-task-id 2 \
  --trace-output /tmp/darwin-full.jsonl \
  --output /tmp/darwin-full-report.json
```

The trace destination must not already exist. This catches accidental mixing of separate runs.

## 2026-08-02 conformance result

The runner used the unmodified Python DPK/RuntimeOS stack, Rust Cluster, Rust mock Node, and the
77-core persistent DVS package. It exercised one 55-tick request, 50 stateful one-tick requests, and
five stateful 10-tick requests (the final requests include drain ticks).

- 976 valid JSONL events from two Rust processes.
- 67 distinct wire request IDs and 56 distinct inference `spk_id` values.
- 56/56 inference records joined both App RPC directions to the corresponding Node request.
- Zero missing joins and zero error events.
- Stateful chunk sizes 1 and 10 remained bit-exact with the one-shot mock output.

Machine-readable stable evidence is in
`docs/evidence/20260802-unified-trace-conformance.json`. The raw trace is deliberately not committed:
timestamps, PIDs, and host scheduling durations are run-specific.

This is a correlation and protocol-flow result, not Darwin latency evidence. Mock DMA returns empty
output and emits no per-port `dma:*` event. A hardware run with `LinuxDma` is required for TX/RX/flit
timing, and even then RX includes driver, chip, NoC, and return-path time rather than pure compute.
