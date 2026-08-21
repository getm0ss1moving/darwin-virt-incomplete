# Official Cluster / Rust Cluster Wire Differential Gate

## Purpose

`wire-diff` compares the Node-facing `DrwMessage` stream emitted by the official Cluster with a
stream emitted by `darwin-cluster-rs`. It is deliberately stricter than the earlier Node capture
shape check: the Gate proves that a different runtime request-ID allocation and nondeterministic
READ return order do not hide a changed deployment, input spike stream, or neuron state.

Expected input layouts are:

```text
official-capture/
  commands/*.bin
  data-replies/*.bin

rust-records/
  000000-request.bin
  000000-reply.bin
  ...
```

The default Gate requires at least one exact Deploy request, one exact SPK request, and one
semantically equal READ reply. A mismatch is written to the JSON report and causes a non-zero exit.

## Normalization Boundary

The comparator normalizes only fields that are not model semantics:

1. Leading Type 9 `NodeReset` messages are excluded and counted. The official 2026-07-29 capture
   contains one process-start reset while the Rust Cluster task capture begins at Deploy.
2. Requests are aligned by task command order. Baseline and candidate request IDs must form a
   consistent one-to-one mapping. The task IDs encoded in bits 50-62 must also form a one-to-one
   mapping.
3. The explicit task ID in a Destroy body follows that established task mapping.
4. Replies must carry the mapped ID of their corresponding request.
5. A READ reply is parsed into unique keys `(dma_port, route, address)` and values
   `(value_hi, value_lo)`. Each record remains an indivisible four-flit unit; only record arrival
   order is ignored. The per-port `0xffffffff` terminator is validated and removed.

The comparator does **not** normalize command type, error code, board/node ID, DMA port, placement,
Deploy payload, SPK tick/flit payload, READ address, or READ value. Deploy and SPK request bodies and
all deterministic reply bodies must therefore be byte-exact. A changed model flit or state value
fails the Gate.

The four-flit READ record boundary is not inferred by sorting arbitrary words. In the controlled
fanout capture, 2,048 requested neuron-state addresses return 8,192 data flits plus one terminator:

```text
route, returned_address, value_hi, value_lo
```

The returned address advances in the same 8-byte wire encoding used by the READ request. Duplicate
`(port, route, address)` records and partial records are rejected.

## Run

```bash
cargo run --offline --bin darwin-cluster-lab -- \
  wire-diff \
  /tmp/darwin-snn-official-capture-20260729 \
  /tmp/darwin-rust-cluster-record-host-20260729 \
  /tmp/darwin-official-rust-cluster-wire-diff.json
```

Successful output from the retained single-board captures is:

```text
status=pass requests=37/37 deploy_exact=2 spk_request_exact=8
spk_reply_exact=8 read_semantic=8/8 read_records=16384 task_maps=1
```

## 2026-08-03 Result

This run is an offline differential over the retained 2026-07-29 hardware captures. It is not a
new hardware run.

| Check | Result |
|---|---:|
| Official task commands after startup reset | 37 |
| Rust Cluster task commands | 37 |
| Request payloads exact after identity normalization | 37/37 |
| Deploy request bodies exact | 2/2 |
| SPK request bodies exact | 8/8 |
| SPK reply bodies exact | 8/8 |
| READ semantic states equal | 8/8 |
| READ records compared | 16,384 |
| READ raw bodies exact | 0/8, expected due to asynchronous order |
| Task identity mapping | official 1 -> Rust 2 |

As a negative control, one byte in the first candidate READ value was changed without changing its
address or message shape. The Gate exited non-zero and reported exactly one changed value:

```text
baseline_records=2048 candidate_records=2048 missing=0 extra=0 changed_values=1
```

Machine-readable provenance and results are in
[evidence/20260803-official-rust-wire-diff.json](evidence/20260803-official-rust-wire-diff.json).

## Claim Boundary

This closes the single-board, same-placement normal-path differential Gate for the controlled
97-core fanout workload. It does not establish equivalence for Tensor commands, multiple boards,
fault replies, a changed placement, or models absent from the DPK corpus. Those require their own
captures and semantic decoders.
