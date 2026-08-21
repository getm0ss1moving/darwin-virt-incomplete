# DPK Corpus Compatibility

This repository includes a deterministic single-board compatibility scanner:

```bash
cargo run --offline -- dpk-corpus-scan \
  /home/yjr/work/darwin \
  docs/evidence/20260802-dpk-corpus.json \
  /tmp/darwin-dpk-corpus-work
```

For every `.dpk` and every deployment config in the archive, it performs:

1. archive discovery and selective extraction;
2. grid, input/output metadata, reset metadata, and every `hardware-*.bin` parse;
3. exact-mask placement against the top, right, bottom, and left DMA edges;
4. capture-free bundle generation for each legal placement;
5. the generated `NodeReset -> Deploy -> SetTickLen -> Reset -> Write -> SPK ->
   optional Read -> release Write -> Destroy` sequence against the real Rust Node state machine
   with `MockDma`;
6. reply parsing and output decoding.

Deployment configs are keyed by a SHA-256 over the files that affect generated wire. Repeated DPKs
remain visible as individual rows, while expensive edge validation is reused for identical configs.

## 2026-08-02 workspace scan

The scan found 1,812 archives and 1,862 configs. Most are generated placement probes under
`darwin3-performance-lab`; content hashing reduced the corpus to 38 distinct deployment configs.

| Metric | Result |
|---|---:|
| Archive discovery | 1,812 / 1,812 |
| Config parse | 1,853 / 1,862 |
| Legal edge placements | 5,893 / 7,412 |
| Bundle + mock lifecycle | 3,607 / 7,412 |
| Runnable on at least one edge | 1,223 configs / 10 unique configs |
| Compatible on all four edges | 0 |

Zero four-edge-compatible configs does not mean that no model runs. Darwin big/small core column
types constrain horizontal relocation, and direct axon routing uses a four-bit sign-magnitude
distance. A model can therefore be valid at its compiled/nearby ingress while failing a distant
edge. The full matrix records the exact first failing stage for each edge.

Important findings:

- DVS 77-core and fanout 97-core configs complete deployment and inference lifecycle on at least
  three edges.
- ResNet 59-core configs complete on left/right placements but exceed direct source distance on
  top/bottom placements.
- 480-core brain demos legally occupy the full 24-column array after correcting the allocator from
  an unsupported 527-core assumption to 575 allocatable cores. Bundle generation then exposes the
  actual missing feature: relay routing for distances beyond 15 cores.
- Legacy MNIST configs have empty stack-bottom reset writes and no current output-terminal/readback
  metadata. Empty reset writes are valid; output reconstruction remains a separate compatibility
  gap.
- Nine generated probes have an empty input map and stop at config validation.

Machine-readable evidence is in
[`evidence/20260802-dpk-corpus.json`](evidence/20260802-dpk-corpus.json). The generated per-archive
matrix is in [`evidence/20260802-dpk-corpus.md`](evidence/20260802-dpk-corpus.md).
