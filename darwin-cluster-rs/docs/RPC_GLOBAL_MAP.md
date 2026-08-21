# RuntimeOS Global Neuron Map Compatibility

`task_create.global_neuron_id_map` translates compiled global neuron IDs to the condensed IDs used
by RuntimeOS. The installed `sys_os_api` has three wire forms:

| Form | SDK condition | RPC representation |
|---|---|---|
| Inline | Python dictionary is smaller than 500 MB | JSON object in `args` |
| Local file | Dictionary is at least 500 MB and API self/target IDs are equal | JSON filename string in `args` |
| Sliced file | Dictionary is at least 500 MB and API self/target IDs differ | Repeated `task_create`; filename, `slice_count`, and `slice_id` in `args`; one file slice in each body |

For sliced transfer, every non-final request returns `status=0` without creating a task. The final
slice parses the assembled JSON and performs one `task_create`.

The Rust RPC implementation now accepts all three forms. Slice assembly enforces:

- one-based, strictly ordered slices;
- stable app/model/offset/tick identity and slice count;
- non-empty bodies, at most 32 concurrent uploads, and at most 8 GiB per map;
- generated temporary paths rather than client filenames;
- cleanup after completion, parse failure, size failure, or RPC session drop.

Local-file mode reads the named file but does not remove it, matching SDK ownership. Parsing uses a
streaming JSON reader for the file bytes; the resulting task map remains in memory because task
creation and bidirectional output translation require random lookup.

## Real-model evidence

The probe below runs the unmodified RuntimeOS model loader with a recording API client. It does not
open Cluster, Node, or DMA:

```bash
/home/yjr/work/darwin/.venv/bin/python \
  tests/runtime_os_call_probe.py \
  /home/yjr/work/darwin/experiments/default_models_20260528/artifacts/models/resnet/config/bin/cifar10 \
  --global-map-output /tmp/resnet10-cifar10-global-map.json

cargo run --offline -- global-map-inspect \
  /tmp/resnet10-cifar10-global-map.json
```

The real ResNet config produced 18,432 entries, original range `0..=25599`, condensed range
`0..=18431`, and a canonical 235,829-byte JSON document with SHA-256
`c6002b53c7fe50b33f1c512bcc4bf5bf24a54946480e10396275f7b75a0647cd`. Rust parsed the same
entry count and ranges.

No local DPK naturally reaches the SDK's 500 MB branch, so file/slice conformance cannot honestly be
claimed as a naturally triggered app run. The exact SDK wire shape is covered by RPC tests for local
files, ordered slices, final-only task creation, and out-of-order rejection. A forced SDK-threshold
or genuinely larger model remains the hardware-independent end-to-end gate.

The machine-readable evidence summary is
[`evidence/20260802-resnet-global-map.json`](evidence/20260802-resnet-global-map.json).
