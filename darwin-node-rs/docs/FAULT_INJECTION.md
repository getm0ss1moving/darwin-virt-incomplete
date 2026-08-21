# Node Fault Injection Matrix

`FaultInjectDma<B>` wraps any `DmaBackend` and consumes one-shot faults selected by DMA phase,
physical port, and TX/RX stage. The test suite uses `MockDma` underneath it, so no fault test opens
or modifies Darwin hardware.

## Covered matrix

| Injected point | Expected wire code | Runtime behavior | Recovery result |
|---|---:|---|---|
| Deploy TX timeout, port 2 | 7 `Timeout` | failed Deploy is not committed; later hardware commands are fenced | Type 9 succeeds, clears fence, subsequent Read reaches DMA |
| SPK RX timeout, port 2 | 7 `Timeout` | post-failure cleanup runs; Disable is attempted; task parity is not advanced | Type 9 clears task/fence; subsequent Read succeeds |
| two-port Read, RX `ERROR` on port 3 | 6 `StepError` | the logical round fails as a unit; no partial result is committed | Type 9 restores execution |
| pre-SPK AXI synchronization write | 6 `StepError` | Disable is attempted; later commands do not reach DMA | Type 9 restores execution |
| reply ZMQ peer loss | no reply can be delivered while disconnected | command loop blocks, recreates PUSH, and retries the same reply; hardware recovery is unchanged | actual IPC peer rebind/reconnect succeeds |

Every DMA/AXI case parses a full request, executes `NodeRuntime`, encodes the official-shaped error
reply, and verifies the error field and request IDs. The next command is checked against the
underlying round count to prove that the recovery fence stopped hardware access. A successful Type 9
then clears the fence and an additional Read proves that execution resumed.

Linux proxy status handling is also tested independently: status `2` becomes `TxTimeout` or
`RxTimeout` according to the ioctl path, and status `3` retains `DMA TX` or `DMA RX` in its error
detail. The runtime maps both directional timeout variants to wire code 7.

## ZMQ boundary

The Node cannot report `NetworkError=5` over the reply PUSH socket while that socket has no peer.
Treating the failure as a DMA error would be wrong because the command may already have completed on
Darwin. The service therefore:

1. creates the data PUSH socket with `ZMQ_IMMEDIATE=1`, so loss of every downstream pipe eventually
   causes send timeout instead of silently queueing indefinitely;
2. records `node:reply_transport outcome=retry` with `error_code=5` diagnostic context;
3. blocks the command loop, recreates the socket, and retries the exact same encoded reply;
4. records `outcome=recovered` and then accepts the next command;
5. leaves the hardware recovery fence untouched.

The dynamic libzmq test uses a real IPC PUSH/PULL endpoint: send without a peer fails, the first peer
receives a message, peer removal is detected, and a replacement peer receives the post-reconnect
message. It requires an available libzmq and local IPC permission.

## Run

```bash
cargo test --all-features --test fault_injection
DARWIN_NODE_RS_LIBZMQ=/path/to/libzmq.so.5 \
  cargo test --all-features immediate_push_detects_peer_loss_and_reconnects -- --nocapture
```

Machine-readable results are in `docs/evidence/20260802-node-fault-injection.json`.

## Evidence boundary

These tests establish Rust state-machine behavior, error-reply encoding, and transport retry policy.
They do not prove how the physical DMA proxy, Darwin chip, or official Node behaves under an
electrical/driver timeout. Hardware qualification still requires a controlled exclusive board
window, per-port fault mechanism, official/Rust captures, and post-Type-9 SNN inference.
