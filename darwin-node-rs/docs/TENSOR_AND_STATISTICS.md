# Tensor 与统计命令

更新日期：2026-08-03。

本文整理 Type 12、13、15、16 的方向、状态机、实现范围和测试证据。Type 14
`NodeConfig` 属于配置路径，本轮只保留严格 body parser，不执行配置。

## 1. 命令方向

| Type | 名称 | 方向 | 当前实现 |
|---:|---|---|---|
| 12 | TensorComputationGraphDeploy | Cluster -> Node | graph cache、channel 校验 |
| 13 | Tensor | Cluster -> Node -> DMA -> Node -> Cluster | 单板终端执行和 Type 13 reply |
| 15 | ExportScheduledTask | Node -> manage endpoint | exact wire exporter |
| 16 | ExportFiredSpike | Node -> manage endpoint | SPK 统计生成和 exact wire exporter |

Type 15/16 不是入站控制命令。Rust runtime 不会把它们送进 DMA；它们描述 Node 已执行
的调度和事件信息。

## 2. Type 12/13 生命周期

Type 12 body：

```text
u32 input_channel
u32 output_channel
u32 target_count
repeat target_count:
    u32 ip
    u32 port
    u16 board_id
    u16 node_id
```

Type 13 body：

```text
u32 data_length             # 后续 u32 word 数，不是字节数
u32 data[data_length]
```

单板终端状态机：

```text
Type 3 Deploy 建立 task
  -> Type 12 缓存 graph
  -> Type 13 校验 task/graph/空 target/非空输入
  -> AXI[47] = 1
  -> graph.input_channel 上 raw u32 DMA，不添加 FLIT transaction frame
  -> 接收到 0xbb000001，剥离 marker
  -> AXI[47] = 0
  -> cmdtype=13 reply: output word count + words
```

即使 Tensor DMA 失败，backend 也会尝试恢复 `AXI[47]=0`；DMA 失败和恢复失败同时发生
时会保留两项错误。当前不实现非空 target 对应的跨 Node 转发，避免把单板结果误当成
完整 computation graph 语义。

## 3. Type 15/16 wire

Type 15 的唯一 request ID：

```text
low32  = cluster_id
high32 = (node_id << 16) | board_id
```

body 为 `u64 scheduled_time, u32 count, u32 task_id[count]`。内部 task 0 被过滤；过滤后
没有 task 时 exporter 返回不发送。

Type 16 的唯一 request ID：

```text
low32  = cluster_id
high32 = (spike_type << 24) | (node_id << 16) | board_id
```

因为 `spike_type` 占用最高字节，Type 16 只能编码 8-bit node ID。body 以 `u32 count`
开头，随后每个 24 B group 为：

```text
u32 task_id
u64 fired_time
u32 tick_length
u32 tick
u32 spike_count
```

当前官方调用使用 `spike_type=0`，统计的是 SPK 输入事件，不是芯片输出 spike：

```text
spike_count = sum(each DMA unit's dma_flits_length >> 1)
```

每个输入事件由两个 u32 flit 表示。右移在每个 unit 上分别进行，因此 unit 的奇数尾词
不会跨 unit 配对。`tick` 从 1 开始跨 SPK 累计，仅在完整 SPK 成功后提交；
`tick_length=((tick_flit & 0x00ffffff)+1)/50000`，单位为毫秒。

## 4. 测试覆盖与边界

已覆盖：

- Type 12/13/15/16 严格长度检查和 round trip。
- Type 13 `data_length` 声明与实际 u32 word 数不一致时拒绝。
- Type 12 graph cache、channel `0..=7`、缺 graph、空输入和跨 Node target 拒绝。
- Tensor DMA phase 使用 raw words、Tensor marker 和 mode 1，并恢复 mode 0。
- Type 13 成功与错误 reply 都保持 `cmdtype=13`。
- Type 15/16 固定 word fixture 与官方 packer 布局一致。
- Type 16 多 DMA unit 的逐 tick event count、tick length 和跨请求累计 tick。

尚未覆盖：

- 真实 Tensor App 在 Darwin 上的 Type 12/13 capture 和 HIL。
- `output_channel` 与 `9219` 跨 Node Tensor forwarding。
- Type 14 `sys_running_mode` 驱动的 Type 15/16 自动 manage socket 发送。
- 官方 manage consumer 对 Rust Type 15/16 的 live 接收验证。

因此当前结论是“单板终端 Tensor 和统计 wire 离线实现完成”，不是“官方 Node
Type 12-16 已全部真机替代”。
