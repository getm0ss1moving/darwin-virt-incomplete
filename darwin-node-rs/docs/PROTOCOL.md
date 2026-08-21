# Darwin Node 协议审计

更新时间：2026-08-04。

证据来自带 DWARF 的 ARM `DarwinOS-Node`、`dma_proxy*.ko`、`axi-regs.ko`、
反汇编、真实 ZMQ wire、Node 日志和单芯片实测。本文把已验证事实和仍需分析的
部分明确分开。

## 1. 边界和实际数据路径

```text
DPK (ZIP)
  -> Host App Python
  -> RuntimeOS / Cluster
       解包、core 分配、地址重定位、展开 hardware-*.bin、生成 flit
  -> ZMQ DrwMessage
  -> Node ARM
       task cache、DMA framing、tick sync、输入输出转发
  -> dma_proxy + axi-regs
  -> FPGA DMA
  -> Darwin NoC / neuron cores
```

因此“绕过”有三个层次：

1. **绕过官方 Node**：保留 Cluster，由 Rust Node 消费 Cluster 生成的 wire。
   97-core 完整 SNN 已真机通过。
2. **绕过 Cluster 执行面**：Host 直接重放已经生成的 wire 给 Rust Node。
   Cluster 停止后的完整部署和 8 次推理已通过。
3. **从 DPK 绕过 Cluster**：单板路径已实现 ConfigBlock 展开、output axon relocation、
   Deploy/生命周期 flit、input/output metadata、RuntimeOS RPC、ZIP loader、exact-mask
   allocator、动态 placement 和多任务；任意编译器语义、多 Node 和跨 Node Tensor
   仍未完成。Type 12/13 的单板终端 Tensor 路径已离线实现，尚无真实 Tensor App HIL。

测试 DPK 为 `654,014 B`，但两段 Deploy wire 为 `5,211,520 B` 和
`2,529,632 B`。这直接说明 DPK 内 binary 不能原样写入 DMA。

## 2. Cluster 与 Node 的 ZMQ 协议

| 方向 | socket | 动作 | 单板默认端点 |
|---|---|---|---|
| Cluster -> Node | `ZMQ_PULL=7` | Node bind | `172.31.111.35:9217` |
| Node -> Cluster data | `ZMQ_PUSH=8` | Node connect | `172.31.111.37:49227` |
| Node -> Cluster manage | `ZMQ_PUSH=8` | Node connect | `172.31.111.37:49228` |
| Node 间同步管理/数据 | 独立端口 | 尚未实现 | `9218/9219` |

每个入站 ZMQ message 就是一条小端 `DrwMessage`，没有 JSON、protobuf 或额外
长度前缀。

### DrwMessage header

| offset | 字节 | 字段 | 语义 |
|---:|---:|---|---|
| 0 | 8 | `total_length` | wire size - 8，不包含自身 |
| 8 | 4 | `request_id_num` | request ID 数量 |
| 12 | 4 | `cmdtype` | `CmdType` |
| 16 | 4 | `error_code` | 错误码 |
| 20 | 4 | `board_node_id` | board/node 标识 |
| 24 | `8*N` | `request_id[]` | 首项用于命令和 task 关联 |
| `24+8*N` | 变长 | body | 按命令类型解释 |

task ID 提取与官方实现一致：

```text
task_id = (request_id[0] >> 50) & 0x1fff
```

### CmdType 支持状态

| 值 | 名称 | Rust 状态 |
|---:|---|---|
| 0 | SPK | 已真机执行 |
| 1 | READ | 已真机执行 |
| 2 | WRITE | 已真机执行 |
| 3 | DEPLOY | 已真机执行，支持多段累积 |
| 4 | RESET | 已真机执行 |
| 5 | SET_TICK_LEN | 已解析；逐 port 覆盖并抑制重复硬件写入 |
| 6 | HEARTBEAT | 88 B 官方 fixture 可完整解码/重建，已通过 Cluster 注册 |
| 7 | DESTROY | task/body 校验和删除已实现 |
| 8 | NODE_REPLY | 普通 data reply 已实现 |
| 9 | NODE_RESET | 空 body/reply 与物理 reset 已完成；驱动重装、DMA reopen、51-flit 初始化真机通过 |
| 10-11 | NODE_REBOOT/SHUTDOWN | enum 已知，未实现 |
| 12 | Tensor graph deploy | body、task graph cache 和 channel 校验已实现；无 Tensor App HIL |
| 13 | Tensor | 单板终端 DMA 状态机和 Type 13 reply 已实现；跨 Node 转发未实现、无 HIL |
| 14 | NodeConfig | 固定 16 B body 已解析；执行未实现 |
| 15 | Schedule export | 官方 request ID/body ABI 和导出器已实现；未接自动 manage 上报 |
| 16 | Fired-spike export | 官方 request ID/body ABI、SPK 逐 tick 统计和导出器已实现；未接自动 manage 上报 |
| `0x80000001` | RustNodeStatus | Rust-to-Rust 私有只读扩展；v2 部署身份对账已通过真机，不属于官方协议 |
| `0x80000002` | RustDeployBatch | Rust-to-Rust 私有 Deploy 批次；双 DMA 真机通过，不属于官方协议，端到端默认关闭 |
| `0x80000003` | RustDeployStream | Rust-to-Rust 私有有界 Deploy 流；Begin/Data/Commit/Abort 和双 DMA 真机通过 |
| `0x80000004` | RustCachedDeploy | Rust-to-Rust 私有内容寻址 Deploy 引用；预解析热缓存真机平均 `330.09 ms` |

官方 Type 9 的成功回复仍使用 `cmdtype=9`，不是通用的 Type 8。Rust 已按此
行为兼容，44 字节回复与官方抓包逐字节一致。

### Heartbeat, Type 6

官方 packed 结构把第一个 8 B request ID 同时作为 heartbeat 结构的开头；因此
`DrwMessage` header 后实际还有 56 B heartbeat tail，整包固定为 88 B：

```text
u32 total_cores
u32 remaining_cores
u16 board_id
u16 node_id
u8  control_ip[4]
u8  control_mac[8]
u8  high_speed_ip[4]
u8  high_speed_mac[8]
u16 receiver_port
u8  node_x, node_y, chip_x, chip_y, core_x, core_y
u8  io_channels[8]
u8  io_channel_count
u8  reserved[3]
```

Rust 不再按固定 offset 盲改端口，而是完整解析、只修改 `receiver_port` 后重新编码。
官方 fixture 可以逐字节重建；心跳 socket 失败后会重连，不再永久退出心跳线程。

## 3. 命令 body

### CommonBody

```text
u64 common_body_bytes_length   // 包含自身，从 CommonBody 起点计算
u32 dma_port_num
repeat dma_port_num:
    u64 dma_flits_length       // 32-bit flit 数，不是字节数
    u32 dma_port
    u32 flits[dma_flits_length]
```

官方 `operator++` 的指针运算为：

```text
next_common = current + common_body_bytes_length
next_unit   = current + (dma_flits_length + 3) * 4
```

### SPK, Type 0

```text
u64 spk_total_length
u32 spk_tick_num
DrwMsgCommonBody tick_body[spk_tick_num]
```

每个 `tick_body` 是一个逻辑时间步，可包含多个 DMA port。时间步边界不是靠
多次 ioctl 表达，而是在一个聚合 DMA stream 内插入控制 flit。

### DEPLOY, Type 3

```text
DrwMsgCommonBody task_enable_flits
DrwMsgCommonBody task_disable_flits
DrwMsgCommonBody task_deploy_flits
u32 sync_target_num
NodeSyncTarget sync_target[sync_target_num]
```

`NodeSyncTarget` 固定 20 字节：`u32 ip, u32 port, u16 board_id,
u16 node_id, u8 dma_port[8]`。同一 task 可以收到多条 Type 3；Node 立即发送
deploy flit，但按 port 累积 enable/disable flit，供后续 SPK 使用。

### DESTROY, Type 7

body 是一个 `u32 task_id`。官方和 Rust 都不会因为 Destroy 本身再发送一轮
配置 DMA。

### SET_TICK_LEN, Type 5

body 是 `CommonBody`，但约束比普通 DMA 命令更严格：至少一个 port unit，且每个
unit 必须恰好包含一个 flit。任务内保存 `port -> tick_flit`，同一 port 后到值覆盖
旧值。Executor 另有全局 `port -> 当前硬件值`，SPK 前只发送发生变化的 port。

### NODE_RESET, Type 9

请求 body 必须为空。成功回复固定沿用 Type 9，包含空 `CommonBody`，单 request ID
时整包为 44 B。它不是 task 级 Type 4 RESET；Type 9 重置整个 Node/芯片运行环境。

### RustNodeStatus, `0x80000001`

这是 Rust Cluster/Rust Node 之间的私有诊断扩展，不属于官方 Type 0-16 协议，不能发给
官方 Node。请求 body 为空；成功回复沿用同一私有 cmdtype。当前编码为 format v2，解析器
继续接受没有部署摘要的 v1：

```text
u32 format_version                 # 2
u32 flags                          # bit 0: recovery required
u64 runtime_epoch                  # Node 进程实例，不随 Type 9 改变
u32 current_time_parity
u32 task_count
repeat task_count:
    u32 task_id
    u32 successful_deploy_commands
    u32 task_time_parity
    u32 sync_target_count
    u32 tick_port_count
    u32 identity_flags             # bit 0: deployment digest present
    u8  deployment_digest[32]      # 无摘要时为全 0
    repeat tick_port_count:
        u32 dma_port
        u32 tick_length_flit
```

部署摘要是带 domain 的 SHA-256 链。每次成功 Type 3 才提交下一环，覆盖 task ID、
board/node ID、Deploy 顺序、前一摘要、body 长度和完整 Deploy body；会在不同生命周期中
变化的 RPC 低位 request counter 被有意排除。Cluster 从 bundle 中按同一算法计算期望值，
并在任何 Deploy DMA 前先 fsync 到 WAL。失败的 Deploy 不提交 Node 候选摘要。

查询绕过 recovery lock，且不调用 DMA backend。单 request ID、空 task 表的 reply 仍为
56 B；v2 下一个 task、一个 tick port 为 120 B，旧 v1 对应 84 B。真实 77-core DVS 的
两段 Deploy 在 Cluster 退出后由新进程读回，Node 与 WAL 摘要均为
`ee2ae19caa7780f06ba3769c6121d77abc32e5ec683898b3dcaa47228f64eb37`；篡改 WAL 的
对照被判为 identity mismatch。Type 9 后相同 epoch 返回空表。

摘要证明“Node 接收的有序部署字节与 WAL 一致”，不证明神经元瞬时状态、pending
output、Host codec 或 RuntimeOS session ownership 一致，因此不能直接用于无损 adopt。
Node 的 reply PUSH endpoint 固定，诊断方必须在正常 Cluster 停止后接管该地址。

### RustDeployBatch, `0x80000002`

这是 Rust Cluster/Rust Node 之间的私有批量部署扩展，官方 Node 不支持。请求与成功
回复都沿用 `cmdtype=0x80000002`，body 使用相同的有界 envelope：

```text
u32 format_version                 # 1
u32 message_count                  # 2..8
repeat message_count:
    u64 wire_length
    u8  nested_drw_message[wire_length]
```

请求的每个 nested message 必须是完整 Type 3 Deploy；回复的每个 nested message 是对应
的官方 Type 8 NodeReply。解析器要求长度精确匹配、child 与 envelope 的 board/node ID
一致、child reply identity 不重复。Node 在同一 DMA port 发生冲突时按原顺序回退；端口
两两不相交时先构造全部候选 task，再执行一个多端口 DMA round，round 失败不会提交任一
候选 task。body parser 直接借用 ZMQ 入站 buffer，不再复制每个 child wire；Deploy flit
也从解析结果移入 DMA transfer，避免此前的一次完整 flit clone。Rust Cluster 的 encoder
直接把 header、entry length 和 child 写入最终 outer wire，不再先生成完整 body 后二次
复制；该最后一项是 HIL 后完成的内存路径优化，尚未单独复测收益。

2026-08-04 的两个 97-core、DMA2/DMA3 真板测试证明协议与 task 状态正确，但它不是当前
端到端最快路径：严格串行、普通 send-all、显式 batch 平均分别为 `2176.25 ms`、
`1965.99 ms`、`1996.34 ms`。显式 batch 把纯 DMA 从约 `434.16 ms` 降到
`231.53 ms`，但必须先收齐 10.4/5.1 MB envelope，失去了网络接收与第一路 DMA 的流水
重叠。因此 Rust Cluster 默认不发送该私有命令；它只作为确定性的双 DMA 实验能力，下一步
需要流式/分块 Deploy 或 Node 侧内容缓存。

### Type 12/13：Tensor 单板终端路径

Type 12/13 是 Cluster 发给 Node 的执行命令。字段布局来自官方 ARM binary 的 DWARF、
反汇编和官方 Cluster packer；Rust 已实现单板终端节点，但没有真实 Tensor App capture
和真机验证。

```text
Type 12 TensorComputationGraphDeploy body:
  u32 input_channel
  u32 output_channel
  u32 target_count
  repeat target_count:                       # 12 B
    u32 ip, u32 port, u16 board_id, u16 node_id

Type 13 Tensor body:
  u32 data_length                            # 后续 u32 word 数
  u32 data[data_length]
```

Type 12 必须引用已有 Type 3 task，输入/输出 channel 必须位于协议允许的 `0..=7`，
并替换该 task 的 Tensor graph cache。当前单板实现只执行 `target_count == 0` 的终端
节点；非空 target 表示还需要 `9219` 跨 Node Tensor 转发，Type 13 会在 DMA 前明确
拒绝。`output_channel` 会被保留，但在终端路径中，同步 DMA 回复由 `input_channel`
对应的 RX 返回；它的跨 Node 用途尚未实现。

Type 13 的单板执行顺序为：

```text
1. 查找已部署 task 和 Type 12 graph
2. AXI register[47] = 1                       # Tensor transmit mode
3. 在 input_channel 发送原始 data words       # 不加 FLIT transaction frame
4. 接收并去掉 0xbb000001 结束 marker
5. AXI register[47] = 0                       # 即使 DMA 失败也尝试恢复 FLIT mode
6. 回复 cmdtype=13：u32 output_word_count + output words
```

`data_length` 已由官方 Cluster `ExportTensorMsgBody` packer 确认为后续 32-bit word 数，
解析器会拒绝声明值与实际 body 不一致的消息。当前测试覆盖 graph cache、DMA channel、
raw word、marker/mode/frame 规则、Type 13 成功/错误 reply，以及缺 graph、空输入、非法
channel 和跨 Node target；这些仍是 mock/pure test，不是真机 Tensor 证据。

### Type 14：NodeConfig

```text
u32 config_type, port, ip, cluster_id
```

固定 16 B body 已严格解析。本轮按范围暂不实现配置执行。

### Type 15/16：Node 管理面统计导出

Type 15/16 不是 Cluster 发给 Node 的执行命令，而是 Node 发往 manage endpoint 的
出站统计。身份字段位于唯一的 8 B request ID；它们不是 body 的重复前缀。

```text
Type 15 request_id:
  low32  = cluster_id
  high32 = (node_id << 16) | board_id

Type 15 body:
  u64 scheduled_time
  u32 task_count
  u32 task_id[task_count]

Type 16 request_id:
  low32  = cluster_id
  high32 = (spike_type << 24) | (node_id << 16) | board_id

Type 16 body:
  u32 group_count
  repeat group_count:                         # 24 B
    u32 task_id
    u64 fired_time
    u32 tick_length
    u32 tick
    u32 spike_count
```

Type 15 与官方行为一致地过滤内部 task 0，并在过滤后为空时不发送。Type 16 的 request
ID 高字节被 `spike_type` 占用，因此该格式只能编码 8-bit `node_id`，Rust 会拒绝更宽
的值。当前官方 Node 在 SPK 输入路径使用 `spike_type=0`；名称虽然是 fired spike，
实际统计的是输入事件：每个事件占两个 32-bit DMA flit，所以每 tick 的
`spike_count = sum(unit.dma_flits_length >> 1)`。

`fired_time` 是该 SPK 命令生成统计时的 Unix 毫秒时间；同一命令的各 tick 共用该值。
`tick_length` 是从 Type 5 首个 flit 还原的毫秒值：
`((flit & 0x00ffffff) + 1) / 50000`。`tick` 是 task 的累计调度 tick，从 1 开始，只有
SPK 全流程成功后才推进累计值。

Rust 已提供精确 Type 15/16 exporter、request ID 身份解码和 SPK 结构化统计；测试用
固定 word fixture 对照官方 packer 布局。自动发送到 manage socket 尚未开启，因为
官方发送策略受 Type 14 `sys_running_mode` 控制，而该配置路径按本轮范围暂缓。

### RustDeployStream，私有 Type `0x80000003`

该协议只用于 Rust Cluster -> Rust Node，不属于官方 ABI。共同前缀为：

```text
u32 format_version       // 1 legacy, 2 current
u32 operation       // 1 Begin, 2 Data, 3 Commit, 4 Abort
u64 stream_id
```

Begin 声明 2..8 个 Deploy child 的 request IDs、board/node、完整 enable/disable
`CommonBody`、每个 Deploy DMA unit 的 port/flit count 和 sync targets，但不携带大块
Deploy flit。v2 在每个 Begin entry 的原 48 B header 后增加：

```text
u32 cache_identity_flags   // bit 0: keys present
u32 reserved
u8  template_key[32]
u8  legacy_key[32]
```

key 由可信 Rust Cluster 在 Host 上基于原始 Deploy body 预计算。Node 仍逐字节计算状态相关
deployment digest，但 Data 可直接构建 canonical template；Commit 不再拼接并重解析完整
body，也不再计算 template/legacy 两遍 SHA-256。v1 Begin 保持 48 B entry header 并继续走
旧 admission 路径；Data/Commit/Abort 结构未变。reply 结构也未变，当前仍编码为 v1，v2
客户端同时接受两版 reply。Data 按以下结构携带增量数据：

```text
u32 chunk_index
u32 chunk_count
repeat chunk_count:
  u32 message_index
  u32 unit_index
  u64 flit_offset
  u64 flit_count
  u32 flits[flit_count]
```

单个 Data body 最多 16 MiB；当前 Cluster 默认归一化为四-flit/16 B 写包边界。Node
要求 chunk index、unit index 和 offset 严格连续，同一 Data 命令不能重复 task entry
或 DMA port。每个 Data 先执行 DMA，成功后才推进接收游标、增量部署 SHA-256 和可选
缓存 staging。

Commit 只有在所有 unit 完整收到后才原子提交全部软件 task candidate，并返回每个 child
的官方 Type 8 reply。DMA 已发生后不能由软件回滚：Data 失败会进入通用 hardware
recovery fence；显式 Abort 如果此前至少一个 Data 已成功，也会要求 Type 9。未写硬件的
Begin/Abort 可以直接丢弃。该设计提供有界消息、顺序校验和软件原子提交，不宣称硬件
事务回滚。

### RustCachedDeploy，私有 Type `0x80000004`

Node 同时接受 legacy v1 和当前 v2。v1 body 为：

```text
u32 format_version = 1
u32 entry_count                // 2..8
repeat entry_count:
  u32 board_node_id
  u32 request_id_count         // 1..8
  u8  cache_key[32]
  u64 request_ids[request_id_count]
```

key 为小端字段上的 domain-separated SHA-256：

```text
SHA256("darwin-node-deploy-cache-key-v1\0" ||
       task_id:u32 || board_node_id:u32 || body_bytes:u64 || raw_deploy_body)
```

v2 将不可变 flit 模板与本次任务绑定分开，并允许 1..8 条 entry：

```text
u32 format_version = 2
u32 entry_count                // 1..8
repeat entry_count:
  u32 board_node_id
  u32 request_id_count         // 1..8
  u8  template_key[32]
  u32 enable_port_count
  u32 disable_port_count
  u32 deploy_port_count
  u32 sync_target_count
  u32 enable_dma_ports[enable_port_count]
  u32 disable_dma_ports[disable_port_count]
  u32 deploy_dma_ports[deploy_port_count]
  NodeSyncTarget sync_targets[sync_target_count]
  u64 request_ids[request_id_count]
```

`template_key` 覆盖 enable/disable/deploy 三个 phase、unit 顺序、每个 unit 的 flit 数和
全部 flit，故意排除 task、board、DMA port 和 sync endpoint。同一份不可变 flit 只在
Node LRU 中保存一份 `Arc<[u32]>`；v2 binding 在命中时重新绑定端口和同步目标。Node
先查询 exact binding transition；键覆盖 template、task、board、三阶段 DMA port、sync、
前序 deployment digest 和下一 Deploy sequence。冷 Deploy admission 会预填该 transition，
命中时无需扫描 MB 级 flit。新 binding 首次出现时才以流式方式重建原始 Type 3 body 的
部署摘要，因此 task/board/分片顺序和最终 SHA-256 语义仍与完整冷 Deploy 完全一致。
transition cache 最多保留 1024 项并按 LRU 淘汰，不持有第二份 flit。

v1 仍通过 task/board/body alias 和已观察到的
`(previous deployment digest, next deploy sequence)` 迁移兼容旧客户端。v2 可将同一模板
绑定到新的 task、board、DMA port 和 sync endpoint；首次新绑定会计算并登记精确迁移，
随后复用。

任一 entry 缺失时，Node 在 DMA 前返回 `FileNotFound(3)`，Cluster 才允许回退到
流式/显式/普通冷部署；参数错误、端口冲突或 DMA 错误不回退。

全部 entry 命中且 DMA port 两两不冲突后，Node 直接合并预解析 transfer，执行一次并行
DMA round，成功后才提交全部 task state。单 entry 也可命中。`NodeReset` 清 task 和芯片
状态但保留进程内 LRU；Node 进程重启清空缓存。容量由
`DARWIN_NODE_RS_DEPLOY_CACHE_BYTES` 控制，0 表示关闭；LRU 对 canonical template 只计费
一次，legacy alias 不重复占用 flit 存储。

## 4. 单节点推理生命周期

对一个 Type 0，Rust 已按以下官方顺序实现。单 task 主链和多 task 相位切换均已真机
通过；第 2 步只在 task 与共享硬件相位不一致时触发：

```text
1. 写入缓存的 tick-length flit
2. 若 task 与硬件时间奇偶相位不同，四路发送一个空 tick 对齐
3. 发送 task enable flit
4. AXI pre-sync
5. 每个 DMA port 启动一轮聚合 spike DMA
6. AXI post-sync
7. 发送 task disable flit
8. 完整成功后更新 task/硬件相位，按 port 聚合输出并发送 reply
```

### Tick length

官方编码公式：

```text
tick_flit = (tick_us * 50000 - 1) | 0xe0000000
```

1 ms 对应 `0xe000c34f`。TickLength 是纯 TX，不加 DMA 事务 frame，也不启动
RX。官方 Node 会缓存当前值并在未变化时省略重复写入；Rust 已实现相同的逐 port
cache suppression。Type 9 后缓存清空，确保复位后的首个 SPK 重新写硬件。

### Spike 聚合 stream

每个使用到的 DMA port 只执行一次 spike ioctl：

```text
0xc0000001                         // transaction start
repeat tick:
    0xd8000000                     // switch time step
    raw spike flits for this port
0xc0000000                         // transaction end
```

受控样本有 10 ticks。小输入的聚合流是 30 flits：18 个输入 flit、10 个
时间步切换和 2 个事务边界；风暴输入是 16,398 flits。多 DMA port 在同一
logical round 中并行启动。

稀疏 port 也必须保留原始时间轴：先取整条 SPK 中 active port 的并集，再为每个
active port 的每个逻辑 tick 都插入一个 switch。中间没有事件的 tick 是空段，不能
删除，否则后续 spike 会被前移；末尾空 tick 也用于保持各 port 的 drain 时间一致。

### global neuron ID 到输入 flit

Cluster 先用 DPK `input_neuron.json` 把 global neuron ID 映射到逻辑 core 和 axon，
再叠加 task placement 得到物理 target。一个普通 spike 是两个 `u32`：

```text
header = GenInFlitHead(SPIKE_PKG, source, target, region_min, region_max)
body   = (((1 << 15) | axon_index) << 12 | spike_type) << 3
```

header 的顺序字段为：固定前缀 2、5-bit edge lane、3-bit package type、3-bit
首跳方向、x 方向、4-bit 入口 x 距离、y 方向、4-bit 入口 y 距离、4-bit 原始 x
距离、4-bit 原始 y 距离，最后左移一位。受控模型 offset `(4,1)` 的 fixture：

```text
global ID 0: source=(4,0), target=(4,2), axon=1
header=0x88200204, body=0x40008000

control: source=(16,0), target=(16,1), axon=1
header=0xa0000002, body=0x40008000
```

Rust `src/flit.rs` 已实现并验证该编码。DPK 路径现从 metadata 与 placement 生成
source/target，并让 allocator 只选择满足配置 DMA I/O 边的 offset。尚未完成的是按
拥塞/距离自动选择 edge 和 DMA port，而不是输入/输出反向映射本身。

### 输出 spike 到 global neuron ID

Darwin 返回的 output spike 也是相邻两个 `u32`。Cluster 不按“第几个包”猜类别，而是在
bundle 构建时从 `output_axon_terminal.json`、物理 placement 和重定位后的 egress 生成
`(header, body) -> global output ID` 完整表。若 axon 从模型核直接指向片外，header
source 是原模型核；若增加了片内 edge router，source 才是该 router。body 中 dendrite
使用每条 lane 的紧凑分配值，低 12 bit 使用 terminal metadata 第四字段。

81 类 DVS 的 bottom/DMA3 直接出片 fixture 为：

```text
model source=(9,22), off-chip target=(9,24), dendrite=16, metadata tag=0
header=0x92000004, body=0x40080000
```

相同 `(0,11)` placement 下，官方和 Rust 首轮均返回 1,338 个 spike、81 个唯一 pair；
Rust lookup 解出 81/81 个输出 ID和类别 50。1-tick 与 10-tick stateful chunk 的 81 维
计数与 50-tick 单包逐项一致。

### AXI 同步

`/dev/axi-regs` 的 offset 是寄存器索引，不是 `index * 4`：

```text
lseek(fd, register_index, SEEK_SET)
write(fd, &value, 4)
```

当前四通道、单 Node 开发板在 spike DMA 前后都执行：

| register index | 名称 | value |
|---:|---|---:|
| 1 | `TICK` | `0x00008421` |
| 16 | `INTER_NODE_SYNC` | `0x00100000` |

这两个值已由官方日志、DWARF enum 和反汇编交叉确认。它们是当前单节点拓扑的
常量，不应直接推广到多 Node 机箱。

### 多 task odd/even 时间相位

官方 task 和 DMA 状态各保存一位时间相位，并在成功处理 `N` 个 tick 后执行：

```text
parity = (parity + N) & 1
```

切换 task 时若两者不一致，Node 先写 `axi[1]=0x0000ffff`、
`axi[16]=0x00100000` 进入全局同步，再在所有 primary DMA port 发送精确空步：

```text
[0xc0000001, 0xd8000000, 0xc0000000]
```

随后写回 `axi[1]=0x00008421` 和 `axi[16]=0x00100000`。这不是业务输入 spike，
而是让硬件时间相位推进一格。四路发送都会产生 RX marker；这些回复必须接收并丢弃，
否则会污染下一条业务 SPK。Rust 已复现并在 55-tick DVS 切换 10-tick fanout 的真机
多 task HIL 中验证此流程。任一 port 或寄存器失败都会锁定 runtime，只有成功 Type 9
可以恢复；真实 DMA 错误注入仍待完成。

### NodeReset 物理流程

官方 Type 9 不是简单清 task table。Rust 已按 `ResetController`、模块管理和
`SingleChipInit` 的反汇编结果实现以下顺序：

```text
1. 清 task table 和逐 port tick cache
2. 关闭四路 DMA mmap/fd 与 AXI fd
3. 重新打开 AXI，写 reg[0]=0、reg[1]=0x8421、reg[47]=0 (FLIT mode)
4. 依次 rmmod/insmod dma_proxy, dma_proxy1, dma_proxy3, dma_proxy4
5. 重新打开四组 RX/TX DMA channel
6. port 0 发送官方 51 flit（204 B）SingleChipInit，并等待 RX 结束标记
7. 等待 1 s，再发送 Type 9 成功 reply
```

驱动目录默认 `/usr/local/darwinos/node/script/drivers`，可用
`DARWIN_NODE_RS_DRIVER_DIR` 覆盖。模块状态目录默认 `/sys/module`，可用
`DARWIN_NODE_RS_MODULE_STATE_DIR` 覆盖。重试时只卸载仍处于 loaded 状态的模块，
已用 fake module state/脚本验证第一次 `insmod` 失败后第二次可恢复。代码没有调用
安装包中的 `restart_dma`，因为该脚本仍引用与当前设备映射不一致的 proxy2/连字符
模块名。该路径已通过 Mock、常量 fixture、ARM build 和独占真机回归。真实 HIL 在
Type 9 成功后确认四个模块、八个 DMA device、SingleChipInit 和后续 97-core 模型均正常。

## 5. DMA proxy ABI

### 设备映射

| 逻辑 port | RX | TX |
|---:|---|---|
| 0 | `/dev/dma_proxy_rx` | `/dev/dma_proxy_tx` |
| 1 | `/dev/dma_proxy_rx1` | `/dev/dma_proxy_tx1` |
| 2 | `/dev/dma_proxy_rx3` | `/dev/dma_proxy_tx3` |
| 3 | `/dev/dma_proxy_rx4` | `/dev/dma_proxy_tx4` |

每个 fd mmap `0x400400` 字节：

```text
0x000000..0x3fffff  4 MiB data buffer
0x400000             u32 status
0x400004             u32 length
0x400008..0x4003ff   padding
```

status 为 `0 NO_ERROR, 1 BUSY, 2 TIMEOUT, 3 ERROR`。

### ioctl

| request | 语义 |
|---:|---|
| `0x40046161` | `FINISH_TRANSFER`，等待异步 completion |
| `0x40046162` | `START_TRANSFER`，异步提交 |
| `0x80046163` | `XFER`，同步提交并等待，官方 Node 使用 |

需要返回数据时，先在线程中提交阻塞 RX `XFER`，等待短暂 arming delay，再提交
TX。不能把 `0x80046163` 当成异步 START。

普通 flit transaction 的 TX 格式为：

```text
[0xc0000001] + raw_flits + [0xc0000000]
```

这两个 marker 是开头和结尾，不是都追加在 payload 尾部。Spike 使用上一节的
预聚合格式，因此 DMA backend 不会再次套 frame。TickLength 不套 frame。

TX 超过 4 MiB 时分块。RX 每轮请求 8192 B，普通 flit 模式以
`0xffffffff` 结束，tensor 模式以 `0xbb000001` 结束。marker 不进入上层有效
输出。

## 6. Reply 语义

普通成功回复使用 Type 8，保留原 request IDs、board/node ID，错误码为 0。
body 是 CommonBody；每个 DMA port 的有效 flit 后附加：

```text
0xffffffff
```

这也是空 Deploy/Reset/Write reply 为 60 B 的原因：其中仍有一个 port unit 和
结束 marker。Type 5 和 Type 7 不回复。Type 9 例外，回复类型仍为 9。

READ raw reply 的到达顺序会受 NoC 和 DMA 异步返回影响。官方 Node 对相同输入的
重复 READ 也不逐字节相等，所以校验应分层：

1. reply header、port 数和各 port flit 数一致；
2. 使用 metadata 将地址/值恢复为 neuron state；
3. 比较语义状态或最终 label。

Spike reply 在本次受控模型上是确定的，官方与 Rust 的 8 个 reply 整包一致。

### 错误码

官方 `ErrornCode` 是 0-9 的连续枚举：

| 值 | 名称 | 含义 |
|---:|---|---|
| 0 | Success | 成功 |
| 1 | InvalidArgument | 参数或 wire body 非法 |
| 2 | GeneralError | 无更具体分类的错误 |
| 3 | FileNotFound | 文件/资源不存在 |
| 4 | PermissionDenied | 权限不足 |
| 5 | NetworkError | 网络或对端连接错误 |
| 6 | StepError | task 状态/执行步骤错误 |
| 7 | Timeout | DMA/等待超时 |
| 8 | RescheduleNeeded | 需要重新调度 |
| 9 | RescheduleError | 重新调度失败 |

Rust 当前将协议/参数错误映射为 1、权限保护错误映射为 4、task 状态和非 timeout
DMA 执行错误映射为 6、DMA TX/RX timeout 映射为 7；当前没有主动产生 2。对于本来就
需要 reply 的命令，错误 reply 使用空 `CommonBody` 并保留 request IDs；NodeReset 仍
使用 Type 9。离线故障矩阵已验证 6/7、recovery lock 和 Type 9 恢复；具体失败类别与
官方是否逐项相同、错误包是否逐字节一致，仍需真机故障注入 capture 确认。

## 7. 真机闭环证据

### 保留 Cluster，仅替换 Node

- Cluster 正常注册 Rust 心跳，资源表从 0 task 进入一个 97-core task。
- Rust 处理 2 次 Deploy、1 次 SetTickLen、8 组
  `Reset -> Write -> SPK -> Read`、最终 Write 和 Destroy。
- 4 个小输入的 sink sum 均为 256，4 个风暴输入均为 262144。
- 8/8 `output_valid=true`，每次输出 1 个 sentinel spike。
- 卸载后 Cluster 回到 0 task。

### 停止 Cluster，Host 直连

- Cluster lifecycle script 明确报告 stopped。
- Host 向 Rust Node `9217` 重放官方捕获的 38 条命令。
- Rust reply 直接发到 Host `49327`。
- 38/38 request 整包一致，8/8 spike reply 整包一致。
- 8 个 READ reply shape 一致，raw 顺序按预期不稳定。
- Destroy 完成后停止 Rust，恢复官方配置和进程。

恢复验证：官方配置 SHA-256 为
`3a7689c06165be133ce55c92de2622ad57cc859a159ea837fbe4302f07244679`，
Cluster 为 `1 node / 0 task`，官方 Node 收到 Type 9 reset。

## 8. 已知与仍需分析的协议

| 领域 | 当前结论 |
|---|---|
| DrwMessage/Common/Deploy/SPK body | 字节布局已知并有真实 fixture |
| request ID/task ID | 已知并真机验证 |
| 心跳和单 Node ZMQ 拓扑 | 已知并真机验证 |
| 四路 DMA 设备、mmap、ioctl | 已知并真机验证 |
| 普通事务 frame、tick switch、RX marker | 已知并真机验证 |
| 单 Node AXI pre/post sync | 已知并真机验证 |
| 普通 reply 和 Type 9 特例 | 已知并逐字节验证 |
| 预生成 wire 的完整 SNN 执行 | 已验证，可绕过 Cluster 执行面 |
| SetTickLen 覆盖/硬件缓存语义 | 已按官方实现，双任务真机路径通过 |
| 稀疏 port 的完整 tick 时间轴 | 已修正并有中间空 tick 测试，真实 DVS/fanout 路径通过 |
| Heartbeat 完整 88 B 结构 | 已解析、逐字节重建并真机注册 |
| Type 9 物理 chip reset | 四模块重装、DMA reopen、51 flit 初始化及后续 97-core 模型真机通过 |
| ErrornCode 和错误 reply | 枚举/映射、离线分阶段故障矩阵和服务恢复已实现；待真机官方/Rust 故障 capture |
| 多 task odd/even 时间相位 | 状态机、四路空 tick 和 RX drain 已完成真机回归 |
| 动态输入 spike flit | header/body 已按官方函数实现并匹配 capture fixture |
| DPK compact ConfigBlock | 97 个 core 文件均可严格解析和展开；area/block 特殊词宽已按官方 parser 还原 |
| Deploy write flit | 两段 7.7 MB Deploy 已从 DPK 生成并与官方消息逐字一致 |
| Type 12/13 body | 严格解析/编码及单板终端状态机已离线完成；无真实 Tensor App HIL |
| Type 15/16 统计 | 官方 request ID/body ABI、exporter 和逐 tick 输入事件统计已完成；自动 manage 上报/HIL 待补 |
| RustDeployStream/CachedDeploy | Stream v1/v2、CachedDeploy v1/v2、恢复 fence 和 canonical template 缓存已完成；v2 Host identity cold admission 双 97-core 真机通过 |
| DPK allocator/relocator/Deploy flit generation | 两模型 fixed-offset generation、24x24 exact-mask 账本和 174-core 多 task 真机通过 |
| 配置/AER/read flit 的完整 bit layout | 受控模型官方 exact；fanout 边缘 source 和 DVS 81 类 bottom/DMA3 输入输出均由真板 HIL 验证 |
| 多 Node `9218/9219` 同步 | 数据结构部分已知，协议和失败恢复未实现 |
| Tensor Type 12/13 | terminal DMA mode/raw words/marker/Type 13 reply 已实现；跨 Node forwarding 和 HIL 未完成 |
| timeslice/keepenable/autotick | 配置项已知，调度状态机未还原 |
| DMA timeout、部分 port 故障、resync | TX/RX/单 port/AXI 软件矩阵与 Type 9 恢复通过，尚未做真机故障注入 |
| reboot/shutdown | 尚未实现；研究版不会静默执行系统 shell 操作 |
| 输出 neuron ID 到 label | 仍依赖 DPK metadata 和 Host codec |

对当前单芯片、单 Node、FLIT/SNN，部署和推理协议主链已经完成真板 Gate；timeout
故障注入决定可靠性定级，不再阻塞正常路径功能替代。要进一步做到“把任意 DPK 直接
交给 Rust/Host”，重点不在 Node DMA，而在扩大 Cluster 对编译器产物的兼容 corpus、
改进 edge/DMA 选择和多实例资源管理。

2026-08-05 同一 ARM 二进制双 97-core/DMA2+DMA3 因果 A/B 中，stream v1/v2 cold
admission 分别为 `4046.62 ms`、`2314.24 ms`，v2 加速 `1.75x`。Node Data 和 DMA 耗时
不变，Commit 从 `1821.06 ms` 降至 `78.44 ms`，证明瓶颈是 ARM 上的 body reparse 与两遍
不可变 identity SHA，而不是 DMA。warm replay 保持约 `261 ms`，最终 task 表为空。
证据见 `darwin-cluster-rs/docs/evidence/20260805-cold-admission-analysis.json`。
