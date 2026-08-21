# Rust Node 替代状态

更新日期：2026-08-04。

## 1. 结论边界

需要区分两个目标：

1. **当前开发板上的单 Node、单芯片、FLIT/SNN 模式**：Type 0-9 主路径已实现并完成
   真机闭环。Type 9 已验证寄存器复位、四模块重装、八个 DMA device reopen、51-flit
   初始化和后续 97-core 模型运行；77-core DVS 与 97-core fanout 的多 task odd/even
   相位切换、同时驻留和独立释放也已通过 Rust Cluster + Rust Node HIL。81 类 DVS 的
   真实输入、1,338-spike 输出和动态分块等价性进一步关闭了 Node 正常执行路径 Gate。
2. **官方 `DarwinOS-Node` 的全部功能**：尚未完全替代。Type 12/13 的单板终端
   Tensor 状态机和 Type 15/16 统计构造已离线完成；跨 Node Tensor、时间片调度、
   系统管理、模式控制和自动 manage 上报仍缺失，也没有真实 Tensor App HIL。

“协议已解析”只说明 Rust 能安全解释字段，不等于能够执行，更不等于已经真机验证。

## 2. 命令能力矩阵

| Type | 命令 | Wire 解析 | Rust 执行 | 真机证据 | 当前结论 |
|---:|---|---|---|---|---|
| 0 | SPK | 完成 | 完成 | 8/8 推理闭环 | 可替代 |
| 1 | READ | 完成 | 完成 | 状态读取 shape/语义通过 | 可替代 |
| 2 | WRITE | 完成 | 完成 | 输入和释放路径通过 | 可替代 |
| 3 | DEPLOY | 完成 | 完成，多段累积 | 97-core 两段部署通过 | 可替代 |
| 4 | RESET | 完成 | 完成 | 每次样本前 reset 通过 | 可替代 |
| 5 | SET_TICK_LEN | 完成 | 完成，逐端口覆盖和硬件 cache suppression | 双任务真机路径通过 | 可替代 |
| 6 | HEARTBEAT | 完成，88 B 可逐字节重建 | 完成，断线重连 | Cluster 注册通过 | 可替代 |
| 7 | DESTROY | 完成 | 完成 | task 删除通过 | 可替代 |
| 8 | NODE_REPLY | 完成 | 成功/错误 reply 均实现 | 成功 reply 逐字节通过 | 错误注入待测 |
| 9 | NODE_RESET | 完成 | 软件清理、寄存器复位、驱动重装、单芯片初始化 | 完整 reset 后 97-core 模型通过 | 可替代 |
| 10 | NODE_REBOOT | enum 完成 | 未实现 | 无 | 缺失 |
| 11 | NODE_SHUTDOWN | enum 完成 | 未实现 | 无 | 缺失 |
| 12 | Tensor graph deploy | 严格 body 完成 | 已缓存到既有 task，校验 channel | 无 Tensor App HIL | 单板终端准备完成 |
| 13 | Tensor | word count 语义及严格 body 完成 | Tensor mode、raw DMA、marker、Type 13 reply 完成 | 无 Tensor App HIL | 离线完成，待真机 |
| 14 | NODE_CONFIG | 16 B body 完成 | 未实现 | 无 | 缺失 |
| 15 | EXPORT_SCHEDULED_TASK | request ID/body ABI 完成 | exporter、task 0 过滤完成 | 官方 packer exact fixture，无 live consumer | 离线完成 |
| 16 | EXPORT_FIRED_SPIKE | request ID/body ABI 完成 | SPK 逐 tick 统计与 exporter 完成 | 官方 packer exact fixture，无 live consumer | 离线完成 |
| `0x80000001` | RustNodeStatus（私有） | v1/v2 完成 | 只读、无 DMA；v2 含部署摘要 | 真实 DVS 驻留、摘要对账与篡改反例 HIL | Rust-only 身份诊断完成 |
| `0x80000002` | RustDeployBatch（私有） | v1 完成 | 2..8 个 Deploy、跨端口原子 batch、冲突顺序回退 | 双 97-core、DMA2/DMA3、5 次 HIL | 功能完成；端到端默认关闭 |
| `0x80000003` | RustDeployStream（私有） | v1 完成 | 有界 Begin/Data/Commit/Abort、增量摘要、恢复 fence | 双 97-core、1 MiB/task chunk HIL | 正确性完成；当前冷路径未加速 |
| `0x80000004` | RustCachedDeploy（私有） | v1/v2 完成 | task-independent flit template、动态 binding、精确摘要、LRU | v1 双 97-core HIL；v2 离线协议/执行闭环 | v2 热部署完成，待真板复验 |

本地日志统计中，现有 FLIT/SNN App 只出现 Type 0/1/2/3/4/5/7；Type 9 属于 Node
管理流程。Type 12/13 和 15/16 本轮完成的是反汇编驱动的离线兼容，不阻塞当前 SNN，
也不能在缺少真实 App/consumer 时计为 HIL 可替代。

## 3. 本轮补齐的兼容性差异

### 有界冷部署与预解析热缓存

RustDeployStream 把完整 Type 3 的 metadata 与大块 flit 分离。Node 对每个四-flit 写包
范围做严格顺序校验，Data 成功后才推进游标和增量摘要，全部 part 完成后由 Commit 一次
提交 task table。部分 DMA 后 Abort/失败不可回滚芯片，因此进入与普通 Deploy 相同的
recovery fence。

RustCachedDeploy v1 使用 task/board/raw-body key 和已验证摘要迁移。v2 改为只覆盖三阶段
unit/flit 内容的 template key，将 request/task/board、DMA ports 和 sync targets 放入每次
请求的 binding。同一模板可以跨 task 和端口共享一份 `Arc<[u32]>`；Node 流式重建完整
Type 3 body 摘要，结果与冷部署逐字节语义一致。任一 miss 都在 DMA 前返回 code 3；其他
错误不做隐式 fallback。NodeReset 保留模板 LRU、清空 task state；进程重启清缓存。

下列双 97-core/DMA2+DMA3 数据来自 v1 的 5 次 HIL：显式完整部署 `2832.52 ms`，1 MiB/task 流式部署
`3269.24 ms`，预解析缓存 `330.09 ms`。热缓存加速 `8.58x`，Host bytes 从
`15,482,416` 降到 `272`，但 Node->Darwin DMA 没有省略。流式路径当前逐 chunk ACK，
解决的是消息上限和恢复语义，后续仍需滑动窗口才能形成真正网络/DMA overlap。v2 已完成
本地 wire/runtime/service 测试，真板时延尚未重新测量。

### Tensor 单板终端路径

Type 12 现在把 `input_channel/output_channel/targets` 缓存到已由 Type 3 建立的 task，
并校验协议 channel `0..=7`。Type 13 要求 graph 已存在、输入非空且 target 表为空，
随后通过 graph 的 input channel 执行一轮 Tensor DMA。Linux backend 写 AXI register
47 切到 mode 1，发送未加 FLIT frame 的原始 u32 words，以 `0xbb000001` 收尾，并在
成功或失败后恢复 mode 0。回复保持 `cmdtype=13`，body 为严格 word count 加输出 words。

当前只支持 `target_count=0` 的单板终端节点。`output_channel` 已保留，但 `9219` 跨 Node
转发未实现；真实 Tensor App capture、官方/Rust 对照和真机故障恢复也尚未完成。

### 调度和事件统计

Type 15/16 是 Node 到 manage plane 的出站消息。Rust 已精确实现身份 request ID、body
和导出器：Type 15 过滤 task 0；Type 16 在每个成功 SPK report 中生成逐 tick group。
其中 `spike_count` 按官方实现统计输入事件数 `sum(dma_flits_length >> 1)`，`tick` 是 task
累计调度序号，`tick_length` 为 Type 5 flit 还原出的毫秒值。

当前 runtime 暴露结构化统计，exporter 可生成 exact wire；尚未自动发送到 manage
socket。原因是官方发送开关依赖 Type 14 的 `sys_running_mode`，配置执行本轮明确暂缓。
完整字段和方向见 `docs/TENSOR_AND_STATISTICS.md`。

### SET_TICK_LEN

官方实现要求每个 `CommonBodyUnit` 恰好包含一个 flit。任务内按 DMA port 存储，
后到值覆盖旧值；Executor 还维护逐端口硬件当前值，只有变化时才发送。Rust 已按此
实现，并在 NodeReset 后清空硬件缓存。

### 稀疏时间步

Rust 现在先取 SPK 全部 active port 的并集，再为每个 port 的每个原始 tick 插入一个
`0xd8000000`。某个 port 在中间 tick 没有事件时仍保留空时间步，不会把后续事件前移。

### odd/even 时间相位

官方 Node 为每个 task 保存 `cur_time_odd_or_even`，同时维护硬件 DMA 时间相位；两者
都按 `(old + tick_count) & 1` 更新。切换 task 后若两者不同，SPK 前执行：

```text
axi[1]  = 0x0000ffff             # 全局同步
axi[16] = 0x00100000
四个 primary DMA port 并行发送：
  0xc0000001, 0xd8000000, 0xc0000000
axi[1]  = 0x00008421             # 恢复单板异步状态
axi[16] = 0x00100000
```

Rust 已实现相同状态机。只有完整 SPK 成功后才推进 task/硬件相位；对齐失败会进入
recovery lock，必须 Type 9 才能继续。

真机切换还证明四路对齐空 tick 会各自产生 RX marker。该轮输出不返回 Cluster，但
Node 必须执行 receive 并丢弃；将它误作 fire-and-forget 会让 marker 泄漏到下一个
task，表现为 SPK 收到超过声明 tick 数的输出。

### NODE_RESET

Linux backend 现在执行：

```text
drop DMA mmap/fd and AXI fd
open /dev/axi-regs
write reg[0] = 0
write reg[1] = 0x00008421
write reg[47] = 0                 # FLIT mode
for dma_proxy, dma_proxy1, dma_proxy3, dma_proxy4:
    rmmod module
    insmod <driver.dir>/<module>.ko
reopen four RX/TX channels
send official 204-byte single-chip init stream on port 0 and wait for RX end marker
wait 1 second
reply Type 9 reset-ready
```

默认 driver 目录为 `/usr/local/darwinos/node/script/drivers`，可用
`DARWIN_NODE_RS_DRIVER_DIR` 覆盖。模块加载状态默认从 `/sys/module` 判断，可用
`DARWIN_NODE_RS_MODULE_STATE_DIR` 覆盖。reset 重试时只 `rmmod` 当前仍加载的模块，
避免第一次 `insmod` 中途失败后第二次因“module not loaded”再次失败。实现不调用包内
过时的 `restart_dma`；该脚本引用了不存在的 `dma-proxy2.ko`，与当前四通道映射不一致。

当前开发板实际 driver 目录为
`/lib/modules/5.10.0-xilinx-v2021.1/extra`。逻辑 module 名为 `dma_proxy*`，但 ko
文件名为 `dma-proxy*.ko`。`resolve_module_path` 现在优先选择连字符文件名，再兼容
下划线文件名；`rmmod` 和 `/sys/module` 检查仍使用逻辑 module 名。

### 事务提交和恢复锁

Deploy 先向硬件提交，成功后才写 task cache；失败不会留下半部署的软件状态。
enable、同步、SPK、disable 或时间相位对齐失败后，runtime 记录第一个失败阶段并拒绝
后续普通命令。Type 9 成功才清锁；Type 9 自身失败则继续保持锁定。data socket 发送
失败会重建连接并重试，单条非法命令或 DMA 错误不会结束整个 service loop。

### 错误与服务存活

Rust 已加入官方 0-9 `ErrornCode`。单条命令解析或执行失败时，服务记录错误并尽可能
返回带错误码的空 `CommonBody`，不再直接退出整个 Node；心跳线程失败后也会重连。

### Rust Node 驻留状态

私有命令 `0x80000001` v2 返回 Node 进程 epoch、recovery lock、全局时间奇偶，以及每个
task 的成功 Deploy 分片数、deployment SHA-256、task 奇偶、sync target 数和 tick flit。
查询不访问 DMA，recovery lock 中也可执行。摘要覆盖 task/board、分片顺序和完整 Deploy
body，但排除会变化的 RPC 低位计数。真实 RuntimeOS 部署 77-core DVS 后停止 Cluster，
独立客户端读到 task 1、两段 Deploy 和与 WAL 相同的摘要；篡改 WAL 被判为
`identity_mismatch`，Type 9 后相同 epoch 下返回空 task 表。

该命令只供 Rust-to-Rust 使用，官方 Node 不实现。它仍缺神经元瞬时状态、pending
output、Host codec 和 RuntimeOS session identity，因此把故障诊断升级为可证明的部署
身份对账，但没有把 Cluster 的 `refuse/reset` 策略升级为无损 adopt。

### Rust Deploy 批次

私有命令 `0x80000002` 把 2..8 条完整 Deploy DrwMessage 放进一个有界 envelope。Node
严格验证 child 类型、board/node、长度和 reply identity；不同 DMA port 合并成一个
Linux DMA round，同端口冲突保持顺序执行。Cluster 只在显式开关开启、同一 board 且批次
至少包含两个 task ID 时使用它，避免把单 task 的两个同端口分片无收益地再封装一次。

真板上两个 97-core task 均正确提交两段 Deploy，最终 Type 9 后状态为空。纯 DMA 合并为
`1.88x`，但 15.48 MB Host->Node 传输占主导；5 次无 wire recording 的端到端平均值为：

```text
strict serial       2176.25 ms
ordinary send-all   1965.99 ms   1.107x
explicit batch      1996.34 ms   1.090x
```

所以该扩展默认关闭。它证明 Rust 可以安全驱动双 DMA，但 all-in-one envelope 不是生产级
加载优化；后续应做增量接收/校验、按事务边界分块的 per-port 队列，或按 deployment
digest 在 Node 缓存已展开 flit。首次 HIL 启用完整 wire recording 时还写满了 502 MB
tmpfs；重跑已关闭 recording，性能测试不得把 MB 级请求 capture 写盘放入被测路径。
HIL 后 encoder 又消除了一次完整 batch body 到 outer wire 的内存复制；协议字节由单测
证明完全一致，但该小步优化尚未重新做真板统计，不能用它改写上述实测值。

## 4. 仍需完成的工作

### P0：当前单芯片 SNN 的发布 Gate（主路径完成）

- Type 9 模块重装、204 B 初始化和后续 97-core 模型已通过。
- 77-core/55-tick DVS 与 97-core/10-tick fanout 已验证相位对齐、同时驻留和独立释放。
- bottom/DMA3 的 81 类 DVS 已验证单包及 1/10-tick 分块均输出 1,338 spikes、类别 50。
- 官方 Node/Cluster 已在测试后恢复并确认 `1 node / 0 task`。
- TX/RX timeout、单 port ERROR、AXI 写失败的离线矩阵已验证错误码、recovery lock 和
  Type 9 后继续执行。剩余高风险项是真机故障注入及官方/Rust capture 对照；它影响
  可靠性定级，不再阻塞当前单板正常路径。

### P1：可靠 daemon

- 从 `config.ini` 动态读取 board/node、DMA 数量、channel、网络和心跳字段，去掉当前
  单板 fixture 假设。
- 增加 systemd、信号退出、健康检查、日志轮转和启动时独占 owner 检查。
- 明确 ZMQ backlog 中旧命令在 NodeReset 时的丢弃边界，并加入有界队列和背压。
- command、data 和 heartbeat socket 均已自动重建；还需给无限重试增加健康状态和
  可配置失败上限，避免控制面故障被永久隐藏。
- 在真机故障注入中确认部分 DMA port 失败后的 recovery lock、disable 尝试和 Type 9
  恢复；软件事务和 odd/even 状态机已有离线覆盖。

### P2：Tensor 模式

- 单板终端路径已实现：graph cache、word count、mode 1、raw DMA、`0xbb000001` 和
  Type 13 reply 均有离线覆盖。
- 仍需真实 Tensor App capture/HIL，核对 graph 生命周期、output channel 和错误恢复。
- 仍需实现 `9219` 跨 Node Tensor forwarding；Type 14 NodeConfig 按配置工作暂缓。

### P3：多 Node 与调度

- 还原 `9218/9219` 的同步管理/数据协议和 56 B `NodeSyncOperation` 状态机。
- 实现 timeslice、keepenable、autoticklen 与 task reschedule。Type 15/16 wire exporter
  已完成；仍需在 Type 14 mode policy 明确后接入自动 manage 发送和真实 consumer。
- 实现并安全约束 reboot/shutdown；这些命令不能在研究版里静默映射为 shell 操作。

## 5. 单板 Cluster 替代进展

本地 `darwin-cluster-rs` 已实现固定 placement 的原生 DPK bundle builder、动态 Type
0 SPK、Type 5 tick 改写、输出 tick/global ID 解码、Node PUSH/PULL 客户端，以及与
`sys_os_api-3.0.1` 相同的 ZMQ REQ/REP frame。受控模型固定为 97 cores、offset
`(4,1)`、1025 个输入 ID、1 个完整输出映射、8 个数据 tick + 2 个 drain tick。

builder 已从 97 个 compact config 生成两段 Deploy、Reset/Write/Read/Destroy 和输出
lookup；所有命令与官方抓包逐字一致，新旧 bundle 仅 manifest 名称不同。真实
RuntimeOS 已在该无抓包 bundle 上通过本地 create/reset/run/release。

第二模型 `dvsgc81_persistent_stream_benchmark.dpk` 已从原始 ZIP 直接读取，可生成
77-core、8192 input、81 output、50+5 tick bundle。早期 `(8,1)` mock 实验证明连续 SPK
不清状态；最终 `(0,11)` bottom/DMA3 Gate 已由真实 RuntimeOS、Rust Cluster、Rust Node
和 Darwin 验证。两段 Deploy 与官方逐字一致，81/81 输出 lookup 完整，单包和动态分块
均得到 1,338 spikes、类别 50。

当前 RPC 支持 `task_create/task_create_many/task_release/task_input_spike/task_output_spike`、
`task_set_tick_len/core_reset/core_state_write`。真实 SDK/RuntimeOS、Rust Cluster、
远端 Rust Node 和 Darwin 已完成 DVS+fanout 全生命周期 HIL。

## 6. 不属于 Node 替代范围

DPK 解包、core allocator、多任务放置和跨板路由属于 Cluster/编译工具链职责，而非
Node。Rust Cluster 现已支持单模型 DPK 直接读取，并实现 24x24 exact-mask allocator、
大小核校验、first/best-fit、DMA I/O 边界约束、稀疏交错和失败回滚。多 bundle
registry、多个 active
runtime、共享 Node transport、task-local 结果和独立 Destroy 也已接入。
对显式固定 offset，Rust Cluster 已完成受控模型的 compact ConfigBlock 展开、
storage-area 排序、core/output axon 重定位、deploy/read/write flit 和 metadata codec。
本地真实 RuntimeOS 已同时运行 77-core DVS 与 97-core fanout；Destroy DVS 后 fanout
继续推理。原 `clst_hal` type 8/9 也已返回一致的 task/core 账本。Cluster 已增加持久
`deploying/active/releasing` WAL、脏重启默认拒绝和显式 Type 9 清场恢复。Node v2 与
WAL 现持有相同 deployment digest，并可跨进程判定 exact/mismatch；由于仍没有神经元
状态与 Host session，active task 无损接管尚未实现。安装后的 registry catalog 已支持
在线发布、激活、引用保护卸载和崩溃清理，详见 `docs/CLUSTER_REPLACEMENT.md`。

Rust Cluster 的 `registry-install` 已完成单板安装自动化：原始 DVS `.dpk` 与 fanout
config 在共享 exact-mask 账本上自动得到 task 1 `(0,7)`/77 核和 task 2 `(0,0)`/97
核；全部 bundle 与 registry 校验后才 rename 发布。该生成产物已在真实 RuntimeOS、
Rust Node 和 Darwin 上完成 174 -> 97 -> 0 核的资源与独立释放闭环。失败安装不留下
output/staging 的事务语义仍由本地故障注入覆盖。

`rpc-serve-recipes` 已修复静态 registry 对负 offset“接受但不真正重分配”的差异。
边界约束前的双实例/双模型 mock 已验证 exact mask、154/174 核资源、30 条 Node wire、
独立 release 和 task cache 回收。当前候选还必须满足配置 I/O 边；bottom DVS 删除固定
offset/source 后自动得到 `(0,10)`、region 到 `y=22`、source `y=23`。单任务动态
recipe/cache 路径已在真板多次完成；边界约束下的同时多实例仍待真板覆盖。

动态 variant 现按 compiler config 与全部 wire 参数的 SHA-256 跨进程复用。真实
RuntimeOS 冷/热 create 显示 DVS prepare 331.9 -> 69.7 ms、fanout 85.2 -> 10.3 ms；
缓存不跳过 Node Deploy。真板 cache quota/LRU 已验证 lease/WAL pin 和超限 pressure。
Cluster 退出后，独立进程在真实 Darwin 驻留 DVS 上完成摘要 exact/mismatch 对账；显式
`reset` 只发送一条 Type 9 并清空 Node/WAL。正确性前提仍是单 Cluster 独占整块板。

## 7. 当前验证状态

- `cargo test --all-features --all-targets`：75 个 library、22 个 integration
  测试通过（4 个 fault injection、18 个 runtime flow）；动态 ZMQ 测试使用 pyzmq 自带 libzmq
  实际执行，未走 skip。
- `cargo clippy --all-targets --all-features -- -D warnings`：通过。
- ARMv7 release build：通过。
- 当前真板 HIL ARMv7 产物为 `934,452 B`，SHA-256：
  `4a71e05af58b7c67e1b2dbad0f0ec9404a6ff20cf7e009d7059495056f7cda8a`。
- `darwin-cluster-rs cargo test`：109 个 library、3 个 CLI 测试通过；
  clippy `-D warnings` 通过。
- 官方 Cluster + Rust Node 的 Type 9/97-core Gate 通过；Rust Cluster + Rust Node 的
  77+97-core 双任务 Gate 通过。
- 官方 DPK 客户端经 Rust Cluster + Rust Node 的 DVS 81 类输出、动态分块 bit-exact Gate
  通过；App 安装/启动/端口/卸载进程级 conformance 也通过。
- 真实驻留 DVS 的 exact identity、篡改 mismatch 和 Type 9 清场通过；最终已恢复官方栈
  并复查为 `1 node / 0 task / 0%`。
- 机器可读证据：
  `darwin-cluster-rs/docs/evidence/20260802-single-board-hil.json` 与
  `darwin-cluster-rs/docs/evidence/20260802-deployment-identity-reconcile-hil.json` 与
  `darwin-cluster-rs/docs/evidence/20260802-dvs-output-fullstack-hil.json` 与
  `darwin-cluster-rs/docs/evidence/20260804-explicit-deploy-batch-hil.json` 与
  `darwin-cluster-rs/docs/evidence/20260804-stream-cache-deploy-hil.json`。
