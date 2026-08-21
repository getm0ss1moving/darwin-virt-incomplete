# darwin-node-rs

面向 Darwin3 单芯片开发板的 Rust Node 替代实现与协议实验仓库。它可以接收
Cluster 生成的 `DrwMessage`，在 Node ARM 上直接完成任务状态管理、四路 DMA、
AXI tick 同步和 spike 输入输出；也可以在 Cluster 停止时由 Host 直接重放已生成
的 wire 命令。

当前是研究验证版，不是生产级 `DarwinOS-Node` 替代品。单主板、单芯片、FLIT/SNN
主路径已完成真实硬件闭环：官方 Cluster 配 Rust Node 的 Type 9 物理 reset、驱动重装、
51-flit 初始化和 97-core SNN 通过；本地 Rust Cluster 配远端 Rust Node 的 77-core DVS
与 97-core fanout 可同时驻留、交替执行并独立释放。81 类 DVS 还完成了真实 bottom/DMA3
输入输出：单包和 1/10-tick 分块均得到 1,338 spikes、类别 50。Cluster 退出后，私有状态命令也在
真实 Darwin 驻留任务上读回 epoch、时间奇偶、Deploy 分片、部署 SHA-256 和 tick 配置，
并与 Host WAL 做确定性对账；显式 Type 9 清场恢复通过。Type 12/13 单板终端 Tensor
路径及 Type 15/16 统计 wire 已离线实现；跨 Node Tensor、真实 Tensor App HIL、自动
manage 上报、无损 active task 接管和生产级 daemon 仍未完成。

多任务部署路径现另外提供 Rust 私有的显式 batch、有界流式传输和 Node 侧预解析缓存。
双 97-core 真板上，预解析缓存仍完整执行 Node->Darwin 双 DMA，只把重复的 Host->Node
Deploy body 替换为 272 B 引用；5 次平均部署时间由 `2832.52 ms` 降到 `330.09 ms`。

## 当前状态

| 层次 | 状态 | 已验证边界 |
|---|---|---|
| DPK -> Cluster | 固定 placement 可原生生成 | 受控 97-core 模型的完整 bundle 不再依赖官方抓包 |
| Cluster -> Rust Node | Type 0-9 真机通过 | 心跳、Type 9 物理 reset、驱动重装、DMA reopen 和 51-flit 初始化均通过 |
| Node -> Darwin | 主路径已真机通过 | 四路 DMA、事务帧、10 tick 聚合、AXI 前后同步 |
| 完整 SNN | 已真机通过 | 97 cores，8 个稀疏/风暴样本，输出和状态均有效 |
| Host 绕过 Cluster | 已真机通过 | Cluster 停止时重放 38 条 wire，部署、8 次推理、读取和释放成功 |
| 动态输入 flit | 编码已实现 | 官方 `GenInFlitHead/GenSpikeInFlitPkg` 已还原，抓包 fixture 逐字通过 |
| DPK compact config | parser 已实现 | 受控 DPK 的 97 个 `hardware-*.bin` 全部通过，均为 15 blocks |
| Deploy write flit | 完整受控模型已实现 | 两段 7.7 MB Deploy 由 DPK 生成后与官方消息逐字一致 |
| RuntimeOS 绕过官方 Cluster | 单板真机闭环 | 原 SDK/RuntimeOS 经 Rust Cluster + Rust Node 完成两模型生命周期 |
| 固定 offset DPK 绕过 Cluster | 两模型真机闭环 | DVS `(0,11)` 完成 81 类输出；fanout `(0,0)` 完成 SPK+Read |
| 单板多任务 Cluster | 真机闭环完成 | `[1,2]/174 -> [2]/97 -> []/0`，共享 Node transport、奇偶对齐和独立释放通过 |
| DPK -> registry 安装 | 生成产物真机通过 | DVS archive + fanout config、DMA 边界约束、bundle 验证和原子发布；生成 registry 已用于 HIL |
| RuntimeOS 动态放置 | 单任务真板、多任务 mock 闭环 | 真板 recipe create/cache/Deploy 已通过；同模型多实例及 DVS+fanout 动态 offset 由 mock 验证 |
| 管理与恢复 | 真机身份对账与破坏性恢复闭环 | WAL/Node deployment digest 精确匹配，篡改被拒绝；显式 Type 9 清场通过 |
| Rust Node 驻留状态 | v2 真机闭环完成 | 返回 epoch、recovery、task/Deploy SHA/tick；无 DMA 副作用，尚非无损接管 |
| Tensor Type 12/13 | 单板终端路径离线完成 | graph cache、mode 1 raw DMA、`0xbb000001`、Type 13 reply；无真实 App HIL |
| 统计 Type 15/16 | exact wire 与逐 tick 统计完成 | 官方 packer fixture 通过；自动 manage 上报待 Type 14 mode policy |
| 多任务 Deploy/SPK batch | 真板分层验证完成 | Deploy 双 DMA round 约 `1.88x`；冷流式路径有界但当前较慢；预解析热缓存端到端 `8.58x`；SPK 多端口推进破坏全局 tick，现强制保序执行 |

详细协议见 [docs/PROTOCOL.md](docs/PROTOCOL.md)，独占硬件操作步骤见
[docs/HARDWARE_TEST.md](docs/HARDWARE_TEST.md)，单板 Cluster 替代边界和实施顺序见
[docs/CLUSTER_REPLACEMENT.md](docs/CLUSTER_REPLACEMENT.md)，Tensor 与统计命令的方向、
状态机和测试边界见 [docs/TENSOR_AND_STATISTICS.md](docs/TENSOR_AND_STATISTICS.md)。
多任务 batch 的硬件准入条件和使用方式见
[`darwin-cluster-rs/docs/MULTITASK_PARALLELISM.md`](../darwin-cluster-rs/docs/MULTITASK_PARALLELISM.md)。

## 2026-08-04 多任务部署流式传输与热缓存 HIL

- `RustDeployStream (0x80000003)` 将 15.48 MB 冷部署拆成最多约 2 MiB 的消息，按四-flit
  写包边界增量计算部署摘要。只有 Commit 才提交软件 task 状态；部分 DMA 后 Abort 会进入
  recovery fence，必须 Type 9 恢复。stream v2 Begin 由 Host 携带 template/legacy key，
  Node 直接构建 cache template；v1 仍可解析。
- `RustCachedDeploy (0x80000004)` v2 使用与 task/board/port/sync 无关的 flit template key。
  Node 以 `Arc<[u32]>` 保存一份预解析模板，本次 task、DMA ports 和 sync targets 由小型
  binding 提供；legacy v1 的 task/board/body key 仍可解析。
- v2 以流式方式重建完整 Type 3 部署摘要，可跨 task/port 复用且保持冷部署身份完全一致。
  任一 entry miss 都在 DMA 前返回 `FileNotFound`；参数、端口冲突或 DMA 错误不会降级。
- `NodeReset` 清 task/芯片状态但保留进程内 canonical template LRU；v2 可为新 task 动态
  计算精确摘要，Node 进程重启会清空缓存。

2026-08-05 同一二进制、双 97-core、DMA2/DMA3、1 次预热加 5 次正式测量：stream v1
为 `4046.62 ms`，Host identity stream v2 为 `2314.24 ms`，加速 `1.75x`。trace 中 Data
和 DMA 不变，Commit 从 `1821.06 ms` 降到 `78.44 ms`；机器可读分析见
[`20260805-cold-admission-analysis.json`](../darwin-cluster-rs/docs/evidence/20260805-cold-admission-analysis.json)。

此前 2026-08-04 基线结果：

| 路径 | Host bytes | 最大消息 | mean | 相对显式部署 |
|---|---:|---:|---:|---:|
| 完整显式 batch | 15,482,416 | 10,423,096 | `2832.52 ms` | `1.00x` |
| 1 MiB/task 有界流式 | 15,483,408 | 2,097,256 | `3269.24 ms` | `0.87x` |
| 预解析缓存引用 | 272 | 136 | `330.09 ms` | `8.58x` |

流式路径当前逐 Data 命令 ACK，解决峰值消息和可恢复性，不等于 Host->Node/DMA 真流水，
所以尚未加速冷启动。缓存路径相对旧的“缓存原始 body 后在 ARM 重建/重解析”单样本
`2110.84 ms` 又降低约 `6.39x`。机器可读证据见
[`darwin-cluster-rs/docs/evidence/20260804-stream-cache-deploy-hil.json`](../darwin-cluster-rs/docs/evidence/20260804-stream-cache-deploy-hil.json)
和
[`darwin-cluster-rs/docs/evidence/20260804-raw-body-cache-baseline-hil.json`](../darwin-cluster-rs/docs/evidence/20260804-raw-body-cache-baseline-hil.json)。

## 2026-08-02 单主板全栈 HIL

- 官方 Cluster 触发 Rust Node Type 9，四个 `dma_proxy*` 模块重装、八个 DMA device
  reopen 和 51-flit SingleChipInit 完成；随后 97-core fanout 的两段 Deploy、两种输入、
  输出校验和卸载均成功。
- Rust Cluster 自动 registry 同时运行 DVS task 1 `(0,7)`/77 核与 fanout task 2
  `(0,0)`/97 核。DVS 执行 55 ticks，fanout 执行 10 ticks；释放 DVS 后 fanout 再次
  SPK/Read 成功，最终资源回到 0。
- HIL 暴露出时间相位对齐 RX 泄漏：四路空 tick 会产生 RX marker，不能按 fire-and-forget
  处理。Rust Node 现会接收并丢弃该轮回复，避免 marker 污染下一个 task。
- fanout 位于芯片物理上边缘时，实际输出 header 为 `0x98002002`。Rust Cluster 已将
  axon target、最后一个片内 router 和片外目的坐标分开表示；修复只改变 output lookup，
  不改变两段 Deploy wire。
- DVS task 2 位于 `(0,11)`，bottom/DMA3 输入 source 为片外 `y=24`。官方/Rust 两段
  Deploy 逐字一致；81/81 output lookup 解出 1,338 spikes 和类别 50，1/10-tick
  stateful chunk 与单包 bit-exact。证据见
  `darwin-cluster-rs/docs/evidence/20260802-dvs-output-fullstack-hil.json`。
- 保持真实 DVS 驻留时强停 Cluster，`node-status` 读到 `parity=1`、两段 Deploy 和
  DMA2 tick flit；`reset` 恢复后同一 Node epoch 下 task 表为空。
- v2 复验把两段 Deploy 的确定性摘要同时写入 Node 和 WAL；跨进程对账为
  `exact_active_residency`，篡改摘要为 `divergent`，Type 9 后同 epoch 清空。
- 机器可读证据：
  `darwin-cluster-rs/docs/evidence/20260802-single-board-hil.json` 和
  `darwin-cluster-rs/docs/evidence/20260802-deployment-identity-reconcile-hil.json`。

## 2026-08-02 Cluster 任务 WAL 与重启恢复

- 动态 recipe 服务在 cache 中持久化 `deploying/active/releasing`，每次转换使用
  fsync + rename，并以内核文件锁保证单 owner。
- Rust Node 私有只读状态命令 `0x80000001` v2 可在 Cluster 停止后读取 epoch、
  recovery lock、驻留 task、Deploy 分片数、部署 SHA-256 和 tick flit；官方 Node 不支持。
- Node 按成功 Deploy body 计算 domain-separated SHA-256 链；Cluster 从 bundle 计算相同
  期望值，并在发送任何 Deploy 前把摘要和分片数 fsync 到 WAL。
- `node-journal-reconcile` 可区分 exact active/uncertain、legacy unverifiable、task set
  divergence、identity mismatch 和 Node recovery fence；该命令只读，不清日志。
- 部署摘要仍不包含神经元状态、pending output 和 RuntimeOS session identity，因此
  Cluster 默认在脏日志上拒绝启动，不自动接管。
- 独占单板时可显式选择 `reset`：收到 Type 9 成功回复后才清日志并开放 RPC。Type 9
  会清整块 Node，不能用于共享控制面。
- 跨进程 mock 和真实 Darwin 都得到 `exact_active_residency`；把 WAL 摘要改为全 0 后
  均得到 `divergent/identity_mismatch`。真实 Type 9 后同一 Node epoch 下任务表和 WAL
  清空。查询不触发 DMA，仅支持诊断。
- 详细设计和机器可读证据位于 `darwin-cluster-rs/docs/TASK_JOURNAL.md`。

## 2026-08-01 单板 Cluster 替代与 Type 9 复验

- 新增本地 `darwin-cluster-rs`：静态 deployment bundle、动态 spike、输出解码、
  Node 客户端和 RuntimeOS 兼容 RPC 均已实现。
- 新增无抓包固定 placement builder：97 个 `hardware-*.bin` 可生成两段 Deploy、全部
  生命周期消息和输出 lookup；与官方 bundle 比较时仅 manifest 名称不同。
- 原 `sys_os_api-3.0.1` 与 `wuyuan.runtime.RuntimeOS` 已通过本地跨进程闭环；Node
  使用 mock DMA，因此不是 Darwin 真板推理证据。
- 81 类 persistent DVS 在合法 offset `(8,1)` 连续执行两次 55 ticks；Node 只在流边界
  收到一次 Reset/Write，两次 SPK 之间保持状态，且该模型不发送 Read。
- 本地 registry 同时部署 77-core DVS/task 1 `(8,1)` 和 97-core fanout/task 2
  `(4,14)`。两个 RuntimeOS task 共享一次 NodeReset；Destroy task 1 后 task 2 继续
  SPK/Read 成功。该结论仍基于 mock DMA。
- 新增 `registry-install`：混合读取原始 DVS `.dpk` 与 fanout config，自动分配为 task
  1 `(0,7)`/77 核和 task 2 `(0,0)`/97 核；原子生成后，同一 RuntimeOS/mock Node
  双任务闭环再次通过。错误路由输入会整体回滚，不留下 output/staging。
- 新增 `rpc-serve-recipes`：同一 DVS 两实例在 create 时得到 task 1 `(0,0)` 与 task 2
  `(8,10)`；随后 DVS+fanout 得到 `(0,0)`/`(0,12)`。30 条 mock Node 命令只有一次
  NodeReset，动态 bundle 随 release 回收。该结论仍基于 mock DMA。
- 首次组合真板测试在 Type 9 驱动重装阶段停止，未发送 Deploy。根因是逻辑 module
  名 `dma_proxy*` 与实际文件 `dma-proxy*.ko` 不同。
- 修复版 ARMv7 SHA-256 为
  `ff1bc6ddda31ca9a1d08ff5921accecf7a2476ac546b96478e14f759beb5584a`。这是首次失败后的
  历史产物，已由上文 2026-08-02 HIL 产物和复验结果取代。
- 失败后官方 Node、四个 DMA module 和八个 device 均已恢复，Cluster 复查为
  `1 node / 0 task`。

## 2026-07-31 单板状态

- task 和硬件分别维护时间奇偶相位；交替运行 task 时只在不一致处执行空 tick 对齐。
- 对齐严格复现官方流程：临时全局同步、四路发送
  `[0xc0000001, 0xd8000000, 0xc0000000]`、恢复异步模式。
- Deploy 只有 DMA 成功后才提交 task state；enable/sync/spike/disable 失败后锁定硬件，
  必须由 Type 9 恢复。
- Type 9 只卸载当前仍加载的模块，因此一次 `insmod` 中途失败后可以安全重试。
- 已新增动态输入 flit 生成器，首个数据和控制 spike 与官方抓包逐字一致。
- 已还原 `hardware-*.bin` 的 compact ConfigBlock 容器并解析完整 97-core DPK。
- 已实现 48-bit core-memory write 的四-flit 打包，并用真实 Deploy 抓包验证。

## 2026-07-29 真机结论

受控模型为 `microbench_fanout_f32_local_tick1ms_drain2_statecheck.dpk`：

- 97 个 Darwin compute cores。
- 两段 Deploy 消息分别为 `5,211,520 B` 和 `2,529,632 B`。
- 每次推理包含 10 个运行 tick，其中 2 个用于 pipeline drain。
- 4 个小输入样本各有 8 个输入 spike，sink 状态和为 256。
- 4 个风暴样本各有 8192 个输入 spike，sink 状态和为 262144。
- 8/8 样本均得到 1 个 sentinel output spike，`output_valid=true`。

在 Cluster 保持不变、仅替换 Node 时，Rust 结果与官方基线的语义结果一致，8 个
spike reply payload 逐字节一致。随后停止 Cluster，Host 直接重放 38 条命令，
38/38 请求一致、8/8 spike reply 整包一致，8 个 READ reply 的端口和 flit 数
结构一致。

READ 的 raw flit 顺序不是确定性的。官方 Node 对同一输入重复运行时也会出现数千
字节差异，因此不能把 READ 整包相等作为正确性标准；RuntimeOS 解码后的 sink
状态才是语义校验结果。

初次直连测试还发现官方 Type 9 回复继续使用 `cmd_type=9`，而不是通用的
`NodeReply(type=8)`。Rust 已修正并单独真机复测，44 字节回复与官方抓包
SHA-256 完全一致。汇总证据见
[docs/evidence/20260729-full-snn.json](docs/evidence/20260729-full-snn.json)。

## 快速验证

```bash
cargo test --all-features
scripts/build-arm.sh
cargo run -- mock-demo
cargo run -- inspect-message /path/to/drw-message.bin
cargo run -- inspect-log /path/to/node.log
```

当前已完成流式/预解析缓存真机 HIL 的 ARMv7 release 二进制为 `934,452 B`，SHA-256：
`4a71e05af58b7c67e1b2dbad0f0ec9404a6ff20cf7e009d7059495056f7cda8a`。

若 Host 只有 pyzmq wheel 自带的动态库：

```bash
export DARWIN_NODE_RS_LIBZMQ=/absolute/path/to/libzmq-*.so.*
```

通过 Cluster 跑受控 DPK：

```bash
source /home/yjr/work/darwin/.venv/bin/activate
export PYTHONPATH=/path/to/default_models_20260528
export DARWIN_PASSWORD='...'
scripts/run-controlled-dpk.py \
  --dpk /path/to/model.dpk \
  --output /tmp/controlled-result.json
```

脚本要求执行前芯片为空，结束后自动卸载，并校验 `BENCH_DONE.outputs_valid`、
每个 `BENCH_SAMPLE.output_valid` 和最终 task 列表。

Cluster 停止后，Host 可直接重放已经捕获的 wire：

```bash
darwin-node-lab direct-run \
  tcp://172.31.111.35:9217 \
  tcp://0.0.0.0:49327 \
  /path/to/capture/commands/*.bin
```

对比官方和 Rust direct capture：

```bash
scripts/compare-direct-capture.py \
  --baseline-capture /path/to/official-capture \
  --candidate-records /path/to/rust-records \
  --require-spikes 8
```

## 代码结构

- `src/protocol.rs`: wire 结构、边界检查、编码和解码。
- `src/dpk_config.rs`: DPK `hardware-*.bin` compact ConfigBlock parser。
- `src/flit.rs`: Cluster 兼容输入/output header、spike、read 和 write flit 编码。
- `src/runtime.rs`: task table 和部署/推理生命周期。
- `src/telemetry.rs`: Type 15/16 request ID、统计语义和 manage-plane wire exporter。
- `src/dma.rs`: DMA trait、phase 和可脚本化 Mock 后端。
- `tests/fault_injection.rs`: TX/RX/单端口/AXI 故障、错误 reply、recovery fence 与 Type 9
  恢复矩阵；边界见 [docs/FAULT_INJECTION.md](docs/FAULT_INJECTION.md)。
- `src/linux_dma.rs`: DMA proxy、mmap/ioctl、AXI register 后端。
- `src/reply.rs`: 官方兼容 reply 编码。
- `src/service.rs`: Cluster 兼容 Rust Node 服务和心跳。
- `src/trace.rs`: `darwin.trace.v1` 关联追踪和 JSONL sink；字段与测量边界见
  [docs/TRACING.md](docs/TRACING.md)。
- `src/zmq.rs`: 无编译期依赖的 libzmq 动态加载封装。
- `src/wire_record.rs`: wire 代理、记录和发送工具。
- `scripts/run-controlled-dpk.py`: Cluster 路径的受控 DPK 测试。
- `scripts/compare-direct-capture.py`: direct capture 确定性/结构对比。

## 安全边界

`linux-dma` 后端要求显式独占确认：

```bash
export DARWIN_NODE_RS_EXCLUSIVE=I_HAVE_STOPPED_DARWINOS_NODE
```

部署缓存默认关闭。只连接 Rust Cluster、且 Node ARM 内存预算明确时，可按 canonical
template 的近似 Type 3 body 字节数设置 LRU admission 上限：

```bash
export DARWIN_NODE_RS_DEPLOY_CACHE_BYTES=33554432
```

只有在 Cluster 资源表为 0 task、官方 Node 已停止、没有其他进程持有 DMA 设备
时才能设置。官方 Node 与 Rust 同时 mmap DMA proxy 可能造成数据串扰、任务损坏
或 DMA 卡死。启动时还会获取固定的 `/run/lock/darwin-node-rs.lock` 非阻塞进程锁，
并扫描 `/proc`，拒绝仍在运行的 `DarwinOS-Node` 以及持有任一 RX/TX/AXI fd 的进程。
锁会保持到 `LinuxDma` 释放。任何硬件测试完成后都必须恢复官方 Node，并确认 Cluster
为 `1 node / 0 task`。
