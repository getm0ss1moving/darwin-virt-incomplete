# 单板多任务并行部署与执行

## 结论

多任务优化必须区分四层：Host RPC、Cluster 到 Node 的消息传输、Node 到 DMA 的物理
round，以及 Darwin 的全局时间推进。2026-08-03/04 的双 97-core 真板实验得到以下结论：

| 路径 | 正确性 | 真板结果 | 当前策略 |
|---|---|---|---|
| 跨任务 Deploy 先发后收 | 正确 | 最新无记录基线 `2176.25 -> 1965.99 ms`，`1.107x` | 保留；公开 `task_create_many` 已形成 wave |
| Deploy 双端口 DMA round | 正确 | 纯 DMA `434.16 -> 231.53 ms`，约 `1.88x` | 保留为显式实验能力 |
| 私有显式 Deploy batch | 正确 | `2176.25 -> 1996.34 ms`，`1.090x` | 默认关闭；慢于普通 send-all |
| `task_create_many` 跨任务 wave | 离线事务/故障矩阵通过 | 2..8 个静态/versioned task；私有 Node wave 已真板覆盖 | 公开 Rust RPC 可用，dynamic recipe 暂不支持 |
| 有界流式冷部署 | 正确 | 最大消息 `10.42 -> 2.10 MB`；`2832.52 -> 3269.24 ms` | 作为缓存 miss 的有界 fallback；尚未形成 overlap |
| Node 预解析热缓存 | 正确 | `2832.52 -> 330.09 ms`，`8.581x`；Host 仅 272 B | exact placement/body 重复部署时启用 |
| Deploy 超时自动聚合 | 正确但端到端无额外收益 | `500 ms` 窗口下 `2005.09 ms`，慢于只做先发后收 | 默认关闭 |
| 多端口 SPK 同时推进 | **不正确** | 输出 tick 丢失/偏移，结果随端口竞争变化 | 强制串行硬件执行 |
| 双端口 READ | bit-exact | 串行合计 `6.83 ms`，并行 `7.50 ms` | 已撤回 |
| 推理请求微批 | bit-exact | 公平基线 `47.66 ms`，异步提交 `48.44 ms` | 默认关闭，按 workload 显式开启 |
| TickDomain 成员感知 bulk | 离线 bit-exact；正式 HIL 待恢复 | 旧物理 bulk 路径 `4.093x`；新版复测被 Node owner 消失阻断 | 代码可用，生产签发要求新版 `>=2.0x` HIL |

因此，两端默认 `MAX_BATCH=1`，私有显式、流式和缓存路径也默认关闭。冷部署可以使用
公开 `task_create_many` 形成跨任务 part wave；重复 exact deployment 可显式启用 Node
预解析缓存。流式协议已经解决有界消息、增量校验和恢复，但当前逐 chunk ACK，尚未得到
冷路径加速。SPK 在现有协议下不允许真并行。

## 已实现的数据路径

```text
RuntimeOS tasks
  -> Cluster inference queue / Deploy command list
  -> NodeTransport::transact_many
       send all requests
       receive and match replies by request ID
       optional RustDeployBatch envelope
         only same-board Deploy containing at least two task IDs
       optional RustCachedDeploy reference
         hit -> one prepared multi-port DMA round
         miss -> bounded stream / explicit batch / normal send-all
       optional RustDeployStream
         Begin -> ordered Data chunks -> Commit or Abort
  -> Rust Node optional ZMQ microbatch
  -> batch planner
       disjoint Deploy ports -> one atomic multi-port DMA round
       SPK                  -> ordered hardware execution
       other/conflict       -> ordered fallback
  -> one NodeReply per original request
```

Cluster 的 `transact_many` 不改变官方 `DrwMessage`，只消除每条消息之间的发送-等待屏障。
Node 仍由一个 `NodeRuntime` 管理全局同步寄存器、时间奇偶和恢复 fence。

绑定 `tick_domain_lockstep` 的 joint model 走独立 member RPC：
`tick_domain_input_spike` 必须由所有 active member 对同一 epoch 显式提交（空数组是有效提交），
最后一个提交者才触发一次 physical SPK；`tick_domain_output_spike` 按 manifest output ownership
拆分。deadline、未知输出和传输失败会 poison whole domain，`tick_domain_reset` 才能恢复。
旧 `task_input_spike/task_output_spike/core_reset/task_release` 对 domain task 是封闭旁路；
member release 只缩小 WAL active-member 集，最后一个 member 才 Destroy physical owner。

`RustDeployBatch` 是例外：它是 Rust-to-Rust 私有命令 `0x80000002`。body 以 v1 header
和 `u64 length + nested DrwMessage` 编码 2..8 个 child；成功回复把每个官方 NodeReply
按相同方式装回 envelope。Cluster 必须显式开启，官方 Node 不认识该命令。

另两个 Rust 私有命令为 `RustDeployStream (0x80000003)` 和
`RustCachedDeploy (0x80000004)`。三条私有路径只对同 board、2..8 条、至少两个 task ID
的 Deploy wave 生效；官方 Node 不支持，Cluster 默认仍发送官方 Type 3。

## 并行部署

Node 的 `ParallelDeploy` planner 只接受 DMA port 两两不相交的请求。一个 round 失败时，
所有候选 task 均不提交，并进入 recovery fence；Type 9 reset 前不继续执行。输出按 DMA
port 所有权拆回原 request。

真板模型为两个相同的 97-core fanout SNN：

| Task | Placement | DMA | Deploy part 大小 |
|---|---|---|---|
| 1 | `(0,0)..(12,8)` | 2 | `5,211,520 + 2,529,632 B` |
| 2 | `(0,14)..(12,22)` | 3 | `5,211,520 + 2,529,632 B` |

把相同序号的 part 组成两个 wave 后，纯 DMA 统计为：

| Wave | 两次串行 round | 双端口 round | DMA speedup |
|---|---:|---:|---:|
| part 0 | `2 x 146.24 ms` | `155.24 ms` | `1.88x` |
| part 1 | `2 x 70.84 ms` | `76.28 ms` | `1.86x` |
| 合计 | `434.16 ms` | `231.53 ms` | `1.88x` |

但 5.2 MB 消息必须完整到达 Node 后才能参与 planner。`100 ms` 窗口只能捕获 part 1；
`500 ms` 才能稳定捕获两个 wave。等待第二条完整消息会失去“接收 task 2 时先部署
task 1”的流水重叠，所以端到端结果是：

- 严格逐请求发送/等待：`2253.13 ms`。
- 两个 task 的 part 成对先发后收，Node 串行 DMA：`1949.73 ms`。
- 两个 task 的 part 成对发送，Node 双 DMA：`2005.09 ms`。

2026-08-04 又实现并真板验证了不依赖等待窗口的显式 `RustDeployBatch`。测试关闭了 Node
wire recording，使用 1 次预热和 5 次正式样本：

| 路径 | mean | median | min..max | 相对严格串行 |
|---|---:|---:|---:|---:|
| 严格逐请求发送/等待 | `2176.25 ms` | `2177.82 ms` | `2165.11..2182.76 ms` | `1.000x` |
| 普通成对 send-all、Node 串行 DMA | `1965.99 ms` | `2006.67 ms` | `1813.30..2100.75 ms` | `1.107x` |
| 显式 envelope、Node 双 DMA | `1996.34 ms` | `1999.41 ms` | `1984.34..1999.58 ms` | `1.090x` |

显式 batch 的方差更小，但均值比普通 send-all 慢 `30.35 ms`。原因不是双 DMA 失效，而是
执行起点不同：普通路径收到 task 1 的完整 5.2 MB child 后即可启动 DMA，libzmq I/O
线程同时继续接收 task 2；显式路径必须先收到包含两个 child 的 10.4 MB envelope，才能
校验并启动双 DMA。它节省约 202.6 ms 的纯 DMA 串行时间，却牺牲了网络/DMA 重叠并增加
一次大 envelope 的编码、接收和解析成本。15.48 MB 总 Deploy 数据在当前 Host->Node
路径上占据约 1.7 s，端到端不可能直接获得纯 DMA 的 `1.88x`。

### 公开 `task_create_many`

Rust RPC 现支持一次提交 2..8 个 task。当前只接受 static/versioned registry，所有
global map、固定 placement、core allocation 和 deployment identity 都必须先准备成功。
managed 服务用一次 `begin_deploy_many` 把全部 `deploying` 记录 fsync 到 WAL，然后 worker
按 Deploy part 序号形成跨任务 wave；全部成功后才以 `mark_active_many` 提交。准备阶段失败
释放全部 allocation；已有驻留 task 时发生不确定 Deploy 失败会冻结整板，避免错误回收
可能已写入 Darwin 的 core。

RPC body 仍为空，参数示例：

```json
{
  "api_name": "task_create_many",
  "args": {
    "tasks": [
      {"model_path": "/models/a", "offset": [0, 4, 1], "tick_len": 1,
       "global_neuron_id_map": {"4097": 1025}},
      {"model_path": "/models/b", "offset": [0, 4, 14], "tick_len": 1,
       "global_neuron_id_map": {"8193": 2049}}
    ]
  }
}
```

成功返回 `task_ids` 数组。dynamic recipe 还需要把多模型 build/lease/placement 也纳入同一
准备事务，因此当前明确拒绝，而不是退化为多个非原子 `task_create`。

### 有界流式冷部署

Cluster 先发送 Begin metadata，再按四-flit写包边界发送有序 Data，最后 Commit。Node
在每个 Data 成功 DMA 后才推进 offset 和增量 deployment digest；全部 child 完整后才提交
软件 task state。任一部分 DMA 后 Abort 都进入 recovery fence，因为已经写入芯片的配置
不能撤销。

1 MiB/task 的双任务 HIL 把单条 Host message 上限从 `10,423,096 B` 降到
`2,097,256 B`，但总字节基本不变，且当前每个 Data 都等待 ACK：5 次平均
`3269.24 ms`，比同一缓存配置下的完整显式 batch `2832.52 ms` 慢 15.4%。因此它当前是
有界内存/恢复协议，不是性能结论；下一步需要有界滑动窗口，让 libzmq 接收下一块与当前
DMA 真正重叠。

### Node 预解析热缓存

冷 Deploy 成功后，Node v2 按与 task/board/port/sync 无关的 template key 缓存三阶段
unit/flit，并让多个绑定共享 `Arc<[u32]>`。热请求发送 key、request IDs、board、DMA ports
与 sync targets；Node 由这些字段流式计算与完整 Type 3 body 相同的 deployment digest。
legacy v1 的 task/board/raw-body key 与已验证 digest transition 仍被兼容。任一 miss 均在
DMA 前返回 code 3，Cluster 才执行冷 fallback；协议错误或 DMA 错误不会被误判成 miss。

以下 HIL 数据来自 legacy v1。更旧的 raw-body 实现虽然 Host 只发 272 B，Node ARM 仍会复制原始 body、重建 Type 3、解析约 390 万
flit 并重复做两个 SHA-256，单样本为 `2110.84 ms`。预解析后 5 次结果为：

| 路径 | Host bytes | 最大消息 | mean | min..max |
|---|---:|---:|---:|---:|
| 完整显式 batch | 15,482,416 | 10,423,096 | `2832.52 ms` | `2821.81..2839.17 ms` |
| 有界流式 | 15,483,408 | 2,097,256 | `3269.24 ms` | `3261.44..3277.98 ms` |
| 预解析缓存 | 272 | 136 | `330.09 ms` | `325.73..333.98 ms` |

缓存路径相对同配置冷部署为 `8.581x`，Host 字节减少 `56,920.65x`；它仍执行两波完整
Node->Darwin 双 DMA。该冷基线启用了 32 MiB cache admission，包含第一次构造预解析模板
的成本；不启用缓存时应使用前述约 `1996 ms` 显式 batch 基线评估一次性冷启动。

首次显式 batch HIL 为保留完整 wire 启用了 Node record dir，约 87 MB 新记录把原本已用
416 MB 的 502 MB tmpfs 写满并终止 Node。删除本次记录、关闭 recording 后重跑成功。
MB 级 Deploy 性能测试必须关闭全量 capture，或使用有配额的环形/摘要记录。

## 并行执行

Cluster worker 可以收集多个 `task_input_spike`，批量编码后先发送全部 SPK，再按 request
ID 收回复；READ 也可以先发后收。应用必须先提交多个输入，再等待各自输出：

```python
spk_a = runtime_a.task_input_spike(task_a, input_a)
spk_b = runtime_b.task_input_spike(task_b, input_b)

output_a = runtime_a.task_output_spike(task_a, spk_a)
output_b = runtime_b.task_output_spike(task_b, spk_b)
```

这只是 transport pipeline。Node 收到 SPK batch 后明确记录以下回退原因并逐任务执行：

```text
multi-port SPK is serialized: independent DMA tick markers do not preserve
one global hardware time step
```

### 双副本 Data Parallel 端到端吞吐门

旧的 `hil_parallel_multitask.py` 使用两个 97-core 实例，但两者输入完全相同，主要用于
确认先提交后回收输出的 pipeline 正确性；它不能单独证明“同一网络的两个副本分别处理
不同样本”这一标准 Data Parallel 场景。专用 runner
`tests/hil_data_parallel_throughput.py` 补齐以下门禁：

- 同一动态模型路径实例化两次，或显式传入同一逻辑网络的两个 placement variant；
- A/B 输入的 SHA-256 必须不同，默认使用 `dense` 与 `alternating`，也可传入两份 JSON tick fixture；
- 严格串行基线与两个独立应用线程并发提交的 DP 路径逐轮交替测量；
- 每个副本必须与自己的串行 golden bit-exact，默认还要求不同输入产生不同输出；
- 报告 pair latency、每副本 submit/output/e2e 的 mean/p50/p95/p99、总 samples/s 与 speedup；
- 部署前必须为 `0 task / 0 core`，结束后必须恢复同一状态。

示例：

```bash
python tests/hil_data_parallel_throughput.py \
  --window-id dp-h2-01 \
  --model /models/fanout-dynamic \
  --input-a-pattern dense \
  --input-b-pattern alternating \
  --warmups 2 --repeats 30 \
  --output /tmp/data-parallel-throughput.json
```

runner 位于容器而隔离 Cluster 位于 Host 时，增加
`--api-host <host-ip> --api-port <isolated-port>`。

若硬件 bundle 只能预先物化为两个不同 placement 路径，则改用
`--model-pair /models/fanout-top /models/fanout-bottom --logical-model-id fanout-v1`；显式
逻辑模型标识用于防止误把两个不同网络当成 DP 副本。

若模型输入不是受控 fanout 的原始 neuron ID `0/1024`，使用
`--input-a-json/--input-b-json` 提供两份 original global neuron ID tick 数组。这个门测量
的是 RuntimeOS/Cluster/Node/DMA/输出解码的端到端吞吐；安全 Node 仍可能把两个 SPK
物理 round 串行化，因此 `speedup_mean` 必须按报告解释，不能预设为接近 `2x`。

仓库内的 `tests/fixtures/fanout_input_b_equal_events_burst.json` 可与默认 dense A 配对，
形成同为 8 ticks/16 events、但时间分布不同的等总事件量输入门。另一个
`fanout_input_b_dense_neuron_1.json` 用于验证网络的输入等价类：该 fanout 会让 neuron 0/1
产生相同输出，runner 应在默认严格模式下拒绝把它当作可区分 DP 证据。

2026-08-21 真板执行了 4 个独立干净 H2 窗口，每窗 1 次预热与 6 次正式采样。两个 97-core
副本分别驻留 DMA2/DMA3，A/B 均为 8 ticks/16 events，但事件时间分布不同；输出为
7/4 spikes，24/24 串行和 24/24 DP 样本均逐副本 bit-exact：

| 模式 | mean | p95 | p99 | 吞吐 |
|---|---:|---:|---:|---:|
| 严格串行 | `54.370 ms` | `56.690 ms` | `59.191 ms` | `36.785 samples/s` |
| 两应用线程 DP 提交 | `53.936 ms` | `56.905 ms` | `59.606 ms` | `37.081 samples/s` |

均值比值为 `1.008x`，配对延迟改善的 95% 区间为 `[-0.659, 1.527] ms`，跨过 0；因此
correctness 门通过，但不能签发吞吐提升。结果符合当前全局 tick 安全策略：应用可以并发排队，
物理 SPK 仍保序。机器证据见
[`evidence/20260821-data-parallel-different-input-throughput-hil.json`](evidence/20260821-data-parallel-different-input-throughput-hil.json)。

### 公平空分并行的历史 Node ParallelSpike 路径

上一节 `1.008x` 是纯空间并行的正确基线。为不破坏变量控制，新增的 Node 路径仍使用两个
独立 task，不把它们合并为 TickDomain member，只做有界物理 round 合并：

```text
并行准入条件：
  1. 两个 SPK task 均已 Deploy；
  2. tick_length 相同；
  3. time_parity 相同；
  4. tick_count 相同；
  5. 所有 tick/enable/disable/DMA port 两两不相交。
```

满足时，Node 把两个 task 的 SPK 合并为一个 `DmaPhase::Spike` round，并用同一 port owner
表把 DMA 输出拆分回各自 `ExecutionReport`；全局 tick owner、enable/sync/disable 仍只执行
一次。任一条件不满足，`execute_batch` 自动回退逐 task 串行。

该路径的离线测试为
`tests/runtime_flow.rs::spike_batch_merges_aligned_disjoint_ports_into_one_parallel_round`；
真板公平 2x 门已在 2026-08-21 执行并 **失败**：`spike_batch_merges_aligned_disjoint_ports_into_one_parallel_round`
在 Mock 上通过，但真实板卡上两个 task 的并行 SPK 输出与串行 golden 不一致
（首个物理 tick 由空变为非空），证据见
[`evidence/20260821-fair-spatial-parallel-2x-hil.json`](evidence/20260821-fair-spatial-parallel-2x-hil.json)。

因此 `ParallelSpike` 不能作为空分并行 2x 签收，默认 `max_parallel_batch=1` 的安全边界继续保留；
当前实现进一步移除了实验环境开关，普通 SPK batch 直接由全局 tick gate 串行化。
第二次尝试在并行 SPK 前增加一个 leading empty tick 并从回复中剥离该 tick，仍未修复：
真板输出仍整体前移一位，证据见
[`evidence/20260821-fair-spatial-parallel-2x-hil-v2-leading-empty.json`](evidence/20260821-fair-spatial-parallel-2x-hil-v2-leading-empty.json)。
当前结论：在保持 bit-exact 的前提下，尚未找到可达到 2x 的空分并行路径；普通多任务
SPK 已固定走全局 tick gate 串行路径，历史 `ParallelSpike` 实验实现保留为代码参考，
不再通过环境变量启用。

### 公平空分并行 2x 尚未签收

当前可签收的是：

- 公平纯空间并行为 `1.008x`，correctness 通过、吞吐无提升；
- TickDomain bulk 为 `5.946x`，但它是时间窗口批处理，不是空分并行。

要在公平变量控制下签 2x，需要新的真板 HIL：固定相同窗口大小、相同输入、相同 reset 边界，
比较“A 后 B”和“A/B 同批提交”，且两个 task 保持独立物理任务身份。

运行该 HIL 前必须显式开启 Cluster/Node 批处理：

```bash
export DARWIN_NODE_RS_MAX_PARALLEL_BATCH=2
export DARWIN_NODE_RS_PARALLEL_BATCH_WAIT_US=1000
export DARWIN_CLUSTER_RS_MAX_INFERENCE_BATCH=2
export DARWIN_CLUSTER_RS_ALLOW_UNVERIFIED_PARALLEL_SPK=I_ACCEPT_UNVERIFIED_GLOBAL_TICK_SEMANTICS
```

这些开关只影响实验窗口；不设置时生产默认仍为 `MAX_BATCH=1`。



### 2x 实现：成员感知的原子 bulk 窗口

独立 task 的并发 SPK 无法突破全局 tick 串行边界，因此 2x 路径不再让两个 DMA stream
各自携带 marker，而是把两个逻辑副本编译为一个 joint physical task，并增加正式 RPC：

```text
tick_domain_input_spikes_bulk(task_id, start_epoch,
  {fanout-a: [tick0..tickN], fanout-b: [tick0..tickN]})
  -> 校验活动成员集合、等长窗口、输入命名空间和 1..64 上限
  -> 按 physical epoch 合并两个成员事件
  -> 一次 SPK(N ticks)
tick_domain_output_spike(member, spk_id)
  -> 一次 physical READ
  -> 按 manifest output ownership 解复用并缓存
  -> 全窗输出验证成功后 epoch 一次推进 N
```

与原单 epoch API 相比，窗口 N 的物理请求数从 `N SPK + N READ` 降为
`1 SPK + 1 READ`，同时维持唯一 tick owner。状态机拒绝部分成员、重复/错位 epoch、空窗、
超过 64 epoch、成员长度不等、越界输入和输出 tick 数不等；发送或解复用失败会 poison
整个 TickDomain，必须显式 reset。

硬门 runner 为 `tests/hil_tick_domain_bulk_2x.py`。它使用同一 resident joint task，A 为
dense 输入、B 为 alternating 输入，分别在 4/8/16 epoch 上比较“逐 epoch member RPC”与
“一个 bulk RPC”，并要求：

- A/B 输入确实不同；
- 两成员输出逐 tick bit-exact 且均有可观察输出；
- aggregate speedup `>=2.0x`；
- 最大 16-epoch 窗口 speedup `>=2.0x`；
- 开始与 cleanup 后均为 `1 node / 0 task / 0 core`。

旧的 legacy joint-task bulk 真板证据为：31 个物理 epoch、62 个 member-epoch，串行
`188.34 member-epochs/s`、bulk `770.81 member-epochs/s`、aggregate `4.092683x`；窗口
4/8/16 分别为 `3.037x/5.075x/6.270x`。它证明批量化有足够的性能余量，但输入不是新版
成员感知 API 的不同流，不能直接签发新版。

2026-08-21 新版 HIL 的阻塞根因最终定位为 reply 端口错配：Node 固定回连
`49327/49328`，现有容器实际发布 `49227/49228`。使用两个无 DMA 的临时 TCP relay 后，
NodeStatus 恢复为 `tasks=[]/recovery_required=false`。同一 194-core bundle 完成覆盖式 Deploy，
再按 `fanout-a -> fanout-b` 顺序释放逻辑成员；最后一个 member release 触发物理 Destroy，
资源恢复 `1/0/0`。这也修复了旧 runner 直接 `task_release`、被 TickDomain 生命周期保护拒绝
的问题。

随后硬门完整通过：窗口 4/8/16 的 speedup 分别为 `3.431x/5.490x/7.781x`，aggregate
为 `5.946x`；两成员输入 digest 不同，所有窗口的输出均逐 tick bit-exact，两个成员均有
可观察输出。cleanup 后 journal 为空、app 已卸载、最终资源为 `1/0/0`。本次只使用 41/64
次 H2 写预算，没有执行 Type 9、驱动重载、reboot 或断电。机器证据为
[`evidence/20260821-tickdomain-bulk-2x-hil.json`](evidence/20260821-tickdomain-bulk-2x-hil.json)，
恢复证据为
[`evidence/20260821-tickdomain-member-cleanup.json`](evidence/20260821-tickdomain-member-cleanup.json)。

### 等总工作量的合并单任务基线

为避免把“两个任务串行”当成唯一基线，新增 `tests/hil_merged_input_baseline.py`：将 A/B
两个成员的每个 epoch 输入合并为一份输入，使用一个普通 `board_global_serial` 任务逐事件
提交。基线与候选保持相同的总输入事件数（本次 16 个 epoch、48 个事件），并逐 tick 比较输出。

2026-08-21 真板结果如下；每一行的合并基线都处理与候选完全相同的 epoch 数和总事件数：

| 窗口/epoch 数 | TickDomain bulk | 合并单任务基线 | 基线/候选 |
|---:|---:|---:|---:|
| 4（12 事件） | `16.948 ms` | `47.149 ms` | `2.782x` |
| 8（24 事件） | `20.343 ms` | `95.903 ms` | `4.714x` |
| 16（48 事件） | `28.118 ms` | `201.966 ms` | `7.183x` |

三组输出均逐 tick bit-exact，且每次清场后恢复 `1 node / 0 task / 0 core`。该数字衡量
时间域批处理与协议合并收益，不是“两个独立空间任务同时占用芯片”的纯空间并行证明；纯空间
DP 仍为 `1.008x`。机器证据分别见
[`window4`](evidence/20260821-merged-input-baseline-window4-hil.json)、
[`window8`](evidence/20260821-merged-input-baseline-window8-hil.json) 和
[`window16`](evidence/20260821-merged-input-baseline-hil.json)。

### 为什么 SPK 不能直接并行

每个 SPK DMA stream 都含 `DMA_SWITCH_TIME_STEP`。真板表明它不是“每端口独立的同一个
tick 副本”，而会参与芯片全局时间推进：

- 整段 8-tick 双流并行：task 1 从 tick `1..7` 变为 `0..7`，task 2 从 `1..7`
  变为 `0..6`。
- 每 tick 各做一次双端口 lockstep：额外 spike 转移到另一 task，结果随竞争变化；SPK
  命令还从约两次 `9.8 ms` 变成 `73.48 ms`。

因此，即使 tick 数、tick length、time parity 和端口都相同，也不足以证明时间语义安全。
要实现真正并行 SPK，协议或硬件至少需要“唯一全局 tick owner + 其他端口只传事件”，
或一个明确的多入口 barrier/tick 广播原语。

### 空分失败后的软件修复

空 tick 只能补齐输入序列长度，不能生成第二个物理时钟。此前 Node 的实验性
`DARWIN_NODE_RS_ALLOW_PARALLEL_SPIKE` 路径会把多个普通 task 的 Enable、SPK 和 Disable
合并到一个 DMA round；这在 DMA 端口不重叠时仍可能改变芯片的全局 tick/phase 语义。

当前修复已落在 `darwin-node-rs/src/runtime.rs`：普通多 task SPK batch 强制走串行全局
tick gate，只有 Cluster 的 TickDomain composite-owner bulk 路径允许多逻辑成员共享一个
物理时钟。这样牺牲了错误的“并行”假象，但保证了：

- 每次 Enable → SPK → Disable 都由同一个全局时间序列完成；
- 每个 task 的 parity 和 scheduled tick count 按实际完成顺序更新；
- 空 tick 不再被当成时间隔离机制；
- 真正需要吞吐时使用一个 owner task 的 bulk SPK，再在 Cluster 层解复用成员输出。

回归测试 `ordinary_multi_task_spike_batch_is_serialized_at_global_tick_gate` 验证两个
不同 DMA 端口的普通 task 不会进入 `ParallelSpike` 模式，而是分别完成四个物理阶段。
要实现纯空间 2x，后续必须增加硬件/Node 的独立 tick context、端口级 barrier 和带 task
标签的输出协议；仅修改 runner 或插入空 tick 不足以实现。

### READ 负实验

双端口 READ 不改变时间状态，输出也保持 bit-exact，但两个通道共享下游带宽：

- 12 个单端口样本：每个 `4096 -> 8192 flits`，平均 `3.42 ms`；一对约 `6.83 ms`。
- 6 个双端口样本：`8192 -> 16384 flits`，平均 `7.50 ms`。

并行 READ 比串行合计慢约 9.8%，所以实现已撤回，不进入最终路径。

## 配置

默认关闭自动聚合：

```bash
export DARWIN_NODE_RS_MAX_PARALLEL_BATCH=1
export DARWIN_CLUSTER_RS_MAX_INFERENCE_BATCH=1
```

显式 Deploy envelope 同样默认关闭。只连接 Rust Node 且需要复现实验时开启：

```bash
export DARWIN_CLUSTER_RS_EXPLICIT_DEPLOY_BATCH=1
```

它当前是确定性的双 DMA 实验接口，不应作为“比 send-all 更快”的生产开关。

重复部署相同 flit template 时，可启用 32 MiB Node LRU 和 Cluster v2 binding 引用；
task、board、DMA port 和 sync endpoint 可以变化。建议同时配置
有界冷 fallback；优先级固定为 cache hit -> stream miss fallback -> explicit batch ->
普通 Type 3：

```bash
# Node ARM
export DARWIN_NODE_RS_DEPLOY_CACHE_BYTES=33554432

# Host Cluster
export DARWIN_CLUSTER_RS_DEPLOY_CACHE_REFERENCES=1
export DARWIN_CLUSTER_RS_DEPLOY_STREAM_CHUNK_BYTES=1048576
```

`NodeReset` 保留该进程内缓存，Node 重启清空。cache capacity 为 0、key miss 或 LRU
淘汰都会走冷 fallback；只有 `FileNotFound` 是可回退 miss，其他错误直接上报。

研究实验可以显式打开，并同时记录等待窗口：

```bash
export DARWIN_NODE_RS_MAX_PARALLEL_BATCH=4
export DARWIN_NODE_RS_PARALLEL_BATCH_WAIT_US=200
export DARWIN_CLUSTER_RS_MAX_INFERENCE_BATCH=4
export DARWIN_CLUSTER_RS_INFERENCE_BATCH_WAIT_US=200
export DARWIN_CLUSTER_RS_ALLOW_UNVERIFIED_PARALLEL_SPK=I_ACCEPT_UNVERIFIED_GLOBAL_TICK_SEMANTICS
```

`MAX_INFERENCE_BATCH>1` 现在采用双钥匙门。缺少精确 acknowledgement 时强制
回落到 1；这是因为 H1 尚无有效硬件输出，且替换 Node 的 DMA owner handoff 在干净
引用计数下仍无法通过 51-flit init。生产拓扑固定为官方 Node 常驻唯一 DMA owner，
只允许 Cluster 侧全序 SPK。

对 MB 级 Deploy，`200 us` 不足以形成 batch；不应通过设置数百毫秒窗口作为生产方案。
性能报告必须包含 `MAX_BATCH`、等待窗口、batch 命中率和公平的 `MAX_BATCH=1` 基线。

## 可观测性与复现

启用 `DARWIN_TRACE_JSONL` 后重点查看：

- Cluster `inference_batch`：请求数和 transport pipeline。
- Node `service_batch`：微批大小和 planner mode。
- Node `command_batch`：`ParallelDeploy` 或带原因的 `Sequential`。
- Node `dma_round`：phase、flit 数和 round 耗时。
- DMA `transact/tx/rx`：每个物理端口的 TX/RX 耗时。

HIL 入口：

```bash
python tests/hil_parallel_multitask.py ...
python tests/hil_data_parallel_throughput.py ...
python tests/hil_tick_domain_bulk_2x.py \
  --dpk /path/to/tickdomain-fanout-twin.dpk \
  --report /tmp/tickdomain-bulk-2x.json
python tests/hil_tick_domain_cleanup.py \
  --task-id 1 --app-id 1 --expected-cores 194 \
  --report /tmp/tickdomain-member-cleanup.json
python tests/hil_parallel_deploy.py ...
python tests/hil_stream_cache_deploy.py ...
```

机器可读结果、artifact hash 和失败实验见
[`evidence/20260803-multitask-parallelism-hil.json`](evidence/20260803-multitask-parallelism-hil.json)
与
[`evidence/20260804-explicit-deploy-batch-hil.json`](evidence/20260804-explicit-deploy-batch-hil.json)、
[`evidence/20260804-stream-cache-deploy-hil.json`](evidence/20260804-stream-cache-deploy-hil.json)
及
[`evidence/20260804-raw-body-cache-baseline-hil.json`](evidence/20260804-raw-body-cache-baseline-hil.json)。

## 后续优化顺序

1. 为 Data ACK 增加有界滑动窗口，测量 Host->Node 接收与 DMA2/DMA3 的真实 overlap；
   维持每 task/port queue 上限和失败后明确 recovery。
2. 把 `task_create_many` 扩展到 dynamic recipe，并把多模型 build、lease、placement 和 WAL
   准备纳入同一事务。
3. 评估缓存持久化或 Cluster 主动预热；在此之前缓存仍是 Node 进程级性能提示，不能作为
   正确性唯一来源。
4. 为 SPK 定义单一 tick source/event-only secondary ingress，并以 bit-exact HIL 为门禁。
5. 在真实并发事件流上测试队列、公平性和 tail latency；不要用人为等待放大吞吐收益。

## 官方 Cluster 的 Deploy READY 边界（2026-08-14）

Rust `task_create_many` 的离线/自有 Cluster 原子批处理能力不能外推到官方
`DarwinOS-Cluster`。真板上连续 `TaskCreate` 两个 2-core task 时，资源表会先显示
`2 task / 4 cores`，但两条 Deploy 在约 54 ms 内同时发往同一个官方 Node 后均未完成；
后续 `TaskSetTickLen` 停在 `Wait for task deploy to end`，app-scoped release/uninstall 也被
同一 app worker 阻塞。

因此连接官方 Cluster 的 runner 必须执行：

```text
TaskCreate(task N)
-> 等资源登记
-> quiet period
-> TaskSetTickLen(task N) 作为 READY fence
-> READY 后才允许 TaskCreate(task N+1)
```

资源登记不是 READY。批量 resident 的正确优化方向是为官方 API 增加显式 Deploy ACK/状态，
在此之前禁止并发发起同 Node Deploy；并行化应从 READY 后的安全操作与 Rust 自有 Cluster
capability 分开签发。
