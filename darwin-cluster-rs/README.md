# darwin-cluster-rs

单主板 Darwin3 的 Cluster 替代实现。它在 Host 上运行，保留现有
`sys_os_api-3.0.1` / `wuyuan.runtime.RuntimeOS` 的 ZMQ RPC 调用面，并可直接从 `.dpk`
或解包后的编译配置按显式/自动 placement 生成完整 `DrwMessage` 生命周期和多模型
registry，不再要求官方 Cluster 抓包。

当前运行服务边界是单主板、多个 active task。静态 `registry.json` 在安装阶段确定
task ID/offset；动态 `recipes.json` 则在每次 `task_create` 按当前空闲核和所选 DMA I/O
边分配并生成 placement bundle，支持同一模型多实例。受控 97-core 模型已完成官方抓包
逐字节验证；77-core、81 类 persistent DVS 已在相同 placement 下完成官方/Rust wire
对齐和真实 RuntimeOS/Darwin 输出闭环：单包及 1/10-tick 分块均得到 1,338 个 spike、
类别 50，81 维输出逐项一致。DVS 与 fanout 的 174-core 同时驻留、交替执行和独立释放
也已通过。共享 Node transport 现支持 Deploy/SPK/READ 先发后收；Rust Node 可对端口
不相交的 Deploy 做原子双 DMA round，但 SPK 始终保序执行。真板证明多个 DMA ingress
分别注入 tick marker 会破坏全局时间语义，不能仅凭 tick 数、时间相位和端口不相交就
并行执行。自动聚合默认关闭，完整 A/B 见多任务并行文档。
公开 Rust RPC 现支持 `task_create_many`，可一次准备 2..8 个 static/versioned task，并按
Deploy part 形成跨任务 wave。连接 Rust Node 时还可选择有界流式冷部署和内容寻址热引用；
双 97-core 真板上，Node 预解析缓存把重复部署从 `2832.52 ms` 降到 `330.09 ms`，同时
仍完整执行 Node->Darwin DMA。
运行服务还支持不可变 Registry Catalog：候选目录可在线发布/激活，已部署任务钉住原
artifact，旧版本在所有内存与 WAL 引用释放前不能卸载。

## 已实现边界

```text
App / RuntimeOS
  -> RuntimeOS RPC (ZMQ REQ/REP)
  -> darwin-cluster-rs (Host)
       bundle registry + per-task lifecycle
       recipe registry + create-time placement/bundle generation
       exact core ledger
       versioned registry catalog + artifact digest
       durable task journal + deployment identity reconcile
       pipelined Node transport + inference microbatch
       capture-free fixed-placement bundle builder
       dynamic spike generation
       output tick/global-ID decode
  -> DrwMessage (ZMQ PUSH/PULL)
  -> darwin-node-rs (Node ARM)
  -> DMA / Darwin
```

跨层 `task_id/spk_id/request_id` 关联、各阶段耗时边界和 JSONL 使用方法见
[docs/UNIFIED_TRACING.md](docs/UNIFIED_TRACING.md)。
多任务 Deploy/SPK 的准入条件、应用提交方式、回退语义和测量方法见
[docs/MULTITASK_PARALLELISM.md](docs/MULTITASK_PARALLELISM.md)。
DPK 到 DMA 的五层缓存对象、key、绑定与回退边界见
[docs/LOADING_CACHE.md](docs/LOADING_CACHE.md)。
Official Cluster 与 Rust Cluster 的 Node-facing wire 可用 `wire-diff` 自动比较：它只
归一化一一对应的 request/task identity 和 READ 四-flit 状态记录的异步到达顺序，
Deploy/SPK payload 仍要求 exact。用法、负例和真板抓包结果见
[docs/WIRE_DIFFERENTIAL.md](docs/WIRE_DIFFERENTIAL.md)。

当前 RPC API：

```text
task_create
task_create_many (Rust private RPC extension, 2..8 static/versioned tasks)
task_release
task_input_spike
task_output_spike
task_set_tick_len
core_reset
core_state_write
clst_hal (get_resource_type 8/9)
registry_catalog_status/install/activate/uninstall (Rust private management API)
```

`task_input_spike` 异步返回 task-local `spk_id`，worker 执行推理，随后
`task_output_spike` 阻塞并消费结果。消费后的 ID 可以循环复用，不会在长时间
persistent stream 中永久占用 16-bit ID 空间。`core_reset` 和
`core_state_write` 只适用于对应 bundle 的静态 Reset/Write 模板，不支持任意 core
state 操作。二者是显式状态边界；连续 `task_input_spike` 不会隐式清状态。

`task_create` 同时兼容 RuntimeOS 的内联、JSON 文件和有序切片
`global_neuron_id_map`；协议形态、限额与真实 ResNet 映射证据见
[docs/RPC_GLOBAL_MAP.md](docs/RPC_GLOBAL_MAP.md)。

`task_create_many` 的每个 task 使用相同字段，但只接受内联或 JSON 文件 map，不接受多路
binary slice。所有 placement/allocation/WAL 准备完成后才发 Deploy wave；dynamic recipe
尚未接入该批量事务。Rust Node 私有部署优化默认关闭，配置、fallback 顺序和 HIL 结果见
[docs/MULTITASK_PARALLELISM.md](docs/MULTITASK_PARALLELISM.md)。

## 受控模型

`bundles/fanout-f32-local-offset-4-1-v2` 的固定属性：

| 属性 | 值 |
|---|---:|
| task ID | 1 |
| placement offset | (4, 1) |
| region | (4,1) -> (16,9) |
| input global IDs | 1025 |
| output lookup | 1 / 1，完整 |
| 时间步 | 8 data + 2 drain |
| input DMA port | 2 |
| Deploy | 2 parts |

bundle 保存 NodeReset/Deploy/Reset/Write/Read/Destroy wire 和 input/output metadata。
这些文件既可由历史抓包导入，也可由 `hardware-*.bin`、`reset_config.json`、
`input_neuron.json`、`output_axon_terminal.json` 和显式单板参数重新生成。SPK 在运行时
按输入 ID 和 tick 动态生成；SetTickLen 按 RPC 参数改写。Read 是可选命令：状态解码
模型使用 Read，仅通过输出 spike 解码的模型不发送 Read。

第二模型为 `dvsgc81_persistent_stream_benchmark.dpk`：14x13 逻辑 grid、77 个有效核、
8192 个输入 ID、81 个输出 ID、50 data + 5 drain ticks。在合法 offset `(8,1)` 下生成
两段 Deploy；真实 RuntimeOS 的两次连续 run 在 Node 侧表现为一次 Reset/Write 加两次
SPK，中间不清状态。

## 使用

推荐用安装清单一次生成多个 bundle 和 registry：

```json
{
  "format_version": 1,
  "board_id": 0,
  "board_node_id": 0,
  "input_dma_port": 2,
  "tick_len_ms": 1,
  "placement_policy": "best_fit",
  "sync_target": {
    "ip": "172.31.111.35",
    "port": 9217,
    "board_id": 0,
    "node_id": 32768
  },
  "models": [
    {
      "name": "dvs81",
      "model_path": "/runtime/dvs81",
      "source": "/path/to/dvs81.dpk",
      "tick_count": 55,
      "drain_ticks": 5,
      "verification_input_id": 0
    },
    {
      "name": "fanout",
      "model_path": "/runtime/fanout",
      "source": "/path/to/unpacked/fanout-config",
      "tick_count": 10,
      "drain_ticks": 2,
      "control_input_id": 1024,
      "verification_input_id": 0
    }
  ]
}
```

```bash
cargo run --offline -- registry-install install-manifest.json installed-registry
```

`task_id` 和 `offset` 均可按模型显式指定；省略时先保留全部显式 placement，再按有效
核数降序用共享 exact-mask 账本自动分配。`.dpk` 可用 `selector` 选择内部 config，
目录 source 不接受 selector。构建先写入同目录隐藏 staging，全部 bundle 验证且生成的
`registry.json` 和 `recipes.json` 均可重载后才用 rename 原子发布；失败会删除 staging，
输出目录必须不存在。输出还包含自包含 `configs/`，动态服务不再依赖原始 DPK。
完整字段、算法和证据见 [docs/REGISTRY_INSTALL.md](docs/REGISTRY_INSTALL.md)。

也可以手工构建单个固定 placement bundle。读取 archive 需要系统 `unzip`：

```bash
cargo run --offline -- bundle-build-dpk \
  /path/to/config/model /tmp/model-bundle model-name \
  1 0 4 1 0 2 10 2 1024 0 1 \
  172.31.111.35 9217 0 32768
```

参数依次为 task ID、board/node ID、offset x/y、top source y、DMA port、总 tick、
drain tick、control input ID、验证 input ID、默认 tick ms，以及 Node sync
IP/port/board/node。无控制 spike 时传 `none`；输出目录必须不存在。构建前会校验
24x24 边界、575-core 可分配域（仅 `(0,0)` 为系统保留核）、大小核类型和
`CoreUsageList`/hardware 文件一致性。

离线检查：

```bash
cargo run --offline -- bundle-inspect \
  bundles/fanout-f32-local-offset-4-1-v2

cargo run --offline -- bundle-verify \
  bundles/fanout-f32-local-offset-4-1-v2
```

直接驱动 Node：

```bash
cargo run --offline -- run-repeat \
  bundles/fanout-f32-local-offset-4-1-v2 \
  tcp://172.31.111.35:9217 \
  tcp://0.0.0.0:49327 \
  tcp://0.0.0.0:49328 \
  0 8
```

为 RuntimeOS 提供 RPC：

```bash
cargo run --offline -- rpc-serve \
  tcp://127.0.0.1:18089 \
  bundles/fanout-f32-local-offset-4-1-v2 \
  /darwin-cluster-dpk-inspect-20260731/config/fanout_f32_local \
  tcp://172.31.111.35:9217 \
  tcp://0.0.0.0:49327 \
  tcp://0.0.0.0:49328
```

`model-path-alias` 必须匹配 RuntimeOS 在 RPC 中实际发送的路径。RuntimeOS 可能把
Host 路径改写为虚拟/容器路径。offset 只接受自动放置的全负值，或 bundle 固定的
`[0,4,1]`。

为多个预放置模型提供同一个 RPC 服务，使用 registry：

```json
{
  "format_version": 1,
  "board_id": 0,
  "models": [
    {"model_path": "/runtime/path/model-a", "bundle": "/data/bundles/model-a"},
    {"model_path": "/runtime/path/model-b", "bundle": "/data/bundles/model-b"}
  ]
}
```

```bash
cargo run --offline -- rpc-serve-registry \
  tcp://127.0.0.1:18089 registry.json \
  tcp://172.31.111.35:9217 \
  tcp://0.0.0.0:49327 \
  tcp://0.0.0.0:49328
```

上面是无持久状态的兼容入口。需要进程崩溃保护时使用 managed 入口，并把 journal 放在
独立可写的运行目录：

```bash
cargo run --offline -- rpc-serve-registry-managed \
  tcp://127.0.0.1:18089 registry.json \
  /var/lib/darwin-cluster/task-journal.json \
  tcp://172.31.111.35:9217 \
  tcp://0.0.0.0:49327 \
  tcp://0.0.0.0:49328 \
  refuse \
  20000000 \
  8000000
```

它与动态服务使用相同的 `deploying/active/releasing` WAL 和 `refuse/reset` 策略。只含
一个 bundle 的 registry 也可使用该入口，替代非托管 `rpc-serve`。

需要在线升级已安装 registry 时，先把普通安装目录导入 versioned catalog，再启动
catalog managed 服务：

```bash
cargo run --offline -- registry-catalog-create \
  /var/lib/darwin-cluster/catalog v1 installed-registry-v1

cargo run --offline -- rpc-serve-catalog-managed \
  tcp://127.0.0.1:18089 \
  /var/lib/darwin-cluster/catalog \
  /var/lib/darwin-cluster/task-journal.json \
  tcp://172.31.111.35:9217 \
  tcp://0.0.0.0:49327 \
  tcp://0.0.0.0:49328 \
  refuse

cargo run --offline -- registry-catalog-publish \
  tcp://127.0.0.1:18089 v2 installed-registry-v2 activate
```

激活只影响后续 `task_create`；已有任务的版本号和 SHA-256 同时保存在内存、WAL 和
资源查询中。服务进程持有 catalog 独占锁，发布通过 staging copy、三次摘要比较、目录
rename 和 `catalog.json` 原子提交完成。完整操作与故障窗口见
[docs/VERSIONED_REGISTRY.md](docs/VERSIONED_REGISTRY.md)。管理 API 没有独立认证，RPC
endpoint 必须限制在 loopback 或受保护 IPC。

registry 启动时预加载 bundle，并拒绝重复 model alias、重复 task ID 和混用
`board_node_id`。`task_create` 再用精确 `CoreUsageList` 做冲突检查。Type 9 NodeReset
只在共享 Node 首次初始化时发送一次；后续任务直接 Deploy。某个任务 Destroy 后，其他
驻留任务仍可继续运行。managed 入口的崩溃恢复状态机见
[docs/MULTI_TASK_REGISTRY.md](docs/MULTI_TASK_REGISTRY.md)。

让 RuntimeOS 的负 offset 请求真正按当前资源动态放置，使用同一安装目录中的 recipe
registry：

```bash
cargo run --offline -- rpc-serve-recipes \
  tcp://127.0.0.1:18089 installed-registry/recipes.json \
  /tmp/darwin-recipe-cache \
  tcp://172.31.111.35:9217 \
  tcp://0.0.0.0:49327 \
  tcp://0.0.0.0:49328 \
  refuse
```

`offset=[-1,-1,-1]` 使用模型/default placement policy；显式 `[board,x,y]` 会原子保留
指定 exact mask。recipe 若由 manifest 的显式 offset 生成则保持 pinned。task ID 优先
使用安装期 ID，被同模型另一实例占用时改取最小空闲 ID。bundle 以 compiler config 和
全部 wire 参数的 SHA-256 保存到不可变 `variants/`；miss 在 staging 中构建并原子发布，
hit 重新验证 descriptor、manifest 和 SPK fixture。Deploy 前的构建/映射校验失败会回滚
core；Deploy 一旦开始，通信失败无法证明 Node 未接收，服务会保留 allocation 和
`deploying` 日志并冻结。release 撤销 session lease，但保留 variant 供后续相同
task/offset 复用。

最后两个参数是可选的 cache 上限和低水位，单位为 logical bytes；省略或传
`unbounded` 保持无上限。只有 cache 总量超过上限时才按最近使用时间淘汰到低水位。
当前正在创建/运行的 session lease，以及 `deploying`、`active`、`releasing` 任一 WAL
记录引用的 variant 都会被 pin；不能解析到受管 variant 的 WAL 会使 trim 保守拒绝。
新 variant 必须先完整构建并原子发布后才能淘汰旧项，因此磁盘仍需容纳一次短暂峰值。

动态服务在 cache 根目录维护 `task-journal.json`。默认/显式 `refuse` 在发现上次进程
留下任何任务时拒绝启动，而且不会先连接 Node。确认该 Cluster 独占整块单板后，可改用
`reset`：启动线程先发送 Type 9 NodeReset，收到成功回复后才清空日志并开放 RPC。该操作
会删除 Node 上的全部驻留任务，不能用于多个控制面共享一块板的场景。日志可离线查看：

```bash
cargo run --offline -- task-journal-inspect \
  /tmp/darwin-recipe-cache/task-journal.json
```

Cluster 已停止时，可读取持续运行的 Rust Node 驻留表；这是私有只读扩展，不访问 DMA，
官方 Node 不支持：

```bash
cargo run --offline -- node-status \
  tcp://172.31.111.35:9217 \
  tcp://0.0.0.0:49327 \
  0
```

输出包含 Node 进程 epoch、recovery flag、时间奇偶，以及每个 task 的 Deploy 分片数、
deployment SHA-256、sync target 和 tick flit。Node 的 reply endpoint 是固定 PUSH 目标，
查询方必须在正常 Cluster 停止后绑定该地址。

可把同一 Node v2 状态与磁盘 WAL 做只读对账：

```bash
cargo run --offline -- node-journal-reconcile \
  /tmp/darwin-recipe-cache/task-journal.json \
  tcp://172.31.111.35:9217 \
  tcp://0.0.0.0:49327 \
  0
```

exact verdict 只证明 Node 接收的有序 Deploy body 与 WAL 一致；神经元状态、Host codec、
pending output 和 RuntimeOS session 仍不可恢复，因此当前不会自动 adopt 或直接清 WAL。

详细状态机、崩溃窗口和 RuntimeOS 实验见
[docs/TASK_JOURNAL.md](docs/TASK_JOURNAL.md)。

`status` 和 `trim` 使用独立 maintenance lock，可以在 Cluster 运行时检查和收敛配额；
`trim` 不会删除 lease/WAL pin 的 variant，无法降到上限时用 `pressure_bytes` 明确报告。
GC 只清理无内核锁持有者的遗留 session；prune 需要 cache 独占锁，任何活跃 Cluster
都会使其拒绝执行：

```bash
cargo run --offline -- recipe-cache-status /tmp/darwin-recipe-cache
cargo run --offline -- recipe-cache-trim /tmp/darwin-recipe-cache 20000000 8000000
cargo run --offline -- recipe-cache-gc /tmp/darwin-recipe-cache
cargo run --offline -- recipe-cache-prune /tmp/darwin-recipe-cache
```

详细事务与实验证据见 [docs/DYNAMIC_PLACEMENT.md](docs/DYNAMIC_PLACEMENT.md)。

原 `sys_os_api.APIClient.clst_hal` 可查询单板资源：type 8 返回 task list、每任务有效
核数和整体占用率；type 9 返回一个 24x24 core matrix，其中 `7/2/1` 分别表示系统
保留、任务占用和空闲。跨 Cluster 发现 type 7 不在当前单主板边界内。

## Official/Rust Wire Gate

```bash
cargo run --offline --bin darwin-cluster-lab -- \
  wire-diff \
  /path/to/official-capture \
  /path/to/rust-cluster-records \
  /tmp/wire-diff.json
```

保留的 97-core fanout 真板抓包得到 37/37 task request payload、2/2 Deploy、8/8 SPK
request、8/8 SPK reply exact；8/8 READ 在 16,384 条四-flit 状态记录上语义相同，raw
body 因 NoC/DMA 异步返回为 0/8 exact。修改一个 READ value 的负例会以
`changed_values=1` 失败。这里是旧抓包的离线差分，不是 2026-08-03 新真板运行。

## 2026-08-02 单主板 HIL

- 官方 Cluster + Rust Node 完成 Type 9 物理 reset，并运行 97-core fanout；两段 Deploy
  为 5,211,520 B 和 2,529,632 B，uniform/burst 样本均有有效输出。
- Rust Cluster + Rust Node 同时运行 DVS task 1 `(0,7)`/77 核和 fanout task 2
  `(0,0)`/97 核。资源变化为 `[1,2]/174 -> [2]/97 -> []/0`，释放 DVS 后 fanout 仍可
  SPK/Read。
- DVS 55 ticks 后切换 fanout 10 ticks 暴露 Node 时间相位对齐的 RX marker 泄漏；Node
  修复为接收并丢弃四路对齐回复后通过。
- fanout 贴物理 `y=0` 暴露 output lookup 的片内 source 计算错误。实际 flit header 为
  `0x98002002`；builder 现在分别表示 axon target、最后一个片内 router 和片外目的坐标。
  修复未改变 Deploy wire。
- 官方 DPK/RuntimeOS + Rust Cluster + Rust Node 在 DVS task 2 `(0,11)`、bottom/DMA3
  上完成 81 类真板输出。两段 Deploy 与官方逐字一致，输入 body 除 request ID 外一致；
  单包和 1/10-tick stateful chunk 均输出 1,338 spikes、预测 50，81 维计数 bit-exact。
  机器证据见
  [docs/evidence/20260802-dvs-output-fullstack-hil.json](docs/evidence/20260802-dvs-output-fullstack-hil.json)。
- 保持真实 DVS 驻留时 `SIGKILL` Cluster，`node-status` 读到 parity 1、两段 Deploy 和
  DMA2 tick flit；显式 Type 9 后 task 表与 WAL 清空。
- status v2 复验中，Node 与 WAL 的 deployment SHA-256 精确一致，跨进程 verdict 为
  `exact_active_residency`；摘要全 0 的副本得到 `divergent/identity_mismatch`。Type 9
  后同一 epoch 下 Node/WAL 均为空。证据见
  [docs/evidence/20260802-deployment-identity-reconcile-hil.json](docs/evidence/20260802-deployment-identity-reconcile-hil.json)。
- 保持 v1 DVS 驻留时在线发布/激活 v2，旧版本卸载因 task 1 引用被拒绝；Destroy 后
  v1 才能删除。随后 v2 的 97-core fanout 完成 Deploy/推理/Read/Destroy，最终 catalog
  只剩 v2，WAL 与 Rust Node task 表均为空。证据见
  [docs/evidence/20260802-versioned-registry-hil.json](docs/evidence/20260802-versioned-registry-hil.json)。
- 动态 recipe 以 `20,000,000 / 8,000,000 B` 上限/低水位通过真实 Darwin：DVS
  18,774,122 B 驻留时强制 `max=1` 在线 trim，因 lease+WAL pin 淘汰 0 B，并报告
  18,774,121 B pressure；释放后 fanout 7,861,938 B 与 DVS 按 LRU 互相淘汰，重建后的
  DVS 再次命中。五次 create 均完整 Deploy 和真推理。证据见
  [docs/evidence/20260802-dynamic-cache-quota-hil.json](docs/evidence/20260802-dynamic-cache-quota-hil.json)。
- 测试后官方 Node/Cluster 已恢复为 `1 node / 0 task`。机器可读证据见
  [docs/evidence/20260802-single-board-hil.json](docs/evidence/20260802-single-board-hil.json)。

## 验证状态

- `cargo test --offline`：112 个测试通过（lib 109、CLI 3；另有 1 个显式 ignored IPC HIL）。
- `cargo clippy --offline --all-targets -- -D warnings`：通过。
- 受控模型两段 Deploy 和 7 类生命周期消息由 DPK 生成后与官方抓包逐字节一致。
- 无抓包 bundle 与历史 bundle 递归比较时仅 `bundle.json` 的名称不同。
- 真实 `wuyuan.runtime.RuntimeOS` 已在无抓包 bundle 上完成 create/reset/run(10
  ticks)/release。
- 81 类 DVS 从原始 DPK 直接生成；与解包目录生成结果逐文件一致。offset `(8,1)` 下
  `create -> reset -> run(55) x2 -> release` 本地闭环通过，Node 命令中无 Read，且两次
  SPK 之间无 Reset/Write。
- allocator 使用 24x24 bitmap、`CoreUsageList` 精确 mask 和逐核大小核校验，支持
  first-fit/best-fit、稀疏矩形交错、释放、Deploy 前失败回滚，以及 Deploy 不确定失败时
  保留占用并冻结。当前还按 top/right/bottom/left DMA 边约束候选 placement；无固定
  offset 的 bottom DVS 自动落在 `(0,10)`、region 到 `y=22`、输入 source 为 `y=23`。
- 真实 Python RuntimeOS 已通过本地双任务闭环：77-core DVS/task 1 放在 `(8,1)`，
  97-core fanout/task 2 放在 `(4,14)`；Node 只收到一次 NodeReset，两个任务各自 Deploy
  和 Reset/Write。Destroy task 1 后，task 2 再次 SPK/Read 成功。
- 真实 `sys_os_api.APIClient` 在同一闭环中查询 type 8/9：双任务为 `[1,2]` 和 174
  allocated cores，释放 task 1 后为 `[2]` 和 97，全部释放后为 `[]` 和 0。
- `registry-install` 已直接混合读取原始 DVS `.dpk` 和 fanout 编译目录，自动分配为
  DVS/task 1 `(0,7)` 77 核、fanout/task 2 `(0,0)` 97 核。两个 bundle fixture 均
  exact；真实 RuntimeOS/mock Node 再次完成双任务驻留、交替推理和独立释放，命令总数
  20 且只有一次 NodeReset。
- 一次故意无效的输入 source coordinate 在 bundle 构建中被拒绝；最终目录未出现，
  staging 无残留，验证了失败回滚而不是半发布。
- 边界约束加入前的 recipe mock 实验曾把同一 DVS 放在 `(0,0)`/`(8,10)`，并将
  DVS+fanout 放在 `(0,0)`/`(0,12)`；它验证了 exact-mask、lease 和任务隔离，但不是当前
  DMA 可达性证明。当前实现会拒绝不满足配置 I/O 边的候选，真板入口由上述 bottom/DMA3
  Gate 覆盖。
- 内容寻址 variant cache 已用真实 RuntimeOS 验证：DVS prepare 从 331.9 ms 降到
  69.7 ms，fanout 从 85.2 ms 降到 10.3 ms；Cluster create total 分别降低 45.6% 和
  29.0%。Node 仍为四次 create 各发送两段 Deploy，缓存没有跳过 Darwin 部署。
- Rust Node 的 Deploy cache 与 Cluster variant cache 分层独立：前者缓存预解析 DMA
  template、用 272 B key 引用触发完整 Darwin 重部署；后者缓存 Host 构建产物。双 97-core
  的预解析 Node cache 5 次平均 `330.09 ms`，相对同配置冷显式部署 `8.581x`，最终 task
  表为空。证据见
  [docs/evidence/20260804-stream-cache-deploy-hil.json](docs/evidence/20260804-stream-cache-deploy-hil.json)。
- cache/service 持有内核共享锁，prune 需要独占锁。隔离 PID 视图下活跃 prune 负向测试
  返回非零且两个 variant 保持；Ctrl-C 后 GC 只删除 session，variant 跨进程保留。
- 动态 cache 已支持在线 status、容量上限、低水位和 LRU。真板上活跃 DVS 的 lease 与
  WAL 同时阻止强制 trim；释放后 DVS/fanout 在 20 MB 上限下正确互相淘汰。单元测试还
  覆盖 stale session、WAL 跨 session pin、无法解析 WAL 时拒绝 trim 和启动时收敛。
- 多次创建 RuntimeOS 时，官方 Host SDK 每个 `APIClient` 独建但不主动关闭 ZMQ Context，
  一次 GC 析构导致 205.9 s 的 Host 假延迟；Cluster create 同次仅 1.617 s。新进程显式
  关闭 client 后复测为 1.679 s，因此该异常不属于 Cluster、Node 或 Darwin 部署延迟。
- managed 服务在 Deploy/Destroy 不确定失败时先持久化 `deploying/releasing`，保留核
  allocation 并冻结执行；已知 active task 仍可逐个释放，最终需要显式 `reset` 重启。
  WAL 生命周期、锁冲突和故障注入均有单元测试。
- 真实 RuntimeOS + Rust Cluster + Rust mock Node 先完成 Cluster `SIGKILL` 恢复实验：
  脏 `active` 日志默认拒绝启动；显式恢复只增加一条 NodeReset，随后 DVS 的
  `Deploy x2 -> SetTickLen -> Reset/Write -> SPK(55) -> Write -> Destroy` 成功，最终日志
  为空。随后同一状态查询和清场流程已由真实 Darwin HIL 覆盖。
- 同一 DVS task 在 Cluster 退出后由 `node-status` v2 读回 task 1、两段 Deploy、
  deployment SHA-256、DMA2 tick flit 和相同 Node epoch；WAL 正例/篡改反例分别判为
  exact/divergent。Type 9 后再次查询为同 epoch、空 task 表；因神经元与 Host session
  状态仍不可恢复，没有自动 adopt。
- mock 下游结果只用于隔离验证 RPC、wire 和故障注入；双任务正常路径已经通过真板。
- 2026-08-01 的 Type 9 ko 文件名失败已由 2026-08-02 复验关闭。

详细证据见 [docs/CAPTURE_FREE_DPK.md](docs/CAPTURE_FREE_DPK.md)。

## 明确不支持

- Registry Catalog 已支持不可变版本在线发布、active 切换和引用保护卸载，但不支持
  live task migration、自动 canary、健康门禁回滚或远端 artifact store。
- active task 的在线迁移：recipe 支持 create-time 动态放置，但任务 Deploy 后仍不能在
  保持神经元状态的同时搬迁。
- variant cache 不支持远端/shared artifact store、跨主机一致性或命中路径的增量完整性
  校验；当前每次 hit 仍完整读取并验证 bundle。`prune` 仍只用于停服后的整体清理，在线
  空间回收应使用 `recipe-cache-trim`。
- `task_create_many` 已支持 static/versioned registry；dynamic recipe 的多模型 build、lease
  与 placement 还没有批量事务。Deploy 双 DMA 已验证，但 SPK 同时 DMA 明确不支持，普通
  任务执行仍保证顺序和结果隔离。
- task migration、抢占、优先级、无损 active task 接管和跨进程资源租约。
- 多 Node 同步、relay、Tensor、timeslice 和导出调度。
- 任意 neuron/core state read/write。

下一阶段优先扩展本地 DPK corpus 兼容测试，补齐 App 包安装/启动/停止/卸载控制面与
Cluster daemon 工程，再做单板 admission、队列、公平性和优先级调度。deployment
identity reconcile 已完成；Node 侧只保留 DMA 故障注入和 daemon 工程，正常 FLIT/SNN
主路径不再需要通过协议猜测推进。
