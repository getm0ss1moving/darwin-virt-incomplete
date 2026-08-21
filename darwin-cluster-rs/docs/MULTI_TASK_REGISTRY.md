# 单主板多任务 Registry

更新日期：2026-08-02。

## 1. 目标与边界

`rpc-serve-registry` 在 Host 上用一个 RuntimeOS RPC 端点管理一块 Darwin3 主板，但它
保留为无持久状态的兼容入口。生产实验使用 `rpc-serve-registry-managed`，额外指定可写
journal 路径和 `refuse/reset` 恢复策略。多个模型可以同时处于 active/deployed 状态，
但所有 Node 命令经过同一个 worker 和同一条 ZMQ transport 串行发送。这里的“多任务”
表示空间共存、独立状态和可交替执行，不表示两个 DMA 推理事务同时占用芯片。

每个 registry 条目引用一个已经生成好的 v2 bundle。可以手工登记，也可以通过
[`registry-install`](REGISTRY_INSTALL.md) 从多个 `.dpk`/config 自动分配并原子生成。
bundle 内的 task ID、offset、
Deploy flit、输入路由和输出查找表严格一致，因此运行时只做准入和冲突检查，不改写
placement。

若需要 RuntimeOS 负 offset 的真实运行时分配或同模型多实例，使用安装器同时生成的
`recipes.json` 和 `rpc-serve-recipes`；见 [DYNAMIC_PLACEMENT.md](DYNAMIC_PLACEMENT.md)。

## 2. Registry 格式

```json
{
  "format_version": 1,
  "board_id": 0,
  "models": [
    {
      "model_path": "/runtime/path/model-a",
      "bundle": "/absolute/or/relative/bundle-a"
    }
  ]
}
```

相对 bundle 路径以 registry 文件所在目录为基准。`model_path` 是 RuntimeOS RPC 实际
发送的 alias，不一定等于 Host 文件系统路径。当前 SDK 会把某些 `/tmp/...` 路径改写
成根目录下的虚拟路径，应先从失败日志确认实际值，再登记 alias。

启动时检查：

- registry 版本和非空模型列表；
- model alias 唯一；
- task ID 唯一且由 bundle 自身提供；
- 所有 bundle 使用同一个 `board_node_id`；
- 精确 core footprint 可读取，旧 bundle 则回退为完整声明矩形。

## 3. 创建与资源提交

一次 `task_create` 按以下顺序执行：

1. 用 RPC `model_path` 查 registry。
2. 校验请求 offset 是全负自动值，或与静态 bundle 的 `[board,x,y]` 完全相同。
3. 校验 RuntimeOS condensed global ID map 覆盖所有输入和输出 ID，且反向映射唯一。
4. 在 575-core 账本中按 `CoreUsageList` 原子保留核心，并保持物理大核/小核类型。
5. managed 入口先 fsync `deploying`，再由 worker 发送 Deploy。
6. Deploy 成功后 fsync `active`，才把 task 放入 active task table。
7. 发送前失败回滚 core；发送后的不确定失败保留 core 和 journal 并冻结。

资源账本允许两个声明矩形相交，只要精确 active core mask 不相交。它不会允许两个任务
复用同一个物理 neuron core。

## 4. NodeReset 与共享 Transport

Type 9 NodeReset 会清空整个 Node task table、重建 DMA/AXI 运行环境，不能在每个模型
create 前发送。worker 的规则是：

```text
first create:       NodeReset -> Deploy -> SetTickLen
later create:                    Deploy -> SetTickLen
per-task boundary:               Reset -> initial Write
per-task inference:              SPK -> optional Read
per-task release:                release Write -> Destroy(task_id)
```

每个 task 有独立的 runtime 状态、request counter、16-bit `spk_id` 空间、输入/输出 ID
映射和未读取结果。worker 的结果 key 是 `(task_id, spk_id)`，所以两个任务同时使用
`spk_id=1` 不会串结果。`task_output_spike` 读取后消费结果和 ID；未读取结果在 task
release 时统一清除。

Destroy 只删除目标 task 的 Node 状态，不执行 NodeReset，也不影响其他驻留任务。

## 5. 不确定 Deploy 失败

第二个任务的 Deploy 如果在传输中失败，Host 无法判断 Node 收到了多少 part。此时不能
继续执行旧任务，也不能立即 NodeReset，否则会静默破坏仍驻留的任务。managed service
保留 `deploying` 和 allocation，并进入 frozen 状态：

- 拒绝 Infer、Reset、StateWrite、SetTickLen 和新 Deploy；
- 其他明确为 `active` 的任务仍可 release/Destroy；
- 不确定记录不会自动清除，后续 create 始终被拒绝；
- 重启默认 `refuse`；管理员确认独占单板后显式 `reset`，成功 Type 9 后清 journal。

Destroy 前先 fsync `releasing`。如果 release 本身失败，任务、core 和相位均保留，仍按
上述重启策略恢复。Rust Node v2 与 WAL 可对账驻留 task、Deploy 分片数、deployment
SHA-256 和 tick 状态；它能证明部署字节身份，但没有神经元状态、pending output 和
RuntimeOS session identity，所以 managed 服务仍只支持拒绝或整板清场，不支持无损重建
任务所有权。旧 `rpc-serve-registry` 仍采用进程内 frozen/回滚兼容语义，不应作为需要
崩溃一致性的入口。

## 6. 本地跨进程证据（2026-08-01）

真实 Python `wuyuan.runtime.RuntimeOS`、`darwin-cluster-rs` 和 Rust mock Node 以三个
独立进程完成以下组合：

| task | 模型 | offset | 有效核 | 时间步 | 输出方式 |
|---:|---|---:|---:|---:|---|
| 1 | DVS Gesture persistent | (8,1) | 77 | 50 + 5 drain | SPK，无 Read |
| 2 | fanout controlled | (4,14) | 97 | 8 + 2 drain | SPK + Read |

两区域在 y 方向分离，共占 174 个有效核。Node 记录的关键命令顺序为：

```text
NodeReset
Deploy(task 1) x2 -> SetTickLen(task 1)
Deploy(task 2) x2 -> SetTickLen(task 2)
Reset/Write(task 1) -> Reset/Write(task 2)
SPK(task 1)
SPK/Read(task 2)
Write/Destroy(task 1)
SPK/Read(task 2)
Write/Destroy(task 2)
```

只有一个 NodeReset。task 1 Destroy 后 task 2 的第二次推理仍成功，证明本地协议层的
task 作用域、共享 transport 和结果隔离成立。该实验使用 mock DMA，只能证明
RuntimeOS/RPC/Node wire 的本地闭环，不能替代双任务真板 HIL。

同一实验通过原始 `sys_os_api.APIClient.clst_hal` 查询资源：type 8 的 task list 和
type 9 的 24x24 core matrix 在三个阶段分别为 `[1,2] / 174 cores`、`[2] / 97
cores`、`[] / 0 cores`，系统保留核始终为 1。资源 RPC 只读取 Host 账本，没有向
Node 增加命令。

## 7. 自动安装闭环（2026-08-01）

`registry-install` 混合读取原始 DVS `.dpk` 和 fanout config，在不指定 task ID/offset
时自动得到 DVS/task 1 `(0,7)` 77 核与 fanout/task 2 `(0,0)` 97 核。两个声明矩形虽有
重叠，174 个有效 core 的 exact mask 不冲突。生成结果通过 bundle 自检和 registry
重载后才原子发布。

真实 RuntimeOS/mock Node 从该生成 registry 再次完成双任务闭环：资源值依次为
`[1,2]/174`、`[2]/97`、`[]/0`；Node 共收到 20 条命令和一次 NodeReset。故意设置错误
input source coordinate 的安装会失败，且不产生最终目录或 staging 残留。详细 manifest、
分配顺序和失败语义见 [REGISTRY_INSTALL.md](REGISTRY_INSTALL.md)。

## 8. 尚未覆盖

- 已 Deploy task 的状态保持迁移；create-time 任意合法位置重生成 bundle 已覆盖；
- priority、preemption、deadline 和公平调度；
- 多 transport、SPK 并行推进和显式 bulk-create；端口不相交的 Deploy 双 DMA 已单独验证；
- 已发布 registry 的在线增删、版本切换和回滚；
- 跨 Cluster 发现的 `get_resource_type=7`，以及真实 CPU/内存/神经元容量指标；
- DMA timeout/部分端口失败时，多任务账本与 Node recovery lock 的真板故障注入；
- 无损 task adopt/migration；WAL 和整板 Type 9 清场恢复已实现。

## 9. 单主板真板证据（2026-08-02）

自动安装 registry 在本地 Rust Cluster、远端 Rust Node 和真实 Darwin 上完成：

| task | 模型 | offset | 有效核 | 时间步 |
|---:|---|---:|---:|---:|
| 1 | DVS Gesture persistent | (0,7) | 77 | 50 + 5 drain |
| 2 | fanout controlled | (0,0) | 97 | 8 + 2 drain |

资源序列是 `[1,2]/174 -> [2]/97 -> []/0`，只有一次 NodeReset。关键命令顺序与本地
mock 实验一致：两任务各自 Deploy/SetTickLen/Reset/Write，随后 DVS SPK(55)、fanout
SPK/Read(10)、Destroy DVS、fanout 再次 SPK/Read、Destroy fanout。

DVS 的奇数 tick 数使共享硬件 parity 变为 1；切换到 parity 0 的 fanout 前，Node 执行
一次四路空 tick 对齐。真机首次运行发现该对齐轮的 RX marker 未被消费，污染了 fanout
SPK；修复为 drain 并丢弃四路回复后通过。这个 Gate 同时验证了 task scope、共享串行
transport、时间相位和独立 Destroy，不表示两任务 DMA 并行。

2026-08-03 又对相同 tick、不同 DMA 的两个 97-core task 做了并行 HIL。Deploy 双 DMA
round 有效，但 SPK 多入口 tick 会破坏输出时间轴，详见
[MULTITASK_PARALLELISM.md](MULTITASK_PARALLELISM.md)。

机器可读证据见
[evidence/20260802-single-board-hil.json](evidence/20260802-single-board-hil.json)。
