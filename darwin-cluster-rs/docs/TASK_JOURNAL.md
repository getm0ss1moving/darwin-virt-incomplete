# 单主板任务日志与崩溃恢复

更新日期：2026-08-02。

## 1. 为什么有状态查询仍不能直接接管旧任务

Rust Node 私有只读命令 `0x80000001` v2 可以列出当前进程 epoch、recovery lock、时间
奇偶、驻留 task ID、成功 Deploy 分片数、deployment SHA-256、sync target 数和各 DMA
port 的 tick flit。Cluster WAL 在发送第一段 Deploy 前持久化同算法的期望摘要。两者可
区分 Node 空表、task set 差异、部分 Deploy、完整且字节一致的 Deploy，以及摘要不一致。

但部署摘要只证明 Node 接收的有序 Type 3 body 与 Host bundle/WAL 一致。查询尚不包含
神经元瞬时状态、待消费或已发送输出、Host codec 和 RuntimeOS session identity。Cluster
进程重启后仍无法重建 RuntimeOS 的 `spk_id` 与 decoder 状态，也不能证明继续执行会把
结果交付给原请求者恰好一次。

因此当前只提供两个可证明安全的策略：

- `refuse`：日志非空就拒绝启动，不接触 Node。
- `reset`：先成功执行整板 Type 9 NodeReset，再清日志并从空板重新服务。

没有“忽略/强制清日志”入口，也不声称支持无损 `adopt`。

## 2. WAL 状态机

每个任务只处于以下三个磁盘相位之一：

```text
create:
  reserve/prepare/validate
    -> fsync Deploying
    -> Node Deploy
    -> fsync Active
    -> expose active task

release:
  Active
    -> fsync Releasing
    -> Node Destroy
    -> release Host ledger/runtime
    -> fsync remove record
```

`Deploying` 表示 Node 可能完全没有加载、部分加载或已经加载；`Releasing` 表示 Destroy
可能未到达或已经生效。两者都不能靠 Host 猜测完成状态。`Active` 只证明旧 Cluster 曾
完成 Deploy 和日志提交，不证明重启时 Node 状态仍存在。

Deploy 前的 bundle 构建、global ID map 校验等失败仍可直接回滚，因为尚未发送硬件
命令。Deploy/Destroy 开始后的失败则保留日志与 core allocation，并冻结 create、推理、
reset、state write 和 tick 修改。release 不受全局 fence 阻止，以便继续销毁仍明确
`Active` 的其他任务。

## 3. 持久化与互斥

动态 recipe 服务默认使用：

```text
<cache-root>/task-journal.json
<cache-root>/task-journal.lock
```

JSON 包含 `format_version`、`board_id`、单调递增 `generation`，以及每个任务的 task ID、
model path、持久 variant 路径、offset、tick length 和 phase。每个新部署还成对记录
`deploy_commands` 与 `deployment_sha256`；它们在任何 Deploy DMA 前 fsync。versioned
registry 任务另成对记录 `registry_version` 与 `artifact_sha256`。旧 format v1 日志缺少
这些可选字段时仍可读取，但部署身份只能判为 `unverifiable`；Catalog 服务会用
`bundle_root` 反查版本，无法反查则禁止卸载任何 artifact。每次更新执行：

1. 在同目录创建唯一 staging 文件。
2. 写完整 JSON 并 `fsync` 文件。
3. 原子 `rename` 覆盖正式文件。
4. `fsync` 父目录。

Cluster 全生命周期持有 lock 文件的内核独占锁；第二个进程不能同时管理同一 journal。
启动会清理上次崩溃遗留的 staging，但不会自动清正式记录。

动态 recipe cache 的在线淘汰把 WAL 视为独立于 session lease 的第二层 pin。只要记录仍是
`Deploying`、`Active` 或 `Releasing`，其 `bundle_root` 指向的受管 variant 都不可淘汰。
这是处理 Cluster 崩溃窗口所必需的：进程退出会让 session lease 失活，但 Node 上可能仍
存在完整或部分 Deploy，后续诊断/清场仍需要原 variant。若 WAL 路径逃出 cache、variant
key 无效或目标不存在，`recipe-cache-trim` 会列出 `unresolved_journal_task_ids` 并整体
拒绝，而不是把无法证明无引用的目录当作 LRU 候选。只有 Destroy 成功并 fsync 删除 WAL
记录后，该 variant 才可能在没有其他 lease/WAL 引用时回收。

## 4. 启动策略

默认策略是 `refuse`：

```bash
darwin-cluster-lab rpc-serve-recipes \
  <rpc-bind> <recipes.json> <cache-root> \
  <node-endpoint> <reply-bind> <manage-bind> refuse
```

若日志非空，进程在创建 Node transport 和开放 RPC 之前返回错误。管理员确认单板由该
Cluster 独占、允许丢弃旧任务后，显式改为：

```bash
darwin-cluster-lab rpc-serve-recipes \
  <rpc-bind> <recipes.json> <cache-root> \
  <node-endpoint> <reply-bind> <manage-bind> reset
```

worker 要求当前内存 runtime 为空，发送 canonical Type 9，且必须收到回复。只有成功后
才清 journal；失败会保留原记录并退出。恢复成功后 worker 已处于 initialized 状态，首个
新任务直接 Deploy，不再重复发送初始化 NodeReset。

警告：Type 9 是整板清场，不是按 task 回滚。多个用户、多个 Cluster 或其他控制面共享
一块 Node 时不能使用该恢复策略。当前实现的正确性前提是“单主板、单 Cluster owner”。

## 5. 观测

离线读取日志：

```bash
darwin-cluster-lab task-journal-inspect <task-journal.json>
```

Cluster 已停止且 reply endpoint 已释放时，可以直接查询 Rust Node：

```bash
darwin-cluster-lab node-status \
  tcp://172.31.111.35:9217 \
  tcp://0.0.0.0:49327 \
  0
```

结果是 `rust-node-status-v2` JSON。该命令是 Rust-to-Rust 私有扩展，官方 Node 不支持；
查询不访问 DMA，即使 Rust Node 已进入 recovery lock 仍可执行。Node 的 data PUSH 地址在
启动时固定，因此诊断进程必须绑定同一个 reply endpoint，不能与正常 Cluster 同时运行。
运行中仍使用 `clst_hal` type 8/9 查看 Cluster 自己的账本。

同一条件下可直接把 WAL 与 Node 驻留表对账：

```bash
darwin-cluster-lab node-journal-reconcile \
  <task-journal.json> \
  tcp://172.31.111.35:9217 \
  tcp://0.0.0.0:49327 \
  0
```

verdict 为 `clean`、`exact_active_residency`、`exact_uncertain_residency`、
`unverifiable`、`divergent` 或 `node_recovery_required`。该命令始终只读；除 `clean`
外都不会建议直接清 WAL，当前所有驻留任务结果也都固定 `adoptable=false`。

运行中的 `clst_hal` type 8/9 task list 对 managed task 增加 `journal_phase`。不确定 Deploy
虽未进入 active runtime，仍会出现在资源视图中并保留其核，防止后续任务覆盖可能已写入
Darwin 的区域。versioned task 还返回 `registry_version` 和 `artifact_sha256`，用于把
Host 资源视图与不可变部署产物对应起来。新 managed task 还返回
`deployment_sha256` 和 `deploy_commands`，用于与 Node v2 交叉检查。

动态 cache 本身可用 `recipe-cache-status <cache-root>` 在线观测；输出会分别报告 lease
bytes、WAL referenced count、合并后的 pinned bytes、逐 variant `evictable` 状态和无法
解析的 WAL task ID。`recipe-cache-trim` 若因 pin 无法收敛，会保留数据并报告
`pressure_bytes`，该值是容量压力而不是错误地宣称已达到配额。

## 6. 2026-08-02 崩溃恢复实验

环境为真实 `wuyuan.runtime.RuntimeOS`、本地 Rust Cluster 和持续运行的 Rust mock
Node；mock DMA 只回显 tick，因此这不是 Darwin 真板恢复证据。

1. 全新 cache 启动 `refuse` 服务，RuntimeOS 创建 77-core DVS task 1 `(0,0)`。
2. journal generation 2 为 `active`；Node 收到 request 0..3：
   `NodeReset, Deploy, Deploy, SetTickLen`。
3. 对 Cluster 执行 `SIGKILL`，Node 不停；随后终止旧 RuntimeOS 进程。
4. 默认重启返回非零：`requires recovery for [1:Active]`。Node 记录仍只有四条请求。
5. 以 `reset` 重启；request 4 是唯一恢复 NodeReset，journal generation 3 清空。
6. 新 RuntimeOS 命中相同 variant，完成 55 tick run/release。request 5..12 为：
   `Deploy, Deploy, SetTickLen, Reset, Write, Spk, Write, Destroy`，没有第二条初始化 reset。
7. 最终 journal generation 7，`tasks=[]`。

首次 create 的 Cluster 时间为 582.897 ms（prepare miss 324.860 ms、Deploy
256.578 ms）；恢复后 create 为 327.721 ms（prepare hit 62.555 ms、Deploy
263.697 ms）。恢复机制没有跳过模型重载，NodeReset 后必须重新 Deploy。

机器可读摘要见 [evidence/20260802-task-journal-recovery.json](evidence/20260802-task-journal-recovery.json)。

## 7. 尚未实现的无损恢复

Rust 私有查询已返回进程 epoch、驻留 task ID、deployment digest、tick 参数和
DMA/runtime recovery flag；WAL 还提供生命周期 phase。要支持不清板接管，至少还需明确
in-flight request、待消费/已发送输出、Host session/codec 状态和神经元状态的恢复边界，
并设计 exactly-once 或可接受的 replay 语义。当前摘要只能证明部署身份，不能证明运行
状态一致。

静态 registry 已提供 `rpc-serve-registry-managed`，要求显式传入独立可写 journal 路径；
只含一个模型的 registry 也可覆盖单 bundle 场景。旧 `rpc-serve` 和
`rpc-serve-registry` 仍保留为非托管兼容入口，不应作为需要崩溃一致性的生产路径。

## 8. 2026-08-02 v1 驻留状态实验（历史）

真实 RuntimeOS 创建 DVS task 1 后，Rust Node 收到
`NodeReset -> Deploy x2 -> SetTickLen`。强停 Cluster、保持 Node 不退出，再由
`node-status` 接管原 reply endpoint，返回：

```text
epoch=1795140056062241486 recovery=false parity=0
task=1 deploy_commands=2 sync_targets=1 tick=[DMA2:0xe000c34f]
```

随后直接发送 Type 9，再次查询得到相同 epoch、`tasks=[]`。两次状态 reply 分别为 84 B
和 56 B，Node 记录的请求序列为 7 条；查询前后没有新增 DMA round。该实验说明状态来自
持续运行的 Node 进程，而不是 Host WAL 推断。

机器可读证据见
[evidence/20260802-node-resident-status.json](evidence/20260802-node-resident-status.json)。
该闭环仍使用 mock DMA，不是真芯片驻留状态证据，也没有启用自动 adopt。

## 9. 真实 Darwin v1 驻留状态与清场恢复（历史）

同日以本地 Rust Cluster、远端 Rust Node 和真实 Darwin 重做故障窗口：

1. DVS task 1 在 `(0,7)` 完成两段 Deploy、Reset/Write 和 55 tick SPK，journal
   generation 26 为 `active`。
2. 对 Cluster 执行 `SIGKILL`，RuntimeOS 和 Rust Node/Darwin task 保持到 Node 状态查询
   接管 reply endpoint。
3. 84 B 私有 reply 返回 `parity=1`、task 1、`deploy_commands=2`、一个 sync target 和
   DMA2 tick flit `0xe000c34f`；Node request index 为 43。
4. managed Cluster 以 `reset` 策略重启，只发送 request 44 的 Type 9；成功后 journal
   generation 27 为 `tasks=[]`。
5. 再次查询返回同一 `runtime_epoch=1784368538519898366`、`parity=0` 和空 task 表，
   reply 为 56 B。

这证明状态来自仍在控制真实 DMA/Darwin 的 Node 进程，且 WAL 的破坏性恢复顺序可以在
硬件上闭环。该次 capture 使用 status v1，没有 deployment digest、神经元状态、
pending output 或 RuntimeOS session identity，因此不证明无损 adopt。机器可读证据见
[evidence/20260802-single-board-hil.json](evidence/20260802-single-board-hil.json)。

## 10. deployment identity v2 跨进程与真板实验

v2 使用 domain-separated SHA-256 链为每个 task 标识成功接收的有序 Deploy body：

```text
digest_i = SHA256(
  domain,
  task_id,
  board_node_id,
  deploy_sequence_i,
  previous_digest_presence,
  previous_digest,
  body_length,
  exact_deploy_body
)
```

RPC request ID 的低位 counter 被排除，因为 Cluster 每次生命周期会重写它；task ID 已单独
覆盖。Node 只在该段 DMA 成功后提交候选摘要。Cluster 从 bundle command 计算同一链，
同时校验 wire task/board 与 manifest，并在首段 Deploy 前将摘要和 count 写入 WAL。

跨进程 mock 实验先部署并运行 DVS，停止 Cluster 但保留 Node task。新进程读取 WAL 与
Node v2，得到 `exact_active_residency`；把 WAL 摘要改成全 0 后得到
`divergent/identity_mismatch`。显式 reset 后 generation 3 和 Node task 表均为空。

随后以本地 Rust Cluster、远端 ARM Rust Node 和真实 Darwin 重复：

1. DVS task 1 在 `(0,0)` 使用 77 核，完成两段 `12,899,536 B`、`2,269,168 B` Deploy
   和 55 tick 推理；WAL generation 2 为 `active`。
2. Node v2 和 WAL 均报告两段摘要
   `ee2ae19caa7780f06ba3769c6121d77abc32e5ec683898b3dcaa47228f64eb37`，verdict 为
   `exact_active_residency`，Node epoch 为 `1784391676226477015`。
3. 篡改副本被判为 `divergent/identity_mismatch`，未触发 DMA，也未改变原 WAL。
4. recovery `reset` 只增加一条 Type 9；随后 WAL generation 3、Node task 表为空，epoch
   不变且 parity 回到 0。
5. Rust 进程退出后八个 DMA fd 清零；官方 Node/Cluster 恢复并复查为
   `1 node / 0 task / 0%`。

即使 verdict 为 exact，输出也明确 `adoptable=false`、
`safe_to_clear_journal_without_reset=false`。机器可读证据见
[evidence/20260802-deployment-identity-reconcile-hil.json](evidence/20260802-deployment-identity-reconcile-hil.json)。
