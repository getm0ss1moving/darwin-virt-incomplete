# RuntimeOS Create-Time 动态放置

更新日期：2026-08-02。

本文中 `(8,10)`、`(0,12)` 等双实例数据来自加入 DMA I/O 边界约束前的 mock
资源/生命周期实验。当前 allocator 还要求 placement 满足 recipe 的
top/right/bottom/left 入口边；这些历史坐标不再自动复现。bottom DVS 的最新无固定
offset 结果为 `(0,10)`、region 到 `y=22`、source `y=23`，见
[REGISTRY_INSTALL.md](REGISTRY_INSTALL.md)。

## 1. 修复的语义缺口

静态 `rpc-serve-registry` 接受 RuntimeOS 的 `offset=[-1,-1,-1]`，但实际上只验证请求，
随后部署安装时已经固定 task ID/offset 的 bundle。它适合可重复实验，却不等价于官方
Cluster 的自动分配；同一 model alias 也只能有一个 active task。

`rpc-serve-recipes` 改为在每次 `task_create` 时执行真实分配：

```text
RuntimeOS task_create(model, offset)
  -> 选择 recipe
  -> 分配空闲 task ID
  -> 按当前 CoreLedger reserve/allocate exact mask
  -> 从自包含 compiler config 生成该 task/offset bundle
  -> 校验 global ID map
  -> Deploy
  -> 提交 active task
```

Deploy 前任何阶段失败，Host core allocation 和 session lease 都回滚。Deploy 开始后的
通信失败无法确定 Node 是否已写入，managed 服务会持久化 `deploying`、保留 allocation
并冻结；该不确定任务也会出现在 type 8/9 资源查询中，防止其核被重复分配。只有 Deploy
和 `active` journal 提交都成功，任务才可执行。

## 2. 安装产物

`registry-install` 现在原子发布两种入口：

```text
installed-registry/
  registry.json          # 安装期固定 placement
  recipes.json           # create-time 动态 placement
  install-report.json
  bundles/               # 静态基线 bundle
  configs/               # 动态生成所需的自包含 compiler config
```

`.dpk` 只在安装事务中解包。`configs/` 保存 grid、input/output metadata、reset metadata、
可选 model metadata 和全部 `hardware-*.bin`；动态服务不需要再次访问原始 archive 或
安装 manifest 中的 source 路径。RuntimeOS App 自身仍需它的 `snn_impl_path` 来运行
Host encoder/decoder，这是 App 与 Cluster 的另一条依赖。

## 3. Offset 与 Task ID

请求 `[-1,-1,-1]` 时，未 pinned 的 recipe 使用当前 ledger 执行 `first_fit` 或
`best_fit`。显式 `[board,x,y]` 会校验 board、24x24 边界、575-core domain、逐核大小核
类型和现有 owner。manifest 中显式 offset 会写成 `fixed_offset`，负请求也只能落在该
位置，显式请求不能把它搬走。

每个 recipe 保存安装期 task ID 作为 preferred ID。若该 ID 空闲就使用；若同一模型已有
实例占用，则选择 `1..=8191` 的最小空闲 ID。release 后 ID 可复用。task ID 和 offset
都进入新生成的 Deploy/lifecycle/SPK wire，而不是只修改 Host manifest。

## 4. Bundle 事务与 Cache

动态 bundle 现在是跨 task、跨 Cluster 进程复用的内容寻址 variant：

```text
cache-root/
  .darwin-cluster-cache.lock
  .darwin-cluster-cache-maintenance.lock
  .darwin-cluster-session-PID-NANOS-N/
    active.lock
    lease-SEQUENCE-SHA256
  usage/
    SHA256
  variants/
    SHA256/
      variant.json
      bundle.json
      commands/
      metadata/
```

recipe registry 加载时先对 compiler config 中按名称排序的全部文件流计算 SHA-256。
需要启用 `tick_domain_lockstep` 的模型还必须在 recipe 内声明 `compatibility` 和
`tick_domain`：前者绑定安全的
package-relative proof 路径、proof SHA-256 和精确 config SHA-256。加载时会重新计算两项
digest；缺少绑定、config 不符、proof 不存在/越出 recipe 包或 proof digest 不符都只把
该模型降回 `board_global_serial`。后者声明 domain/owner/member、input/output namespace、
共同 ingress/tick/parity 和 deadline=poison policy；manifest 缺失或不兼容同样 fail-closed，
不会放宽全局 `inference_batch=1`。部署前用
`deployment-preflight` 可逐模型查看 requested/effective mode 与降级 reason。
`variant.json` 再固定记录 config SHA-256、Cluster package/bundle/builder 版本，以及会改变
wire 的 task ID、offset、input edge/source、DMA、tick、control/verification ID 和 Node
sync target。目录名就是 `variant.json` 原始字节的 SHA-256；实测两个目录名均与
`sha256sum variant.json` 完全一致。若 `build_dpk_bundle` 的输出语义变化但 bundle format
不变，必须递增 `DPK_BUILDER_REVISION`，使旧 variant 自动失效。

cache miss 在 `variants/.SHA256.staging-PID-NANOS-N-SEQUENCE` 中构建。完整
`Bundle::load`、manifest identity 和 exact SPK fixture 校验通过后，才原子 rename 为
最终目录。两个进程同时构建相同 key 时只有一个发布成功，另一个验证并采用胜者。cache
hit 仍会校验 descriptor、bundle、命令文件和 SPK fixture，不盲目信任磁盘内容。

active task 只持有 session 中的 lease 文件。global-map 校验发生在发 Node 命令之前，
失败会回滚 core 并撤销 lease。Deploy 一旦开始，通信失败不能证明 Node 未写入，因此
managed 服务保留 core 与 `deploying` journal 并冻结；只能显式 NodeReset 恢复。release
在 Node Destroy 成功后撤销 lease，但不可变 variant 保留供下一次 create 使用。因此
cache hit 只省去 Host 端 bundle 生成，Node 端仍完整发送 Deploy。

初版用 `/proc/PID` 判断 session owner；在隔离 PID 视图下的实际 prune 实验中，它把活跃
服务误判为 stale 并删除了 variant，证明该假设不成立。修复后活跃性不再依赖
`/proc/PID`：每个服务在整个生命周期持有 cache lock 的共享锁，
`recipe-cache-prune` 必须取得独占锁，否则以非零状态拒绝。每个 session 另持
`active.lock` 独占锁，`recipe-cache-gc` 通过内核锁区分活跃 session 和崩溃残留；PID
只用于兼容没有 lock 文件的旧 session。这样在容器或 PID namespace 中也不会把活跃服务
误判为 stale。实测活跃服务期间 prune 返回退出码 1，两个 variant 均保留；Ctrl-C 后
锁自动释放，GC 删除 1 个遗留 session 而不删除 variant。

```bash
cargo run --offline -- recipe-cache-gc /tmp/darwin-recipe-cache
cargo run --offline -- recipe-cache-prune /tmp/darwin-recipe-cache
```

GC 只处理 session。prune 只在没有活跃 Cluster 时删除 64 位十六进制 variant 和受管
staging，未知文件保守保留。

服务也可启用 byte quota：`rpc-serve-recipes` 的 recovery policy 后依次传
`max-cache-bytes` 和可选 `low-watermark-bytes`。统计值是 variant 树中普通文件的 logical
bytes，不把目录 block、session、WAL 或 usage metadata 计入；variant 中出现 symlink 或
其他特殊文件会直接拒绝统计。只有总量超过 max 才按 `usage/SHA256` 时间从旧到新删除到
低水位，缺失 usage 文件时回退到 variant 目录时间。命中、发布和选用 variant 都会刷新
usage 时间。

在线 `status/trim` 只持有独立 maintenance lock，不要求取得服务全生命周期持有的 cache
独占锁，因此可与活跃 Cluster 并存：

```bash
cargo run --offline -- recipe-cache-status /tmp/darwin-recipe-cache
cargo run --offline -- recipe-cache-trim /tmp/darwin-recipe-cache 20000000 8000000
```

所有活跃 session lease 和 WAL 中 `deploying/active/releasing` 的 bundle 引用都算 pin。
后者刻意不依赖 session：Cluster 崩溃后 lease 会 stale，但 Node 可能仍驻留或部分部署，
WAL 对应 variant 仍不能回收。若任一 WAL bundle path 不能解析到该 cache 的受管 variant，
trim 整体拒绝；如果 pin 后无法降到 max，则不破坏数据，并报告剩余 `pressure_bytes`。
新 variant 是先完整构建和发布、再执行 trim，所以容量限制不是写入预留，磁盘必须能承受
“旧 cache + 当前构建”的短暂峰值。

## 5. 同模型多实例证据

真实 Python `wuyuan.runtime.RuntimeOS` 对 DVS recipe 连续执行两次负 offset create：

| task | 模型 | 动态 offset | 有效核 |
|---:|---|---:|---:|
| 1 | DVS Gesture persistent | (0,0) | 77 |
| 2 | DVS Gesture persistent | (8,10) | 77 |

脚本直接读取两个动态 `bundle.json` 及其 `metadata/neuromorphic-grid.json`：154 个物理
active core 两两不交。Node 记录中两组 Deploy header 的 task 分别为 1、2。release
task 1 后只撤销对应 lease；全部 release 后资源和 active task 为 0，已验证 variant 仍可
供后续相同 task ID/offset 命中。

## 6. 两模型闭环证据

同一 Cluster/Node 进程随后重新创建 DVS 与 fanout：

| task | 模型 | 动态 offset | 有效核 | 输出 |
|---:|---|---:|---:|---|
| 1 | DVS Gesture persistent | (0,0) | 77 | SPK，无 Read |
| 2 | fanout controlled | (0,12) | 97 | SPK + Read |

资源变化为 `[1,2]/174 -> [2]/97 -> []/0`。DVS 与 fanout 各自 reset/run 成功；Destroy
DVS 后 fanout 再次 SPK/Read 成功。整个“同模型双实例 + 两模型运行”实验的 mock Node
命令为 0..29 共 30 条：

```text
NodeReset
DVS task 1: Deploy x2 -> SetTickLen
DVS task 2: Deploy x2 -> SetTickLen
release task 1 -> release task 2
DVS task 1: Deploy x2 -> SetTickLen
fanout task 2: Deploy x2 -> SetTickLen
Reset/Write both -> SPK DVS -> SPK/Read fanout
Destroy DVS -> SPK/Read fanout -> Destroy fanout
```

只有一次 NodeReset。第二阶段 Deploy 抽查为 DVS task 1 的 12,899,536 B part 和 fanout
task 2 的 5,211,520 B part，说明 task ID 已进入真实生成 wire。

## 7. Variant Cache 冷热路径

使用真实 Python RuntimeOS、同一 Rust Cluster/mock Node 和全新 cache，各模型执行
`create -> release -> create -> release`。release 后 task ID 与 offset 完全复用，因此
第二次 descriptor key 与第一次相同。下表单位均为微秒；这是单次受控测量，不是多轮真板
统计：

| 模型/路径 | allocation | prepare | Deploy | Cluster create total | Python Host create |
|---|---:|---:|---:|---:|---:|
| DVS 77-core miss | 1,439 | 331,925 | 270,894 | 604,284 | 679,115 |
| DVS 77-core hit | 1,292 | 69,678 | 257,764 | 328,753 | 387,108 |
| fanout 97-core miss | 1,531 | 85,190 | 174,148 | 260,890 | 271,703 |
| fanout 97-core hit | 1,527 | 10,260 | 173,458 | 185,264 | 198,160 |

DVS prepare 降低 79.0%（4.76x），Cluster create total 降低 45.6%；fanout prepare
降低 88.0%（8.30x），total 降低 29.0%。warm DVS 仍需约 69.7 ms，是因为 hit 路径会
重新读取并解析约 18 MiB bundle 的命令文件并执行 exact fixture 校验；fanout variant
约 7.6 MiB，warm prepare 为 10.3 ms。

Node 共记录 21 条命令：一次 NodeReset，四次 create 各自仍包含 Deploy x2、SetTickLen、
Write 和 Destroy。DVS 两段 Deploy 每轮为 12,899,536 B + 2,269,168 B，fanout 为
5,211,520 B + 2,529,632 B。冷热 Deploy 延迟基本不变，说明当前优化只减少 Host 同步
构建/校验时间；部署 DMA 仍是 warm create 的主要部分。

两个持久 variant 的 key 分别为：

```text
DVS     cb674a7eab2c785d210b2e429dc3639d5bf7e783d2854aba0e528a453e0275bb
fanout  83295c69ec93ba4c9873beeaa41880b42c88b64c1022eeeb17569a4d0edef7b9
```

## 8. 在线配额/LRU 与真实 Darwin HIL

2026-08-02 使用本地 Rust Cluster、远端 Rust Node 和单颗真实 Darwin 运行动态 recipe。
RPC 为 `tcp://127.0.0.1:55089`，Node command 为
`tcp://172.31.111.35:9217`；cache policy 为 max `20,000,000 B`、low watermark
`8,000,000 B`。DVS variant 为 18,774,122 B，fanout variant 为 7,861,938 B。每个 case
均执行真实 RuntimeOS create、Reset/Write、SPK，并在有输出内存的 fanout 上执行 Read，
最后 Destroy；不是 mock DMA。

| case | cache | allocation us | prepare us | Deploy us | Cluster create us | Host create us | reset/run us |
|---|---|---:|---:|---:|---:|---:|---:|
| DVS held | miss | 74 | 72,413 | 3,016,153 | 3,088,647 | 3,149,266 | 74,973 |
| DVS warm | hit | 75 | 11,513 | 1,603,409 | 1,615,003 | 1,667,748 | 87,530 |
| fanout | miss，淘汰 DVS | 355 | 21,553 | 866,787 | 888,714 | 900,332 | 53,917 |
| DVS rebuild | miss，淘汰 fanout | 83 | 71,278 | 1,616,004 | 1,687,373 | 1,739,449 | 78,167 |
| DVS final | hit | 90 | 9,779 | 1,606,817 | 1,616,695 | 见下文 | 87,619 |

第一个 DVS 仍驻留时，在线 status 返回 `leased=pinned=18,774,122 B`、lease 1、WAL
reference 1、`evictable=false`。此时故意执行 `max=1 B, low=0` 的 trim，淘汰数和字节数
均为 0，variant 保持，`pressure_bytes=18,774,121`。这验证了运行时 maintenance lock、
session lease 与 WAL pin，而不只是离线单元测试。

释放 DVS 后创建 fanout，构建瞬间总量为 26,636,060 B，超过 max；当前 fanout 被 WAL/lease
pin，旧 DVS 被 LRU 删除，剩余 7,861,938 B，低于 low。再次创建 DVS 时重建同一个确定性
key，并删除旧 fanout；此时只剩 18,774,122 B，虽高于 low 但不超过 max，因此 pressure
为 0。最后一次 DVS 命中同一 key。最终资源为 `task_ids=[] / used_cores=0`，WAL 为空，
cache 只保留 DVS。

最后一次 Host 计时出现 205,859,413 us，但 Cluster 自身只记录 1,616,695 us，且 Node 在
长停顿期间没有收到请求。堆栈定位到官方 `sys_os_api.rpc.MsgHandle`：每个 APIClient 都
创建独立 ZMQ Context/socket/poller，却没有 close 方法，Python GC 在 Context 析构时阻塞。
独立新进程对同一 DVS hit 复测为 Host create 1,679,076 us、Cluster create 1,621,148 us
（prepare 9,597 us、Deploy 1,611,460 us），排除了 cache、Cluster、Node 和 Darwin 的
205 s 延迟。HIL 脚本现显式 unregister、`socket.close(linger=0)` 和 `context.term()`。

机器可读证据见
[evidence/20260802-dynamic-cache-quota-hil.json](evidence/20260802-dynamic-cache-quota-hil.json)。
实验后 Rust 进程退出，8 路 DMA holder 均为空，再按原工作目录恢复官方 Node 与 Cluster；
官方 API 最终为 `1 node / 0 task / 0% core usage`。

## 9. 证据边界

第 5 至 7 节使用真实 RuntimeOS、真实 DVS/fanout compiler artifacts、Rust Cluster 和 Rust
mock Node，证明 create-time allocator、bundle generation、RPC、资源账本、Node wire、
多实例和释放事务。第 8 节进一步证明单实例自动 offset、动态构建、冷/热 hit、在线配额、
LRU 和真实推理能通过 Darwin。静态自动 registry 的 DVS `(0,7)` 与 fanout `(0,0)` 也已
通过真实 Darwin 双任务 HIL。

仍未在真芯片验证 recipe 模式的同模型双实例和任意 placement 的输出数值/NoC 性能等价。
模型贴物理芯片边缘时，输出 axon target 可以指向片外，但 output lookup 的 source 必须是
最后一个片内 core；builder 已覆盖四条物理边，并由 fanout `(0,0)` 的实际 header
`0x98002002` 验证。

进程级任务 journal、脏重启默认拒绝和显式 NodeReset 清场恢复已完成，详见
[TASK_JOURNAL.md](TASK_JOURNAL.md)。deployment digest reconcile 已完成 mock 与真实
Darwin 正例/篡改反例。剩余 Cluster 主线是扩大 DPK corpus 兼容面、App 包生命周期、
daemon 服务化、单板 admission/队列/公平性/优先级，以及在不降低完整性保证的前提下
减少 warm hit 的重复命令解析；无损 active task 接管仍需 Host session/output/state 协议。
