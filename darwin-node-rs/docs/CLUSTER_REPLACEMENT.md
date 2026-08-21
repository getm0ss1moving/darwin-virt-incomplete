# 单主板 Cluster 替代路线

更新日期：2026-08-02。

## 1. 当前判断

对单主板、单 Darwin 芯片、FLIT/SNN App，Rust Node 的 Type 0-9 主执行状态机已经
补齐并完成真机 Gate。Type 9 物理 reset、77/97-core 双任务奇偶相位切换、独立释放和
Cluster 退出后的驻留状态/部署身份对账均已在真实 Darwin 上通过。81 类 DVS 也已通过
官方 RuntimeOS + Rust Cluster + Rust Node 得到真实输出，并与官方基线对齐。当前没有
证据表明单板 SNN 主路径还缺 Node 协议；继续推进 Node 只剩：

- DMA timeout、部分 port 失败和 reset 后恢复故障注入；
- systemd、日志、健康检查、背压和独占 owner 检查等发布工程；
- 若研究无损接管，再增加 in-flight request、pending output、Host session 和神经元状态
  边界；deployment digest 已完成，单独不足以 adopt。

这些是可靠性/产品化或无损恢复工作，不会解除 RuntimeOS 对 Cluster 的依赖。单板替代
的主要工程重心因此转向
`darwin-cluster-rs`：静态/动态 bundle、RuntimeOS RPC、双模型 registry、资源账本、
版本 catalog、cache quota/LRU、WAL、部署身份对账与真实 Node/Darwin 全栈已经通过；
下一阶段应扩大 DPK/RuntimeOS 兼容面，并补齐 App 包生命周期和单板服务化，而不是继续
猜测 Node 主协议。

## 2. 要替代的边界

```text
App / RuntimeOS
  -> task service ZMQ REQ/REP
  -> Cluster
       DPK 解包
       core 放置和资源占用
       逻辑坐标到物理坐标重定位
       hardware config 展开为 deploy flit
       global neuron ID 编解码
       DrwMessage 生命周期生成
  -> Rust Node
  -> DMA / Darwin
```

历史 `direct-run` 只重放 Cluster 预先生成的整条 `DrwMessage`。当前
`darwin-cluster-rs bundle-build-dpk` 已进一步从解包后的模型配置、显式 offset 和
单板 sync 参数生成完整 bundle；受控模型不再读取抓包。自动放置现已受所选 DMA I/O
边约束，但还不等于任意编译器版本的 DPK 都已经兼容。

单主板第一版明确不实现：

- 多 Node `9218/9219` 同步、relay 和跨板路由；
- Tensor graph Type 12/13；
- timeslice、task migration 和导出调度；
- 与官方 `AllocateByMer` 完全一致的自动放置。

## 3. DPK 与 Deploy 的实际差距

受控包
`microbench_fanout_f32_local_tick1ms_drain2_statecheck.dpk` 是普通 ZIP：

| 项目 | 实测值 |
|---|---:|
| DPK 文件 | 654,014 B |
| ZIP 内文件 | 216 |
| 逻辑网格 | 13 x 9 |
| compute core | 97 |
| 第一段 Type 3 Deploy | 5,211,520 B |
| 第二段 Type 3 Deploy | 2,529,632 B |
| Deploy wire 合计 | 7,741,152 B |

DPK 内的 `hardware-x-y.bin` 多为 572、5,054 或 6,914 B，而 Cluster 输出超过
7.7 MB。Cluster 会解析固定尺寸 `ConfigBlock`，修改物理 core/axon 地址，按区域
展开配置 flit，再生成 enable、disable、deploy 和 sync target。不能把 bin 文件
拼接后直接送 DMA。

`ConfigBlock` 的内存结构由 DWARF 精确给出：

```text
offset 0   i32 nBlockID
offset 4   u8  nWordEqual
offset 8   i32 nAddress
offset 12  i32 nConfigLength
offset 16  u8  nConfigData[524288]
sizeof = 524304
```

DPK 不会原样存储这个 512 KiB 内存对象，而是使用 compact stream：

```text
u32 block_count
repeat block_count:
    u8  storage_area
    i32 block_id
    u8  word_equal
    i32 address
    i32 config_length
    if word_equal == 0:
        u8 data[config_length]
    else:
        u8 repeated_word[2 | 4 | 6]  # 宽度由 area，及 area 6 的 block ID 决定
```

`word_equal` 是重复词压缩：Cluster 只从 DPK 读取一个 2/4/6 B 模板，再按
`config_length` 展开。area 0/5 使用 4 B，area 1/3/11 使用 6 B，area 2/4/7/8
使用 2 B；area 6 的 block 0/1 分别使用 4/2 B，其余 block 使用 6 B。Rust
`src/dpk_config.rs` 已实现严格 parser 和地址展开；受控 DPK 的全部 97 个
`hardware-*.bin` 均成功解析，每个文件 15 blocks，storage area 为
`0,1,2,3,4,5,6,7,8,11`，没有尾字节。

配置写包的最底层编码也已还原。官方 `GenWriteInFlitPkg` 把一个 17-bit core
address 和 48-bit data 编成四个 `u32`：

```text
flit[0] = low32(write_input_prefix)
flit[1] = high32(write_input_prefix) | (address << 3)
flit[2] = high24(data) << 3
flit[3] = ((1 << 27) | low24(data)) << 3
```

Rust `src/flit.rs` 已实现该函数；Cluster builder 已按 storage-area 顺序
`0,8,7,1,2,3,4,5,6,11` 展开，并补上每核 area 2 地址 `20480..24575` 的 4096
项清零。受控模型全部 97 cores、两段 7.7 MB Deploy 已由 DPK 重新生成并与官方消息
逐字一致。边界输出 axon 的 x/y signed-magnitude 和 dendrite 字段也已完成重定位。

关键 DPK 成员：

| 文件 | 单板 loader 用途 |
|---|---|
| `META-INF/configure.json` | App entry 和安装选项 |
| `neuromorphic_grid.json` | 逻辑宽高和 core 占用 mask |
| `node-graph.json` | core/边的连接和路由关系 |
| `input_neuron.json` | global input neuron ID 到逻辑 core/axon |
| `output_axon_terminal.json` | 输出 terminal 到 global neuron ID |
| `hardware-x-y.bin` | 每个逻辑 core 的硬件配置块 |
| `reset_config.json` | task reset 配置 |
| `*.msgpack` | neuron/core 辅助映射 |
| `script/` | Host App 与 codec；不是芯片配置本身 |

官方二进制中的相关路径已经定位到 `NeuralTaskModel`、`NeuralTask`、
`NodeMsgPackage`、`ConfigBlock`，以及：

```text
NeuralTask::WriteDeployDataToBuf
NeuralTask::WriteOneAreaDeployDataToBuf
NeuralTask::ModifyCalcCoreAxon
GenInFlitHead
GenSpikeInFlitPkg
```

## 4. RuntimeOS 到 Cluster 的 RPC

`sys_os_api-3.0.1` 使用 ZMQ `REQ/REP`。单条消息为：

```text
u64 little-endian JSON header length
UTF-8 JSON header
raw body bytes
```

JSON header 的固定顶层字段为：

```json
{
  "api_name": "task_input_spike",
  "args": {},
  "is_return": 0,
  "point_body": 0,
  "message_id": 0,
  "call_id": 0,
  "bytes_info": {"total_len": 0, "description": "", "reserve": 0},
  "bytes_lens": []
}
```

受控 App 实际调用、当前已兼容的最小 API 为：

```text
task_create
task_release
task_input_spike
task_output_spike
task_set_tick_len
core_reset
core_state_write
```

`task_create` 的关键参数是 `model_path`、`offset`、`tick_len` 和
`global_neuron_id_map`。`task_input_spike` 的 ndarray body 为：

```text
u64 tick_count
repeat tick_count:
    u64 tick_bytes_including_this_length
    u64 global_neuron_id[]
```

`task_input_spike` 必须保持异步语义：立即分配并返回 `spk_id`，后台 worker 执行
推理，`task_output_spike(task_id, spk_id)` 再阻塞等待结果。当前静态 bundle 已经
包含模型固定的 Reset/Write 模板；`core_reset` 和 `core_state_write` 会立即下发对应
命令。`task_input_spike` 不再隐式清状态，只发送 SPK 和可选 Read。这仍不是通用的
任意 core 读写实现。

RuntimeOS 还会压缩 global neuron ID。受控模型的输出原始 ID 为 `4097`，传入
`global_neuron_id_map` 后 App 看到的 ID 为 `1025`；服务端在输入侧反向展开 ID，
输出侧再映射回压缩 ID。`model_path` 也可能被 RuntimeOS 改写成容器/虚拟路径，
`rpc-serve` 的 `model-path-alias` 必须匹配线上实际传输值，而不只是 Host 本地路径。

## 5. 动态输入 flit 已还原

`input_neuron.json` 对受控模型给出：

```text
global ID 0    -> logical core (0,1), axon 1
global ID 31   -> logical core (0,1), axon 32
global ID 32   -> logical core (1,1), axon 1
...
global ID 1023 -> logical core (3,8), axon 32
global ID 1024 -> logical core (12,0), axon 1
```

该模型实际放置 offset 为 `(4,1)`。例如 ID 0 的物理 target 为 `(4,2)`，一个
输入 spike 恰好展开为两个 `u32` flit：

```text
header = 0x88200204
body   = 0x40008000
```

官方 `GenSpikeInFlitPkg` 的 body 编码为：

```text
body = (((1 << 15) | axon_index) << 12 | spike_type) << 3
```

header 由入口 edge lane、包类型、首跳方向、x/y 方向、入口到 target 距离和
source 到 target 距离组成。完整编码已实现于 `src/flit.rs`，并用官方抓包中的
`0x88200204/0x40008000`、`0xa0000002/0x40008000` 等 fixture 验证。

对当前受控 bundle，输入和输出闭环已完成；builder 已根据 placement 生成 source、
target、region 以及完整输出 lookup，也支持一个 global input ID 映射多个 target。
offset allocator 已接入安装期与 create-time bundle 生成，并按 top/right/bottom/left
DMA 入口边限制候选。DVS 的 bottom/DMA3 输入和 81 类输出已经完成同 placement HIL。
仍需泛化的是 edge/DMA port 的代价驱动自动选择、含多个 model config 的 DPK selector
CLI，以及更多编译器版本和模型 corpus。

当前输出解析按 DMA reply 中相邻两个 flit 解码。`0xd8000000` 是 tick marker，第一
个 marker 对应 tick 0；受控抓包中的输出 terminal 通过 bundle lookup 解为原始
global ID `4097`，再按 RuntimeOS map 返回 `1025`。

## 6. 推荐实现顺序

### P0：固定放置 deployment bundle（实现完成，真板 Gate 通过）

历史 P0 先让官方 Cluster 对一个模型生成一次静态 Deploy，再保存：

```text
dpk SHA-256
显式 offset 和 core mask
NodeReset / Deploy / SetTickLen / Reset / Read / Write 模板
input/output neuron mapping
enable/disable flit
```

运行时由 Host 直接连接 Rust Node：静态配置只重放一次，每次输入按
`input_neuron.json + placement` 动态生成 spike flit，输出用 bundle metadata 解码。
这一步已在 `darwin-cluster-rs` 实现。v2 bundle 包含两段 Deploy、NodeReset、
SetTickLen、Reset/Write/Read/Destroy 模板、1025 个输入映射、完整的 1 个输出
lookup，以及 8 个数据 tick + 2 个 drain tick 的运行约束。运行时动态生成 Type 0
SPK，Type 5 会按 RuntimeOS 请求改写。它能做到“已编译模型运行时完全不需要官方
Cluster”。历史 v2 bundle 来自抓包；当前 P2 builder 已能从 DPK 配置重新生成同一
bundle，不再依赖这一步。

### P1：RuntimeOS 兼容 task service（本地闭环完成）

在 Host 实现上节的最小 ZMQ `REQ/REP`，维护 `task_id/spk_id`，把 API 调用转换成
Rust Node 的 Type 0-7。现有 DPK `script/main.py` 和 codec 无需改动。P0 与 P1
结合后，可保持原 App/RuntimeOS 调用面不变。当前服务明确限制为单板、静态
placement bundle；registry 可以登记多个不同模型，并让无冲突任务同时驻留。Node
命令仍经一条 transport 保序；Cluster 可先发后收，Rust Node 对端口不相交的 Deploy
支持实验性并行 DMA。SPK 因全局 tick 语义始终串行执行。

本地跨进程实测：

| 路径 | 结果 |
|---|---|
| 原始 `sys_os_api-3.0.1` 全生命周期 | create/input/output/release 通过，返回 10 ticks |
| `wuyuan.runtime.RuntimeOS` | create/reset/run/release 通过 |
| Node 命令顺序 | NodeReset -> Deploy x2 -> SetTickLen -> Reset -> Write -> SPK -> Read -> Write -> Destroy |

本地 Node 使用 mock DMA，不能把该表写成真芯片推理结果。

`core_reset/core_state_write` 现为真实显式命令，不再延迟到下一次 inference。连续
`task_input_spike` 只发送 SPK 和 bundle 可选的 Read，因此 persistent stream 不会在
chunk 边界丢失神经元状态。

### P2：原生固定 offset DPK loader（两模型本地闭环）

`bundle-build-dpk` 接收解包后的模型 config 目录、显式 offset、DMA port、tick 布局和
Node sync target，生成完整可运行 bundle。受控模型的两段 Deploy、NodeReset、
SetTickLen、Reset、inference Write、Read、release Write、Destroy 和验证 SPK 均与
官方抓包逐字一致；输出 lookup 也可从 terminal metadata 直接生成。

本地 `serve-mock` 直连和真实 `wuyuan.runtime.RuntimeOS` 的
`create/reset/run(10 ticks)/release` 均已通过。

第二模型是 77-core、81 类 persistent DVS。builder 可直接读取原始 `.dpk`，只提取
必要 config 文件；在合法 offset `(8,1)` 生成 8192-input/81-output、50+5 tick、两段
Deploy bundle。真实 RuntimeOS 本地执行两次连续 55 ticks，Node 序列为一次
Reset/Write 后两次 SPK，无 Read。原始 DPK 与预解包目录的生成结果逐文件一致。

内部 output core 不在 grid 边界时，从原 area-5 axon 的 5-bit signed-magnitude 相对
目标恢复 egress；部署重写和输出 lookup 共用该 route。模型 axon 直接出片时，output
header 使用原模型核；经边缘 router 时使用最后一个片内核。该规则已由 bottom/DMA3 的
81 类 DVS 同 placement 官方/Rust wire 和真板输出确认。

### P3：单板 allocator 与多任务服务本地闭环

当前已实现 24 x 24 core bitmap 和 `CoreUsageList` 精确 mask 碰撞检测：

- 显式 offset；
- first-fit/best-fit 自动 offset；
- top/right/bottom/left DMA 边界可达性约束；
- 非矩形 mask 共存；
- task 生命周期和失败回滚。

额外校验 `(0,0)` 保留核、527-core 可分配域、完整模板边界、逐有效核大小核类型，且
要求 `CoreUsageList` 与 `hardware-*.bin` 完全一致。两个声明矩形可以重叠，只要有效
核不冲突。task service 在 Deploy 前预留；发送前失败可回滚，Deploy 开始后的不确定失败
由持久 journal 保留占用并冻结，release 成功后归还。

不需要先复刻 `AllocateByMer` 的最大空闲矩形策略。只要 placement 结果合法，模型
语义并不要求 allocator 与官方选择相同；但生成的 wire 应与“官方相同 offset”一致。
账本现已接到多 bundle registry、多个 active runtime 和共享 Node transport。Type 9
NodeReset 只在共享 Node 首次初始化时发送；任务拥有独立 request/spk ID、结果表和
Destroy 生命周期。第二任务 Deploy 发生不确定失败时冻结执行，但允许释放已驻留任务；
全部释放后下一次 create 通过 NodeReset 恢复。

真实 Python RuntimeOS 已在本地同时创建 DVS/task 1 `(8,1)` 77 核和 fanout/task 2
`(4,14)` 97 核。Node 只收到一次 NodeReset；Destroy task 1 后，task 2 再次
SPK/Read 成功。原始 `sys_os_api.APIClient.clst_hal` type 8/9 同步观察到 174、97、0
个占用核和对应 task list。该闭环使用 mock DMA，尚不能证明 Darwin 真板多任务切换
和时间相位。

`registry-install` 已把安装阶段也接入同一账本。它可混合读取 `.dpk` 和 config 目录，
先保留显式 placement，再为其余模型自动分配 task ID/offset，在隐藏 staging 中生成并
验证全部 bundle/registry，最后同文件系统 rename 原子发布。DVS 与 fanout 在完全自动
模式下得到 `(0,7)`/77 核和 `(0,0)`/97 核；真实 RuntimeOS/mock Node 从生成 registry
再次完成双任务驻留、独立释放和 174 -> 97 -> 0 核资源变化。失败注入确认没有半成品
output 或 staging 残留。

安装产物还包含自包含 `configs/` 和 `recipes.json`。`rpc-serve-recipes` 在每次
RuntimeOS create 时按当前 ledger 分配 task ID/offset、事务性生成 bundle，再 Deploy
提交。边界约束前的历史 mock 验证了同一 DVS 两实例和 DVS+fanout 的账本、wire 与回收；
当前实现会进一步拒绝不满足配置 I/O 边的 offset。删除 bottom DVS 的固定 offset/source
后，安装器自动选择 `(0,10)`、region 到 `y=22`、source `y=23`。它解决 create-time
placement，不等于无损 active task 状态迁移。

## 7. 验收标准

| Gate | 通过条件 | 2026-08-02 状态 |
|---|---|---|
| 动态 spike | 给定同一 mapping/placement，生成 flit 与官方逐字一致 | 受控输入 fixture/range 通过 |
| P0 静态 bundle | Cluster stopped，真实模型可 Deploy、连续输入、输出、Destroy | Rust Cluster + Rust Node 真板通过 |
| P1 RPC | 原 DPK App 脚本不改，训练/codec 外行为与官方一致 | 原 SDK/RuntimeOS 双模型真板通过 |
| P2 loader | 至少两个不同模型、两个 offset 可生成并运行；有 capture 时逐 flit 对比 | 97-core 官方 exact；77/97-core 自动 registry 真板通过 |
| 输出 codec | spike 按 global ID/tick 语义一致 | DVS 81/81 输出、1,338 spikes、类别 50 真板通过；1/10-tick 分块 bit-exact |
| 失败恢复 | 任一阶段失败不提交 task；后续命令被锁定，NodeReset 可恢复 | WAL/清场真板通过；DMA 错误注入待补 |
| P3 多任务 | 多任务无 core 冲突、结果隔离、独立释放，失败后可恢复 | 77+97-core 真板通过 |
| 安装事务 | DPK/config 自动放置、全量校验、失败不发布半成品 | 自动 registry 产物真板通过；失败回滚本地通过 |
| 动态 placement | 负 offset 按当前资源与 DMA 边分配，wire/task/core 一致 | bottom 单模型自动边界 placement fixture 通过；多实例真板待补 |

## 8. 当前最近下一步

1. 建立本地 DPK corpus conformance：批量解包现有 App，验证 compact config、metadata、
   bundle generation 和 RuntimeOS lifecycle，明确不是只对 DVS/fanout 特化。
2. App 包安装、启动、端口分配、卸载和进程回收已通过官方 `wuyuan.dpk.DPK`；下一步把
   该 conformance 扩到现有真实 App corpus，并补权限、日志上限和异常 entry 清理。
3. 把 Rust Cluster 做成可配置 daemon：持久运行目录、健康状态、结构化日志、启动门禁、
   shutdown drain 和 systemd；Node 仍保持唯一串行 transport owner。
4. 增加 task/admission 配额、等待队列、优先级和公平性。先把排队放在 Deploy 前，避免
   对已经写入 Darwin 的任务做无法保存神经元状态的抢占。
5. 同模型多实例动态 placement 继续做真板回归；deployment identity 已完成，不启用
   自动 adopt，除非 Host session/output/state 恢复协议也一并设计并验证。

这一路线把“能运行已编译模型”和“能原生编译任意 DPK”分开验收。前者可以较快
完成，后者是 Cluster 替代中真正工作量最大的部分。

## 9. 2026-08-01 首次组合真板测试

运行前曾取得强门禁：Cluster 报告 `task_num_total=0`、`task_list=[]`、
`cluster_core_num_usage=0`。停止官方 Node 并确认 DMA 无持有者后，Rust Node 收到
RuntimeOS `task_create` 触发的 Type 9，但在 Deploy 之前失败：

```text
install DMA driver module failed:
insmod .../dma_proxy.ko: No such file or directory
```

原因不是 DMA/芯片故障，而是 Linux module 名与文件名不同：`/sys/module` 和
`rmmod` 使用 `dma_proxy*`，开发板实际 ko 文件是 `dma-proxy*.ko`。Rust 已改为优先
解析连字符文件名、下划线文件名作为兼容回退，并更新测试。修复版 ARMv7 二进制：

```text
/tmp/darwin-node-lab-20260801-v2
sha256 ff1bc6ddda31ca9a1d08ff5921accecf7a2476ac546b96478e14f759beb5584a
```

失败后已停止 Rust Node，恢复四个模块和八个 DMA device，重新启动官方 Node，并
复查 Cluster 为 1 node / 0 task。该记录是首次失败的历史根因；下一节的 2026-08-02
复验已经覆盖并关闭此 Gate。

## 10. 2026-08-02 Cluster 崩溃恢复（status v1 历史）

`rpc-serve-recipes` 现在在 cache 根目录持久化 `deploying/active/releasing` WAL。默认
`refuse` 在日志非空时、创建 Node transport 前退出；独占单板时可显式使用 `reset`，
成功收到 Type 9 回复后才清日志并开放 RPC。该阶段 Rust Node 的 status v1 已返回进程
epoch、驻留 task、Deploy 分片数和 tick 参数，但还没有 deployment digest、神经元状态、
pending output 和 RuntimeOS session identity，因此没有实现无损接管，也没有提供跳过
复位直接清日志的入口。v2 摘要对账见第 12 节。

真实 RuntimeOS + Rust Cluster + 持续运行的 Rust mock Node 完成了 Cluster `SIGKILL`
实验。旧任务到达 `active` 后，默认重启返回 `requires recovery for [1:Active]`，Node
请求数保持 4；显式恢复的 request 4 是唯一新增 NodeReset。之后新 DVS 直接执行
`Deploy x2 -> SetTickLen -> Reset/Write -> SPK(55) -> Write -> Destroy`，最终 journal
generation 7 且任务为空。详细崩溃窗口和证据见 `darwin-cluster-rs/docs/TASK_JOURNAL.md`。

该 mock 闭环先证明控制面持久化、拒绝策略和 wire 顺序；Type 9 会清掉整块 Node，
正确性前提是单 Cluster 独占单主板。后续真芯片复验见下一节。

同日补充的崩溃后诊断实验保持 Node 进程不退出，由独立 `node-status` 客户端接管固定
reply endpoint，读回 DVS task 1、两段 Deploy、DMA2 tick flit；Type 9 后在同一 Node
epoch 下读到空 task 表。查询不触发 DMA，但信息不足以自动 adopt。机器可读证据见
`darwin-cluster-rs/docs/evidence/20260802-node-resident-status.json`。

## 11. 2026-08-02 单主板真机收口

官方 Cluster + Rust Node 首先完成 Type 9 和 97-core fanout Gate。随后本地 Rust Cluster
使用自动生成 registry，在远端 Rust Node/Darwin 上同时部署 DVS task 1 `(0,7)`/77 核
与 fanout task 2 `(0,0)`/97 核。资源状态依次为 `[1,2]/174 -> [2]/97 -> []/0`；DVS
运行 55 ticks 后切换 fanout 10 ticks，释放 DVS 后 fanout 再次 SPK/Read 成功。

HIL 关闭了两个实现缺口：Node 的 `TimeParityAlign` 必须 drain 四路 RX marker；Cluster
在模型贴物理芯片边缘时，output lookup 必须使用最后一个片内 core 作为 flit source，
而 axon target/off-chip destination 可以是片外坐标。fanout 的正确 header 是
`0x98002002`，旧 lookup 的 `0x98102202` 不会在硬件上出现；Deploy wire 未改变。

最后保持真实 DVS task 驻留并 `SIGKILL` Cluster，私有状态读到 parity 1、两段 Deploy
和 DMA2 tick flit。显式 `reset` 后同一 Node epoch 下 task 表为空、WAL 清空。测试结束
恢复官方 Node/Cluster 并确认 `1 node / 0 task`。机器证据位于
`darwin-cluster-rs/docs/evidence/20260802-single-board-hil.json`。

## 12. 2026-08-02 部署身份对账

Rust Node status 从 v1 升到 v2。Node 对每个成功 Type 3 的完整 body 计算
domain-separated SHA-256 链，覆盖 task ID、board/node ID、分片顺序和前一摘要；Cluster
从 bundle 计算同一值，并在第一段 Deploy 发送前把摘要与分片数 fsync 到 WAL。低位 RPC
request counter 不参与摘要，因此同一个 relocation/bundle 在不同生命周期仍有稳定身份。

新增只读命令：

```bash
darwin-cluster-lab node-journal-reconcile \
  <task-journal.json> <node-endpoint> <reply-bind> <board-node-id>
```

它区分 `clean`、`exact_active_residency`、`exact_uncertain_residency`、`unverifiable`、
`divergent` 和 `node_recovery_required`。旧 status v1 与旧 WAL 仍可读取，但没有摘要时只能
判为 `unverifiable`；task set、分片数或摘要不同均不会误认成可接管。

跨进程 mock 和真实单板 HIL 都让 77-core DVS 得到相同摘要
`ee2ae19caa7780f06ba3769c6121d77abc32e5ec683898b3dcaa47228f64eb37`，正常 WAL 判为
`exact_active_residency`，摘要全 0 的副本判为 `divergent/identity_mismatch`。真实 Type 9
后 journal generation 3 与 Node task 表均为空，Node epoch 保持不变；官方栈恢复为
`1 node / 0 task / 0%`。

所有 verdict 当前仍固定 `adoptable=false`。相同 Deploy 字节不代表 Host RuntimeOS
session、pending output、codec 和神经元瞬时状态一致。机器证据见
`darwin-cluster-rs/docs/evidence/20260802-deployment-identity-reconcile-hil.json`。

## 13. 2026-08-02 DVS 真实输出与 DMA 边界放置

最终使用官方 Python DPK/RuntimeOS 客户端、本地 Rust Cluster、远端 Rust Node 和真实
Darwin 跑通 77-core、81 类 DVS。task 2 固定在 `(0,11)`，region 到物理 `y=23`，输入
采用 bottom edge/DMA3，片外 source 为 `y=24`。两段 Deploy 与官方 Cluster 逐字一致，
输入 SPK body 除动态 request ID 外一致；单包输出为 1,338 spikes、81 个唯一 pair，
预测类别 50。1-tick/10-tick stateful chunk 的 81 维计数均与单包 bit-exact。

该 Gate 同时修正了两个 output codec 细节：直接出片的 axon 以原模型核作为 header
source，经额外边缘 router 时才使用 router；body 低 12 bit 使用 terminal metadata 第四
字段。删除 manifest 中固定 offset/source 后，边界感知 best-fit 自动选择 `(0,10)`、
region 到 `y=22`，推导 source `y=23`，从而保留最后一行作为片内 router。

至此，单板 SNN 主路径不存在需要继续逆向 Node 的已知功能缺口。后续 Node 工作属于
DMA 故障注入、daemon 工程或无损状态接管；功能扩展应优先投向 Cluster 的 DPK corpus、
edge/DMA 代价选择和多实例真板 Gate。机器证据见
`darwin-cluster-rs/docs/evidence/20260802-dvs-output-fullstack-hil.json`。
