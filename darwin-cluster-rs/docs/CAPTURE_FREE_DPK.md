# 单板无抓包 DPK Bundle

更新日期：2026-08-02。

## 结论

`darwin-cluster-rs` 已能从单模型 `.dpk` 或解包后的编译目录、显式固定 offset 和
单板 Node sync 参数生成完整运行 bundle。生成过程不读取官方 Cluster 请求或回复
抓包。

97-core 受控模型的 wire 与官方抓包逐字一致。第二个 77-core、81 类 persistent DVS
模型已完成原始 DPK 直读、多个合法 offset 和 RuntimeOS 闭环。2026-08-02 的最终 Gate
在相同 `(0,11)` placement、bottom edge、DMA3 下对齐了官方 Cluster 与 Rust Cluster：
两段 Deploy 逐字一致，输入 SPK 除动态 request ID 外一致，Rust Cluster + Rust Node 从
真实 Darwin 解码出 81/81 个输出 ID、1,338 个 spike 和类别 50。1-tick、10-tick 动态
分块与 50-tick 单包输出逐项一致。

## 输入与生成物

构建器读取：

- `neuromorphic_grid.json`：逻辑网格；
- 97 个 `hardware-x-y.bin`：compact ConfigBlock；
- `reset_config.json`：逐核 stack-bottom 写地址；
- `input_neuron.json`：global input ID 到 core/axon；
- `output_axon_terminal.json`：输出 axon、neuron 和 global ID；
- `model_metadata.json`：可选；若包含 sink core/readback 字段则生成 Read。

构建器生成 NodeReset、Deploy、SetTickLen、Reset、inference Write、SPK 验证模板、
可选 Read、release Write、Destroy，以及输入 metadata、精确 core mask 和完整输出
lookup。直接 DPK 路径仅提取所选 config 的必要文件，拒绝绝对路径、`..` 和重复 entry；
依赖系统 `unzip`，不展开脚本或数据集。

## Wire 对比

受控 placement 为 offset `(4,1)`、region `(4,1)->(16,9)`、DMA port 2。显式 sync
参数为 `172.31.111.35:9217`、board 0、node 32768。

| 命令 | 字节 | request ID | 对比结果 |
|---|---:|---:|---|
| NodeReset | 32 | `0x8000000000000000` | exact |
| Deploy part 0 | 5,211,520 | `0x0004020000000000` | exact |
| Deploy part 1 | 2,529,632 | `0x0004030000000000` | exact |
| SetTickLen | 60 | `0x0004000000000000` | exact |
| Reset | 1,608 | `0x0004010000000001` | exact |
| inference Write | 3,160 | `0x0004010000000002` | exact |
| SPK fixture | 356 | `0x0004000000000003` | exact |
| Read | 16,440 | `0x0004000000000004` | exact |
| release Write | 3,160 | `0x0004000000000021` | exact |
| Destroy | 36 | `0x0004000000000021` | exact |

对新旧 bundle 执行递归二进制比较，仅 `bundle.json` 因名称
`fanout-f32-capture-free` 不同而变化；所有命令和 metadata 文件一致。

## 还原出的规则

- 核顺序为 x-major；每个 Deploy part 最多 64 cores。
- storage area 顺序为 `0,8,7,1,2,3,4,5,6,11`。
- 每核额外清零 area 2 地址 `20480..24575`。
- task enable/disable 写地址 21，值分别为 1/0。
- inference Reset 每核写地址 4、值 1。
- inference Write 先写地址 4，再按 `reset_config.json` 写
  `65536 + stack_bottom_general_data`；该地址不是所有核固定相同。
- Read 对 sink core 按 x-major 顺序读取地址 `8192 + neuron_index`，每个读包为 2
  flits。
- release 每核写 `(address 0, value 0)` 和 `(address 2, value 0xffffffff)`。
- 输出 axon 重定位使用 5-bit signed-magnitude x/y 和 15-bit dendrite ID。边界核沿用
  官方 top/bottom/left/right 优先级；内部输出核从原 area-5 axon 的相对目标恢复 egress。
  部署重写和 output lookup 共用同一条 route。若模型输出 axon 直接指向片外，output
  header 的 source 是原模型核；若必须增加片内边缘 router，source 才是该 router。
  output body 的低 12 bit 来自 terminal metadata 第四字段，不是 global neuron ID。
- `core_reset`/`core_state_write` 是显式状态边界；`task_input_spike` 只发送 SPK 和可选
  Read，不再隐式 Reset/Write。

## 本地闭环

无抓包 bundle 已通过两条本地路径：

1. `run-repeat` 直连 `darwin-node-rs serve-mock`，Node 收到
   `NodeReset -> Deploy x2 -> SetTickLen -> Reset -> Write -> SPK -> Read -> Write -> Destroy`，
   全部 error 0。
2. 当前 `.venv` 中真实 `wuyuan.runtime.RuntimeOS` 完成
   `create -> reset -> run(10 ticks) -> release`。RuntimeOS 会把 Host 模型路径改写成
   `/darwin-cluster-...` 虚拟路径，`rpc-serve` alias 必须按实际 RPC 值注册。

本地 Node 使用 `TickEchoDma`，上述结果只验证协议、生成物和生命周期，不是 Darwin
芯片输出证据。

## 第二模型与 persistent stream

`dvsgc81_persistent_stream_benchmark.dpk` 的验证结果：

| 属性 | 结果 |
|---|---:|
| 逻辑 grid | 14x13 |
| 有效 compute core | 77 |
| input/output global ID | 8192 / 81 |
| tick | 50 data + 5 drain |
| placement | offset `(8,1)`，region `(8,1)->(21,13)` |
| Deploy | 2 parts，12,899,536 B + 2,269,168 B |
| Read | 无；输出由 spike decoder 获取 |

原始 DPK 与预解包目录生成的 bundle 逐文件一致。真实 RuntimeOS 执行
`create -> reset -> run(55) -> run(55) -> release` 后，mock Node 收到：

```text
NodeReset -> Deploy x2 -> SetTickLen -> Reset -> Write
-> SPK -> SPK -> release Write -> Destroy
```

两次 SPK 中间没有 Reset/Write，符合 persistent state 语义。offset `(1,1)` 虽能编码
路由，但会改变逻辑核的 Darwin 大小核类型，现已在构建前被拒绝；这说明“wire 可生成”
不等于“物理 placement 合法”。

## 单板资源账本

allocator 当前实现 24x24 bitmap、`(0,0)` 保留核、575-core 可分配域、
`CoreUsageList` 精确 mask、逐核大小核匹配、first-fit/best-fit、稀疏矩形交错和释放。
新 bundle 会校验 mask 与 `hardware-*.bin` 完全一致。task service 在 Deploy 前预留，
Deploy 失败立即回滚，成功 release 后归还。

输入 DMA 边现在也是 placement 硬约束。top/left 允许源坐标为 `-1`，bottom/right 允许
源坐标为 `24`；若模型未直接贴边，则保留最后一行/列作为片内 edge router。删除 DVS
manifest 中固定 offset 和输入源坐标后，best-fit 自动选择 `(0,10)`、region
`(0,10)->(13,22)`，并推导 bottom source `y=23`，fixture 校验通过。旧版只按空闲 mask
放置、再截断 source 坐标的行为已经移除。

多 bundle registry、多个 task runtime 和共享 Node transport 已接入。多个无冲突 bundle
可同时 active/deployed，NodeReset 只在共享 Node 首次初始化时发送。任务拥有独立
request/spk ID 和结果表；Destroy 一个任务不影响另一个任务。第二任务 Deploy 的不确定
失败会冻结执行，待已驻留任务全部释放后通过下一次 NodeReset 恢复。详细设计与本地
双任务证据见 [MULTI_TASK_REGISTRY.md](MULTI_TASK_REGISTRY.md)。

`registry-install` 进一步把原始 `.dpk`/config、task ID 分配、exact-mask placement、
bundle 生成和 registry 发布连成一个事务。真实 DVS archive 与 fanout config 已自动
放到 `(0,7)`/`(0,0)`，并通过 RuntimeOS/mock Node 双任务闭环。构建失败不会留下最终
目录或 staging。详见 [REGISTRY_INSTALL.md](REGISTRY_INSTALL.md)。

安装器还保留自包含 compiler config 并生成 `recipes.json`。`rpc-serve-recipes` 已在
RuntimeOS create 时为同一 DVS 两个实例和 DVS+fanout 重新分配 task ID/offset、生成
完整 wire。动态 bundle 已按 config 与 placement/wire 参数做 SHA-256 内容寻址：release
归还 core 并撤销 active lease，不删除不可变 variant；相同 task ID/offset 的下一次
create 可命中缓存，但仍向 Node/Darwin 完整 Deploy。详见
[DYNAMIC_PLACEMENT.md](DYNAMIC_PLACEMENT.md)。

## 2026-08-02 真板结论

自动 registry 的 DVS task 1 `(0,7)`/77 核和 fanout task 2 `(0,0)`/97 核同时驻留，
资源为 174 核。DVS 完成 55 ticks，fanout 完成两次 10 ticks；释放 DVS 后 fanout 仍可
SPK/Read，最终两个任务均正常 Destroy。

fanout 的输出核位于物理 `y=0`，硬件实际返回
`0x98002002:0x40000000`。旧 lookup 使用片外坐标编码出 `0x98102202`，导致合法输出被
判为 unknown。修复后 lookup 使用最后一个片内 core；两段 Deploy 逐字比较未变化，说明
问题只在 Host 解码 metadata，不在部署 flit。

随后使用官方 Python DPK/RuntimeOS 客户端、本地 Rust Cluster、远端 Rust Node 和真实
Darwin 运行 81 类 DVS。固定 placement 为 task 2 `(0,11)`，bottom edge/DMA3，region
到物理 `y=23`，输入源为片外 `y=24`。单包、1-tick 分块和 10-tick 分块均得到 55 个
输出 tick、1,338 个 spike、类别 50；两种分块的 81 维计数与单包逐项相同。候选和官方
首轮回复均为 1,338 个 spike、81 个唯一 flit pair。证据见
[20260802-dvs-output-fullstack-hil.json](evidence/20260802-dvs-output-fullstack-hil.json)。

## 剩余 Gate

1. 97-core fanout 的 Official/Rust Cluster 差分 Gate 已自动化：request/task identity
   一一映射后 37/37 payload、2/2 Deploy、8/8 SPK request/reply exact，8/8 READ 的
   16,384 条状态记录语义一致；见 [WIRE_DIFFERENTIAL.md](WIRE_DIFFERENTIAL.md)。DVS 同
   placement 的官方/Rust wire、81 类真板解码和动态分块等价 Gate 也已关闭；下一步是用
   MNIST、ResNet 和其他事件模型扩大 DPK/config 兼容语料，而不是继续特化现有模型。
2. Registry 在线版本发布/激活、任务 artifact 钉住和引用保护卸载已完成真板 Gate；见
   [VERSIONED_REGISTRY.md](VERSIONED_REGISTRY.md)。无损任务接管仍缺 Node 侧模型/
   placement digest、神经元状态和 RuntimeOS session identity；当前仍使用 WAL 默认拒绝
   脏重启或显式 NodeReset 清场。
3. 将 create-time 动态 recipe 的同模型多实例纳入真板 Gate，并在现有“按配置边约束”
   之上增加 edge/DMA port 自动选择和拥塞代价模型。
