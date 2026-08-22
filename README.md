# darwin-virt-incomplete

Darwin3 单板虚拟化实验实现。本仓库把 Host 侧 `darwin-cluster-rs` 和下位机侧
`darwin-node-rs` 整理为一个 Cargo workspace，便于统一构建、离线测试和受控部署。

> 当前状态：研究验证版。已经具备静态/动态平移放置、精确核心记账、多任务生命周期、
> TickDomain 同步推进、Node 协议与四路 DMA 主路径；尚未实现任意虚拟核映射、独立物理
> 时钟、运行时迁移和抢占式超分配，因此仓库名保留 `incomplete`。

## 架构

```text
RuntimeOS / 应用
        │ RuntimeOS 兼容 RPC
        ▼
darwin-cluster-rs（Host）
  ├─ DPK 解析与离线 materialization
  ├─ exact-mask 核心分配与多任务 registry
  ├─ task_create/input/output/release 生命周期
  ├─ TickDomain epoch barrier 与单入口合并
  └─ WAL、版本目录、输出解码和统一追踪
        │ DrwMessage / ZMQ
        ▼
darwin-node-rs（Node ARM）
  ├─ Node wire 协议与任务状态机
  ├─ 四路 DMA、AXI 同步和 tick marker
  ├─ Deploy/SPK/Read/Destroy
  ├─ Mock DMA、故障注入和 wire 记录
  └─ Linux DMA 后端（显式启用）
        │
        ▼
Darwin3
```

## 当前可用功能

| 模块 | 当前功能 | 已知边界 |
|---|---|---|
| 核心分配 | 按真实使用核心集合记账，可回收包围盒内部空洞 | 物理坐标仍为逻辑坐标加统一 offset |
| 动态放置 | best-fit、同模型多实例、大小核与保留核检查 | 不支持任意 `VCore -> PCore` 映射、旋转或运行时迁移 |
| DPK 部署 | 读取 `.dpk`/解包配置，生成 bundle、registry 和 Deploy wire | 不包含官方 DPK；需要用户自行提供合法模型包 |
| 多任务 | 多任务同时驻留、独立释放、批量创建、资源账本 | 单板、单芯片；未满足准入条件时 SPK 保序执行 |
| TickDomain | 同入口、同 tick、同相位成员的 epoch barrier；支持 1..64 epoch 原子 bulk 窗口，每窗只生成一个物理 SPK/READ | 属于锁步逻辑时间域，不是独立物理时钟 |
| Cluster RPC | `task_create`、`task_input_spike`、`task_output_spike`、`task_release`、tick 设置、registry 管理 | 动态批量事务仍有受限路径 |
| Node 主路径 | Node Type 0–9、Deploy/SPK/Read/Destroy、四路 DMA、动态输入 flit | 仅允许 tick/phase 对齐且 DMA 端口不相交的 SPK 合并为一个物理 round；其余回退串行 |
| 部署优化 | 不相交端口的 Deploy batch、流式部署、内容寻址预解析缓存 | 缓存默认关闭，冷流式路径主要控制峰值内存 |
| 恢复与诊断 | task WAL、部署摘要、Node 状态查询、wire diff、JSONL trace | 尚不支持无损接管正在运行的任务 |
| Tensor/统计 | Type 12/13 单板终端路径与 Type 15/16 wire 离线实现 | 真实 Tensor App HIL 和自动 manage 上报未完成 |
| 测试 | Rust 单元测试、Mock DMA、故障注入、双副本不同输入的 DP 端到端吞吐 runner | 仅保留脱敏机器摘要；不包含官方抓包和实验 DPK |

更详细的模块说明见：

- [`darwin-cluster-rs/README.md`](darwin-cluster-rs/README.md)
- [`darwin-node-rs/README.md`](darwin-node-rs/README.md)
- [`darwin-cluster-rs/docs/DYNAMIC_PLACEMENT.md`](darwin-cluster-rs/docs/DYNAMIC_PLACEMENT.md)
- [`darwin-cluster-rs/docs/MULTITASK_PARALLELISM.md`](darwin-cluster-rs/docs/MULTITASK_PARALLELISM.md)
- [`darwin-node-rs/docs/PROTOCOL.md`](darwin-node-rs/docs/PROTOCOL.md)

双 97-core、不同且等事件量输入的真板 DP 门已通过 48 个 bit-exact 样本；串行/DP 吞吐为
`36.785/37.081 samples/s`，`1.008x` 不构成可测性能提升。详见多任务并行文档及其机器证据。

新增等总工作量的单任务合并基线：16 个 epoch、48 个输入事件下，普通逐事件合并任务为
`201.966 ms`，TickDomain bulk 为 `28.118 ms`，比值 `7.183x`，输出逐 tick 一致。该结果
衡量的是时间域批处理与协议合并收益，不等同于纯空间双任务并行；纯空间结果仍按 `1.008x`
记录。

补测 4/8 步窗口后，基线/候选时间比分别为 `2.782x`（12 事件）和 `4.714x`（24 事件）；
窗口越大，逐事件提交与同步成本的摊销越充分。

针对“两个 task 同时 Enable 改变全局 tick/phase”这一空分失败根因，Node 已将普通多任务
SPK batch 固定在全局 tick gate 上串行执行；空 tick 不再被当作独立时钟。多逻辑成员的吞吐
优化统一走 TickDomain 的单 owner bulk 路径，避免把错误的 DMA 合并误认为真正空分并行。

为达到 `2.0x` 硬目标，Cluster 已增加成员感知的
`tick_domain_input_spikes_bulk`：两个逻辑副本的一整个 epoch 窗口在 Host 合并为一个物理
SPK，并用一次 READ 后按成员命名空间解复用。旧的底层 bulk HIL 曾测得 `4.093x`，但新版
正式 RPC 的真板硬门已经通过：不同输入的两个 TickDomain member 在 4/8/16 epoch 窗口
均保持逐 tick bit-exact；aggregate speedup 为 `5.946x`，16-epoch 窗口为 `7.781x`，
超过 `2.0x` 发布门。测试结束后 member-aware cleanup 恢复到 `1 node / 0 task / 0 core`。
完整报告见 `darwin-cluster-rs/docs/evidence/20260821-tickdomain-bulk-2x-hil.json`。

注意：上述 `5.946x` 是 TickDomain 时间窗口批处理结果，不是纯空分并行签收值。
公平空分并行测试的当前真板基线为 `1.008x`。本仓库已加入 Node 侧有界
历史 `ParallelSpike` 路径曾尝试在 tick_length、time_parity、tick_count 一致且 DMA 端口
不相交时合并物理 round，但真板证明 Enable/phase 仍共享全局时钟。当前普通多任务 SPK
统一经过全局 tick gate 串行执行；多成员吞吐只使用 TickDomain 单 owner bulk。


## 离线构建和验证

要求：

- Rust stable 与 Cargo；
- Python 3（仅 Python runner 需要）；
- `unzip`（读取 DPK archive 时需要）；
- 运行 ZMQ 路径时，系统需要可加载的 `libzmq`。

```bash
git clone https://github.com/getm0ss1moving/darwin-virt-incomplete.git
cd darwin-virt-incomplete

cargo test --workspace --locked
cargo build --workspace --release --locked
python3 darwin-cluster-rs/tests/test_hil_data_parallel_throughput.py
python3 darwin-cluster-rs/tests/test_hil_tick_domain_bulk_2x.py
```

先使用 Mock Node 验证协议和生命周期，不连接硬件：

```bash
cargo run -p darwin-node-rs --features zmq -- serve-mock \
  tcp://127.0.0.1:19217 \
  tcp://127.0.0.1:19218 \
  tcp://127.0.0.1:19219
```

另一个终端可运行基础 Mock 演示：

```bash
cargo run -p darwin-node-rs -- mock-demo
```

## 准备模型 registry

仓库不分发官方 SDK、模型 DPK 或硬件抓包。准备自己的 `install-manifest.json` 后执行：

```bash
cargo run -p darwin-cluster-rs --release --locked -- \
  registry-install install-manifest.json installed-registry

cargo run -p darwin-cluster-rs --release --locked -- \
  bundle-verify installed-registry/bundles/<bundle-name>
```

安装清单字段和 placement 规则见
[`REGISTRY_INSTALL.md`](darwin-cluster-rs/docs/REGISTRY_INSTALL.md)。生成过程在隐藏 staging
目录完成，全部 bundle 验证成功后再原子发布。

## 受控硬件部署

### 1. 构建 Node ARM 二进制

`darwin-node-rs/scripts/build-arm.sh` 预期在 `darwin-node-rs/.toolchain/` 下存在本地
ARMv7 Rust 工具链与 sysroot；工具链本身不在仓库中。准备完成后：

```bash
cd darwin-node-rs
scripts/build-arm.sh --locked
```

或者使用等价的 ARMv7 GNU hard-float 交叉工具链构建：

```bash
cargo build --manifest-path darwin-node-rs/Cargo.toml \
  --release --locked \
  --target armv7-unknown-linux-gnueabihf \
  --features linux-dma,zmq
```

将生成的 `darwin-node-lab` 复制到 Node ARM 的版本化目录或 `/tmp`。不要覆盖官方二进制。

### 2. 启动 Rust Node

Rust Node 必须独占 DMA。先由环境自己的服务管理方式停止官方 Node，并确认没有进程持有
RX/TX/AXI 设备，再显式设置独占确认：

```bash
export DARWIN_NODE_RS_EXCLUSIVE=I_HAVE_STOPPED_DARWINOS_NODE

./darwin-node-lab serve \
  tcp://0.0.0.0:9217 \
  tcp://0.0.0.0:9218 \
  tcp://0.0.0.0:9219
```

Node 会获取 `/run/lock/darwin-node-rs.lock`，并扫描官方 Node 及 DMA fd owner；发现冲突时
拒绝启动。部署缓存默认关闭，需要时可设置有界容量：

```bash
export DARWIN_NODE_RS_DEPLOY_CACHE_BYTES=33554432
```

### 3. 启动 Host Cluster

在 Host 上启动 managed registry 服务：

```bash
./target/release/darwin-cluster-lab rpc-serve-registry-managed \
  tcp://127.0.0.1:18089 \
  /absolute/path/installed-registry/registry.json \
  /var/lib/darwin-cluster/task-journal.json \
  tcp://<node-ip>:9217 \
  tcp://0.0.0.0:49327 \
  tcp://0.0.0.0:49328 \
  refuse
```

`refuse` 表示发现脏 WAL 或驻留身份不一致时拒绝接管。只有独占板卡且明确准备执行整板恢复
时才应选择 `reset`；该路径可能触发破坏性硬件复位，不属于普通启动流程。

随后将 RuntimeOS 的 Cluster RPC endpoint 指向 `tcp://127.0.0.1:18089`，模型路径必须与
registry 中的 `model_path` 完全一致。

### 4. 停止和恢复

1. 先释放本次应用创建的全部 task；
2. 停止 Rust Cluster，再停止 Rust Node；
3. 检查 Rust Node 已释放 lock 和全部 DMA fd；
4. 按原环境的服务管理方式恢复官方 Node；
5. 验证 Cluster 资源表回到 `1 node / 0 task / 0 core`。

仓库不会自动执行 Type 9、驱动重载、主机重启或断电。

## 尚未实现

- 任意虚拟核到物理核映射及自动中继路由；
- 每个任务独立的物理时钟；
- 核区域可靠暂停、完整上下文保存/恢复；
- 运行时迁移、抢占和核心超分配；
- 多芯片/多板统一调度；
- 无损接管正在运行的官方 Node 任务；
- 生产级守护、自动升级和完整遥测管理面。

当前 TickDomain 是“多个逻辑成员共享一个物理 epoch”的锁步模型。DMA 端口是数据入口，
不是独立时钟域；不能通过同时向多个端口发送 tick marker 获得可靠时间并行。

## 发布内容边界

本仓库只包含 Rust 实现、自有测试和说明文档。以下内容被有意排除：

- 官方 Darwin SDK、Cluster/Node 二进制及其源代码；
- 模型 DPK、硬件配置包和历史抓包；
- 原始真板日志、未脱敏内部实验报告和部署凭据；仓库仅保留两份净化后的测试摘要；
- 本地 ARM sysroot、驱动模块及工具链镜像；
- `darwin-recovered-3.13` 的逆向材料。

代码按 `MIT OR Apache-2.0` 双许可证发布，任选其一使用。
