# ARM 真机测试手册

本文只适用于独占开发板窗口。任何时候都不能让官方 `DarwinOS-Node` 和 Rust
Node 同时持有 DMA fd。

## 0. 已验证范围

截至 2026-08-02 已完成以下 Gate：

| Gate | 结果 |
|---|---|
| 离线协议和 ARM build | 当前 57 library + 14 integration tests，ARMv7 release build 成功 |
| Cluster + Rust Node | 97-core 完整 SNN，8/8 样本有效 |
| Host + Rust Node，Cluster stopped | 38 条命令、8 次推理完整通过 |
| 确定性 wire 对比 | 38 request、8 spike reply 与官方一致 |
| Type 9 物理 reset | 44 B reply、四模块重装、八设备 reopen、51-flit 初始化均通过 |
| Rust Cluster + Rust Node | 77-core DVS + 97-core fanout，174 核同时驻留并独立释放 |
| DVS 真实输出 | bottom/DMA3，81/81 输出，1,338 spikes，类别 50，1/10-tick 分块 bit-exact |
| Cluster 故障诊断 | 真实驻留 DVS 的 deployment digest 可对账，篡改被拒绝，Type 9 后为空 |
| 回滚 | 官方配置恢复，Cluster `1 node / 0 task`，Type 9 reset 已收到 |

历史成功不替代每次运行前的实时门禁。

2026-08-01 首次独占测试因 module 名与 ko 文件名的连字符差异停止；修复后已在
2026-08-02 完成完整回归。Type 9 回复发生在寄存器复位、驱动重装、DMA reopen 和
SingleChipInit 全部成功之后，不是只验证了 wire reply。

## 1. 运行前门禁

必须同时确认：

```text
Cluster task_num_total == 0
没有近期活跃的其他 App
只有计划停止的一个官方 DarwinOS-Node
官方 Node 停止后没有进程持有 /dev/dma_proxy_*
/dev/axi-regs 和四组 RX/TX device 存在
```

查询 task 应使用 Cluster `clst_hal(get_resource_type=9)`，不能只看 Linux 进程。
若有外部 task，先确认归属和最近活动；不要为了测试强行清除活跃任务。

正常 lifecycle 命令：

```bash
# Node ARM
/usr/local/bin/node.sh stop
/usr/local/bin/node.sh start
/usr/local/bin/node.sh status

# Cluster container
/app/darwinos_cluster/cluster.sh stop
/app/darwinos_cluster/cluster.sh start
/app/darwinos_cluster/cluster.sh status
```

`node.sh` 内部使用 `pgrep -f`。不要把“检查完整官方二进制路径”和“调用 start”放进
同一条远端 shell 命令，否则命令行自身可能被误判为正在运行。停止后用独立命令
`pidof DarwinOS-Node` 和 DMA fd holder 检查，启动与验证也分开执行。

2026-08-02 实测还出现了反向误报：旧进程 argv 为 `./DarwinOS-Node`，而脚本只按绝对
路径匹配，`node.sh stop/status` 显示 stopped 时 PID 与八个 DMA fd 仍存在。必须把
`pidof` 为空且八个 `fuser /dev/dma_proxy_{rx,tx}*` 都无输出作为 Rust Node 启动门禁。

Rust `serve` 现在也会在打开设备前自动执行本机门禁：固定获取
`/run/lock/darwin-node-rs.lock` 的非阻塞 `flock`，扫描 `/proc/*/comm`、`cmdline` 和
`fd`，只要发现官方 `DarwinOS-Node`，或任一进程持有配置的 RX/TX 与 `/dev/axi-regs`，
就以 permission/safety error 拒绝启动。该锁由 `LinuxDma` 持有，Type 9 重装模块和
reopen 期间不会释放。手工检查仍然保留，因为它还负责确认 Cluster task 和近期 App
活动，这些信息不在 Node ARM 的本地 `/proc` 中。

这是启动时门禁，不是跨官方栈的租约协议：若另一个特权进程在扫描结束后强行启动并
打开设备，Rust 无法让不协作的进程遵守 `flock`。生产化仍应由 systemd 保证官方 Node
和 Rust Node 互斥。

## 2. Gate A：离线测试和 ARM build

```bash
cargo test --all-features
scripts/build-arm.sh
python3 -m py_compile \
  scripts/run-controlled-dpk.py \
  scripts/compare-direct-capture.py
```

产物：

```text
target/armv7-unknown-linux-gnueabihf/release/darwin-node-lab
```

复制到板上后先用 `file`/`sha256sum` 核对，不要立即打开 DMA。

## 3. Gate B：保留 Cluster，替换 Node

### 3.1 切换

1. 再次查询 Cluster，必须为 0 task。
2. 保存官方 `config.ini` 和 SHA-256。
3. 停止官方 Node，确认进程退出。
4. 启动 Rust Node，data/manage 仍指向 Cluster：

```bash
export DARWIN_NODE_RS_EXCLUSIVE=I_HAVE_STOPPED_DARWINOS_NODE
export DARWIN_NODE_RS_LIBZMQ=/usr/lib/libzmq.so.5
export DARWIN_NODE_RS_DRIVER_DIR=/lib/modules/5.10.0-xilinx-v2021.1/extra

/tmp/darwin-node-lab serve \
  tcp://172.31.111.35:9217 \
  tcp://172.31.111.37:49227 \
  tcp://172.31.111.37:49228 \
  /tmp/rust-node-cluster-records
```

服务成功启动必须打印 `dma_ports=4`，随后 Cluster 应仍报告 1 node。

### 3.2 Type 9 物理 reset Gate

Cluster 注册或受控 reset capture 触发 Type 9 后，必须同时满足：

```text
Rust 日志报告 NodeReset 成功，而不是只返回 reply
四个模块 dma_proxy/dma_proxy1/dma_proxy3/dma_proxy4 均完成重装
八个 /dev/dma_proxy_{rx,tx}* 设备重新可打开
port 0 的 51-flit SingleChipInit 收到正常 RX end marker
44 B Type 9 reply 与官方 request ID/board_node/error 语义一致
Cluster 仍为 1 node / 0 task
随后完整 97-core DPK 可再次部署和完成 8/8 推理
```

任一步失败都停止后续部署。Rust 现在会检查 `/sys/module`，只卸载仍加载的模块，
因此代码层面允许一次受控 Type 9 重试；真机首次验证时仍应先关闭 Rust、恢复官方
Node，再由官方 Type 9 验证板卡是否恢复，不要在未知模块状态下无限重试。

当前板上的名称必须区分：

```text
/sys/module 和 rmmod: dma_proxy, dma_proxy1, dma_proxy3, dma_proxy4
ko 文件:              dma-proxy.ko, dma-proxy1.ko, dma-proxy3.ko, dma-proxy4.ko
```

2026-08-01 的首次测试正是在这里失败：旧实现尝试 `insmod dma_proxy.ko`。修复版会
优先解析 `dma-proxy*.ko`，下划线文件名仅作为兼容回退。2026-08-02 HIL 产物为：

```text
/tmp/darwin-node-lab-20260802-digest-v2
sha256 f95317b049acd0fa054538723e48a69fef314c0b11247847b9a7a9c1a51bd5bc
```

该产物已通过本节 Gate；历史结果不替代下一次执行时的实时资源和 DMA owner 检查。

### 3.3 运行受控 DPK

Host：

```bash
source /home/yjr/work/darwin/.venv/bin/activate
export PYTHONPATH=/path/to/default_models_20260528
export DARWIN_PASSWORD='...'

scripts/run-controlled-dpk.py \
  --dpk /path/to/model.dpk \
  --output /tmp/rust-cluster-result.json
```

脚本会拒绝非空芯片，安装 DPK，等待 `BENCH_DONE`，校验所有 sample，并在
`finally` 中卸载。通过条件：

```text
status == done
BENCH_DONE.outputs_valid == true
all BENCH_SAMPLE.output_valid == true
tasks_after == []
```

2026-07-29 的模型产生 37 条 task 命令：2 Deploy、SetTickLen、8 组
Reset/Write/SPK/Read、final Write 和 Destroy。8 个 spike reply 为 108 B，8 个
READ reply 为 32,828 B。

## 4. Gate C：停止 Cluster，Host 直连

只有 Gate B 已通过且 task 已正式卸载，才能继续。

### 4.1 切换 reply endpoint

1. 再次确认 0 task。
2. 使用 `cluster.sh stop`，并用 `status` 确认 stopped。
3. 重启 Rust Node，data endpoint 指向 Host 独立端口：

```bash
/tmp/darwin-node-lab serve \
  tcp://172.31.111.35:9217 \
  tcp://172.31.111.37:49327 \
  tcp://172.31.111.37:49328 \
  /tmp/rust-node-direct-records
```

manage endpoint 此时只承载无消费者的 heartbeat，不参与 direct-run 数据返回。

### 4.2 重放完整命令流

Host 必须先 bind reply `PULL`，再连接 Node command `PUSH`：

```bash
export DARWIN_NODE_RS_LIBZMQ=/path/to/host/libzmq.so.5

darwin-node-lab direct-run \
  tcp://172.31.111.35:9217 \
  tcp://0.0.0.0:49327 \
  /path/to/official-capture/commands/*.bin
```

`direct-run` 对所有应回复命令检查 reply type、request IDs、board/node ID 和
`error_code=0`。Type 5 和 Type 7 不等待 reply。

### 4.3 对比 wire

从板上取回 service record 后：

```bash
scripts/compare-direct-capture.py \
  --baseline-capture /path/to/official-capture \
  --candidate-records /path/to/rust-node-direct-records \
  --require-spikes 8
```

比较器要求：

- 所有 request 整包一致；
- NodeReset、Deploy、Reset、Write、SPK 的 reply 整包一致；
- SPK 精确相等数量达到 `--require-spikes`；
- READ 的 CommonBody port/flit shape 一致。

READ raw payload 不要求逐字节相等，因为官方 Node 重复运行也有异步顺序差异。
完整语义校验应由原 DPK metadata/RuntimeOS codec 完成。

## 5. 多 task 时间相位 Gate

该 Gate 需要两个无 core 冲突且输出可验证的 task。2026-08-02 使用 77-core DVS 与
97-core fanout，合计 174 个有效核；测试序列覆盖奇数和偶数 tick：

```text
deploy DVS, deploy fanout
run DVS for 55 ticks         # hardware parity 0 -> 1, DVS 0 -> 1
run fanout for 10 ticks      # fanout=0, hardware=1，先空 tick 对齐
destroy DVS
run fanout for 10 ticks      # fanout 独立继续运行
destroy fanout
```

在 Rust record、Node 日志和 DMA trace 中应观察到：

- 第一次 DVS 不做 parity alignment；
- 第一次 fanout 在业务 SPK 前且只做一次 alignment；
- 每次 alignment 四个 primary port 都发送
  `[0xc0000001, 0xd8000000, 0xc0000000]`；
- alignment 前 `axi[1]=0x0000ffff`，后恢复 `0x00008421`；
- 四路空 tick 产生的 RX marker 必须全部接收并丢弃，不能留给下一条业务 SPK；
- 两个 task 输出与各自单独运行一致，不能多/少一个业务 tick；
- alignment 故障后普通命令返回 recovery-required，成功 Type 9 后才能继续。

若某个 task 使用的业务 DMA port 少于四个，对齐仍必须覆盖四个已配置 primary port，
因为它推进的是共享硬件时间相位，不是该 task 的输入 stream。

## 6. DMA 和同步检查点

普通 transaction：

```text
START(0xc0000001) + raw_flits + END(0xc0000000)
```

一个 port 的整个 spike command 只做一次 DMA：

```text
START + repeat tick(SWITCH=0xd8000000 + raw_tick_flits) + END
```

在 spike DMA 前后都写：

```text
axi-regs[1]  = 0x00008421
axi-regs[16] = 0x00100000
```

相位不一致时，业务 enable 之前临时写：

```text
axi-regs[1]  = 0x0000ffff
axi-regs[16] = 0x00100000
four-port empty tick
axi-regs[1]  = 0x00008421
axi-regs[16] = 0x00100000
```

普通 RX 以 `0xffffffff` 结束。若发生 TIMEOUT/ERROR，不要立即重复 ioctl；停止
Rust，先记录失败 port/phase 和模块状态。当前 Rust Type 9 已具备完整复位实现，但
在完成独占故障注入 Gate 前，恢复生产状态仍应优先使用官方栈处理。

## 7. 回滚顺序

每次测试都按以下顺序恢复：

1. 确认测试 task 已 Destroy/卸载。
2. 停止 Rust Node并确认 DMA fd 释放。
3. 恢复保存的官方 `config.ini`，核对 SHA-256。
4. `node.sh start` 并确认正确工作目录和八个 DMA fd owner。
5. 启动官方 Cluster 容器并确认 running。
6. 等待心跳后查询 `node_num_total=1, task_num_total=0`。
7. 在官方 Node 日志中确认收到 Type 9。
8. 确认没有残留 `darwin-node-lab` 进程。

不要把临时 proxy port、修改后的 config 或 Rust exclusive 环境变量留在系统中。

## 8. 当前不能宣称的能力

- 部分 DMA port 的 timeout/error 故障注入、recovery lock 和 reset 后 resync 仍无真机证据。
- Host direct-run 只消费预生成 wire，不能从 DPK 自行分配 core 和重定位。
- 多 Node `9218/9219` 同步、Tensor、timeslice、autotick 未验证。
- DMA timeout、错误 reply 和 reset 后恢复已有 Mock 注入覆盖，但还没有真机故障注入。

因此当前结论是：**单芯片、单 Node、FLIT/SNN 的部署、推理、Type 9 物理 reset 和
多任务时间相位切换已可由 Rust 执行；完整 DarwinOS control plane 尚未替代。**

## 9. 2026-08-01 失败与恢复记录

首次组合测试在运行前确认 Cluster 为 `task_num_total=0`、`task_list=[]`、
`cluster_core_num_usage=0`。官方 Node 停止且 DMA 无持有者后，Rust Node 收到 Type 9；
请求以 `error_code=6` 正常返回错误 reply，没有发送 Deploy。随后执行了：

1. 停止 Rust Node并确认释放 DMA。
2. 用实际 `dma-proxy*.ko` 恢复缺失模块。
3. 确认四个 module 和八个 DMA device 全部存在。
4. 分离执行官方 Node start 与 PID 验证。
5. 复查 Cluster 为 1 node / 0 task。

官方 `config.ini` 备份为 `/tmp/config.ini.before-rust-20260801`，测试前原始文件
SHA-256 为 `3a7689c06165be133ce55c92de2622ad57cc859a159ea837fbe4302f07244679`。
下一次测试必须重新取得实时 0-task 门禁，不能沿用本次快照。

## 10. 2026-08-02 单主板 HIL 记录

1. 官方 Cluster + Rust Node：Type 9 完成四模块重装和 SingleChipInit，随后 97-core
   fanout 两段 Deploy、uniform/burst 输入、输出校验和卸载通过。
2. Rust Cluster + Rust Node：DVS task 1 `(0,7)`/77 核与 fanout task 2 `(0,0)`/97 核
   同时驻留，资源视图为 `[1,2]/174`；释放顺序验证为 `[2]/97 -> []/0`。
3. 首次双任务执行暴露 `TimeParityAlign` 未 drain RX marker；修复后 DVS 55 ticks 切换
   fanout 10 ticks 不再出现额外 marker。
4. fanout 贴物理 `y=0` 时实际输出为 `0x98002002:0x40000000`；Cluster output lookup
   修复后解码成功，两段 Deploy 未变化。
5. DVS 运行 55 ticks 后强停 Cluster，私有状态返回 `parity=1`、task 1、两段 Deploy 和
   DMA2 tick flit；显式 reset 后同一 epoch 下返回空任务表。
6. status v2 复验中，WAL 与真实 Node 的 deployment SHA-256 精确相同；全 0 篡改副本
   被判为 `divergent/identity_mismatch`，显式 reset 后 WAL 与 Node 表均为空。
7. 测试结束已恢复官方 Node/Cluster，并确认 `1 node / 0 task / 0%`。

随后补充的最终 DVS 输出 Gate 使用 task 2 `(0,11)`、bottom edge/DMA3、片外 source
`y=24`。官方 Python DPK/RuntimeOS 客户端经 Rust Cluster + Rust Node 完成安装、两段
Deploy、Reset/Write、三种分块执行和 Destroy。两段 Deploy 与官方逐字一致；单包及
1/10-tick 分块均得到 55 output ticks、1,338 spikes、类别 50，两个分块的 81 维计数与
单包逐项相同。测试后官方 Node PID 为 28470，八个 DMA fd 均由其持有；官方 Cluster
复查为 `1 node / 0 task / 0%`。

机器可读证据位于
`darwin-cluster-rs/docs/evidence/20260802-single-board-hil.json` 和
`darwin-cluster-rs/docs/evidence/20260802-deployment-identity-reconcile-hil.json`，最终
DVS 输出记录为
`darwin-cluster-rs/docs/evidence/20260802-dvs-output-fullstack-hil.json`。
