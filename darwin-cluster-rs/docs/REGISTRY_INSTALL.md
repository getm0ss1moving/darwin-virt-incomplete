# 单主板 Registry 原子安装

更新日期：2026-08-02。

## 1. 目标

`registry-install` 把一个或多个已编译 SNN 的 `.dpk`/config 目录转换为可由
`rpc-serve-registry` 直接加载的不可变目录：

```text
install-manifest.json
  -> 解析/选择 compiler config
  -> 读取精确 CoreUsageList 与大小核类型
  -> 按所选 DMA I/O 边分配 task ID 和物理 offset
  -> 为每个模型生成 v2 bundle
  -> bundle 自检 + registry 重载校验
  -> 原子发布 output directory
```

它替代官方 Cluster 的单板“安装和放置”子集，不做训练、SNN 编译、跨板路由或运行中
迁移。

## 2. 使用方式

```bash
cargo run --offline -- registry-install install-manifest.json installed-registry
```

输出目录必须不存在。成功后目录结构为：

```text
installed-registry/
  registry.json
  recipes.json
  install-report.json
  bundles/
    model-a/
    model-b/
  configs/
    model-a/
    model-b/
```

`registry.json` 是固定 placement 服务输入；`recipes.json` 和 `configs/` 用于
create-time 动态放置。`install-report.json` 记录静态基线的最终 task ID、offset、
有效核数、source 和 bundle 相对路径，可作为部署审计证据。

## 3. Manifest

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
      "source": "/models/dvs81.dpk",
      "selector": "optional/config/path",
      "task_id": 1,
      "offset": [0, 7],
      "input_edge": "top",
      "input_dma_port": 2,
      "input_source_coordinate": 6,
      "tick_count": 55,
      "drain_ticks": 5,
      "control_input_id": null,
      "verification_input_id": 0,
      "default_spike_type": 0,
      "tick_len_ms": 1
    }
  ]
}
```

`name` 也是 bundle 目录名，只允许 ASCII 字母、数字、点、下划线和连字符。
`model_path` 是 RuntimeOS 发给 RPC 的 alias，必须唯一。`source` 相对路径以 manifest
所在目录为基准；它可以是 compiler config 目录或 `.dpk`。`selector` 仅对 archive
有意义，目录 source 携带 selector 会被拒绝。

`task_id`、`offset`、模型级 `placement_policy`、`input_dma_port`、
`input_source_coordinate` 和 `tick_len_ms` 可省略。输入 source coordinate 省略时由最终
placement 和 `input_edge` 推导；top/left 可得到 `-1`，bottom/right 可得到 `24`，这些
是合法片外入口坐标，不会再被截断到 `0..23`。`tick_count` 包含 data 与 drain ticks，且
`drain_ticks < tick_count`。

## 4. 分配顺序

安装器使用单个 Darwin3 `CoreLedger`：24x24 坐标、`(0,0)` 系统保留、575 个可分配
core、精确 `CoreUsageList` mask 和逐核大小核校验。

1. 先校验并保留所有显式 task ID；自动 ID 从 `1..=8191` 的最小空洞开始分配。
2. 先保留所有显式 offset，不受 manifest 顺序影响。
3. 自动模型按有效核数降序、声明矩形面积降序、manifest 顺序排序。
4. 每个模型只在满足 `input_edge` DMA 可达性的候选中执行 deterministic `first_fit` 或
   `best_fit`。模型可直接贴边，也可留最后一行/列作为片内 edge router。
5. exact mask 不冲突即可共存；两个模型的声明矩形允许重叠。

这是确定性的贪心分配，不做全局回溯。某个排列存在可行解但贪心失败时，需要显式给出
offset 或调整模型顺序/策略。

## 5. 原子性与失败语义

安装过程先在 output 同级创建唯一隐藏目录
`.OUTPUT.staging-PID-TIME-ATTEMPT`。每个 bundle 生成后检查 task ID、offset 和 spike
fixture；全部完成后写 `registry.json`/`recipes.json`/`install-report.json`，再分别用
`BundleRegistry` 和 `RecipeRegistry` 重载整套结果。只有这些步骤都成功，才执行同
文件系统 `rename(staging, output)`。

任一步失败都会由 staging guard 递归清理，不会出现可被服务误加载的半成品 output。
发布前如果目标目录被其他进程创建，安装也会失败。当前没有覆盖跨文件系统复制，因为
staging 与 output 强制位于同一父目录。

## 6. 双模型实测

输入混合使用：

- 原始 `dvsgc81_persistent_stream_benchmark.dpk`；
- 解包后的 `fanout_f32_local` compiler config。

这是加入 DMA 边界约束前的历史双模型安装结果。未指定 task ID、offset 和 input source
coordinate，旧 `best_fit` 得到：

| 模型 | task | offset | 有效核 | tick | 输出 |
|---|---:|---:|---:|---:|---|
| DVS Gesture persistent | 1 | (0,7) | 77 | 50 + 5 drain | SPK |
| fanout controlled | 2 | (0,0) | 97 | 8 + 2 drain | SPK + Read |

两个声明矩形有重叠，但最终 174 个 active core 的 exact mask 不相交。两个生成 bundle 的
`bundle-verify` 均为 `spike_fixture=exact`。

第一次试验故意给两个模型固定 `input_source_coordinate=0`，DVS 在最终 offset 下产生
`source_distance_y=16`，构建器拒绝该路由。失败后既没有最终 output，也没有 staging
残留。删除错误覆盖值、让安装器按 placement 推导 coordinate 后安装成功。

## 7. RuntimeOS 闭环

真实 Python `wuyuan.runtime.RuntimeOS` 直接读取自动生成的 report/registry，经本地
`darwin-cluster-rs` 和 Rust mock Node 完成：

```text
create DVS -> create fanout -> resource=[1,2]/174
reset both -> run both
release DVS -> resource=[2]/97 -> run fanout again
release fanout -> resource=[]/0
```

Node 共记录 20 条命令，只有第一次 create 发送 NodeReset。两个模型各自两段 Deploy，
DVS 使用纯 SPK 输出，fanout 使用 SPK+Read；DVS Destroy 后 fanout 仍可推理。

证据边界：该实验使用 mock DMA，证明 DPK/config 到 registry、RuntimeOS RPC、资源账本、
Node wire 和任务隔离闭环，不证明旧 placement 的 DMA 可达性。当前实现不会再生成不满足
配置 I/O 边的这些候选。

同一安装产物的 `recipes.json` 还完成了 create-time 动态实验：同一 DVS 两个实例自动
放在 `(0,0)`/`(8,10)`；随后 DVS+fanout 自动放在 `(0,0)`/`(0,12)`。这些也是边界约束
加入前的 mock 资源/生命周期实验。详细事务、30 条 Node 命令和 cache 回收证据见
[DYNAMIC_PLACEMENT.md](DYNAMIC_PLACEMENT.md)。

## 8. DMA 边界放置复验

2026-08-02 删除单模型 DVS manifest 中的 `offset` 和 `input_source_coordinate`，保留
`input_edge=bottom`、`input_dma_port=3`。当前 `best_fit` 自动得到：

| 属性 | 自动结果 |
|---|---:|
| offset | (0,10) |
| region | (0,10) -> (13,22) |
| 有效核 | 77 |
| input source | y=23 |
| bundle fixture | exact |

这里物理 `y=23` 被保留为最后一个片内 edge router。另一个固定 `(0,11)` Gate 让模型
region 直接到 `y=23`，输入 source 为片外 `y=24`，已通过 Rust Cluster + Rust Node +
Darwin 的 81 类输出 HIL。两种情况覆盖“经 edge router”和“模型核直接出片”两条路径；
证据见
[20260802-dvs-output-fullstack-hil.json](evidence/20260802-dvs-output-fullstack-hil.json)。

## 9. 尚未覆盖

- 已发布 registry 的不可变版本安装、原子 active 切换、任务版本钉住和引用保护卸载已经
  由 Registry Catalog 实现，并完成真实 Darwin HIL；见
  [VERSIONED_REGISTRY.md](VERSIONED_REGISTRY.md)。尚未实现 live migration、自动 canary
  和健康门禁回滚；
- 运行中任务迁移；create-time 重生成 wire 已完成；
- allocator 全局回溯、优先级、deadline、抢占和碎片整理；
- task lifecycle、artifact identity 和资源保留已落盘；仍没有无损进程崩溃接管和多
  Cluster 仲裁；
- 多主板放置、跨板 relay/sync 和资源发现；
- 自动 edge/DMA port 选择；当前是 manifest 指定 edge/port，allocator 在该边内保证可达；
- 边界约束下的同模型多实例及双模型真板 HIL。
