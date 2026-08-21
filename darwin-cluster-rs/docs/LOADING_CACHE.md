# Darwin loading cache

本文记录 Rust Cluster/Node 已实现的五层部署缓存对象。目标是把 DPK 解析、配置块展开、
placement 绑定、Host->Node 传输和 task 状态分开，且不改变最终 Node->Darwin DMA 内容。

## 对象与身份

| 层 | 身份 | 已缓存内容 | 排除的动态字段 | 当前存储 |
|---|---|---|---|---|
| ModelImage | `ModelImageKey` | placement 前的逻辑 core 与 block 引用 | task、offset、DMA、sync | Cluster 内存 + `objects/model/<key>.json` |
| CoreBlock | `CoreBlockKey` | `storage_area/block_id/word_equal/address/config_length/data` | core 坐标、placement、output route | ModelImage 内按内容共享 `Arc<ConfigBlock>` |
| DeployTemplate | `deploy_template_key` | enable/disable/deploy 三阶段的 unit 顺序与 flit | task、board、DMA port、sync | Node 有界 LRU，flit 为 `Arc<[u32]>` |
| PlacementBinding | descriptor + `RouteSignature` | offset、region、input edge/source、DMA、sync；hot/header/payload/output/boundary digest | task request identity | bundle metadata |
| TaskBinding | RustCachedDeploy v2 entry + exact transition key | request IDs、board、三阶段 DMA ports、sync targets、前序摘要与 sequence | 不可变 flit | 每次请求 + Node 1024 项 transition LRU |

`ModelImageKey` 覆盖 deployment config SHA-256、compiler ABI、compact IR format 和 builder
revision。`CoreBlockKey` 在 placement 和 output relocation 之前计算；两个逻辑 core 的完全
相同 block 在内存和 compact object 中只保存一次。

`RouteSignature` 把四-flit write package 分成 header 与后三个 payload flit，并单独记录
output patch 和 Deploy part boundary。它可以可靠区分：

1. `shares_hot_flits_with=true`：完整 Node hot template 可直接共享。
2. hot 不同但 `shares_write_payload_with=true`：只发生路由 header 变化，具备 header overlay
   优化条件。
3. payload、output patch 或 part boundary 不同：禁止该级复用。

当前第 1 类已经由 Node template cache 实际利用；第 2 类已完成识别和 metadata 校验，
尚未实现“缓存 payload 后用新 header 直接物化 flit”的生成加速。

## 命中与回退

```text
DPK/config
  -> ModelImage memory hit / persistent hit / parse miss
  -> CoreBlock content interning
  -> placement + output relocation
  -> bundle metadata validation
  -> RustCachedDeploy v2(template key + task binding)
       hit  -> Node 直接复用 Arc flit，完整执行 Node->Darwin DMA
       miss -> FileNotFound before DMA
             -> RustDeployStream / RustDeployBatch / ordinary Type 3
             -> cold success admits canonical template
```

Node 先查询 exact TaskBinding transition；cold admission 已为原绑定预填结果。只有新
task/board/port/sync/前序摘要/sequence 组合首次出现时，才用缓存模板流式重建原始 Type 3
body 的 deployment digest 并登记结果。摘要仍覆盖 task、board、Deploy sequence、前序摘要
和完整 body 字节；缓存不会弱化 WAL/Node 对账。
单条 Deploy 和 2..8 个端口不冲突的多任务 Deploy 都可走 v2。多分片同 task、共享 DMA
port 的请求仍按原顺序冷部署，不错误并行。

## 持久化与管理

ModelImage compact object 在 Cluster 重启后可复用，并在加载时重新校验每个 CoreBlockKey。
`recipe-cache-prune` 会删除 managed variants、staging directory 和 model objects；未知文件
保持不动并计入 `ignored_entries`。Node DeployTemplate 只驻留内存，容量由
`DARWIN_NODE_RS_DEPLOY_CACHE_BYTES` 控制，`NodeReset` 保留，Node 进程重启清空。
TaskBinding transition 最多保留 1024 项并按 LRU 淘汰，不复制模板 flit。

## 测试边界

- CoreBlock 重复引用和 compact object round-trip 后展开结果一致。
- ModelImage 验证 `miss -> memory_hit -> Cluster 重启后 persistent_hit`。
- RouteSignature 验证 exact、header-only、payload 和 part-boundary 四类变化。
- RustCachedDeploy v2 单 entry wire round-trip；同一模板跨 task/port/sync 重绑定。
- 热路径 deployment digest 与重建完整 Type 3 body 的摘要完全相同。
- cold DMA 与 cache template 共享同一 `Arc<[u32]>`，canonical LRU 不重复计费。
- Cluster cache miss 仍回退到完整 Deploy；本地 ZeroMQ 测试覆盖 cold/warm 往返。

## 2026-08-04 真机性能与修复

单 Darwin3 板直连 Rust Node，使用两个 97-core task、DMA2 + DMA3、每 task 两个 Deploy
part。每次完整部署的 Host 源 wire 为 15,482,416 B，实际 Node->Darwin DMA payload 为
15,475,584 B；reset 和状态查询均在计时区间外。

| 路径 | 样本 | Host 发送 | 平均延迟 | 相对 explicit |
|---|---:|---:|---:|---:|
| explicit batch | 5 | 15,482,416 B | 3698.82 ms | 1.00x |
| 1 MiB streamed | 5 | 15,483,408 B | 4271.67 ms | 0.87x |
| v2 before fix | 5 | 464 B | 1147.56 ms | 3.22x |
| v1 control，同一旧二进制 | 3 | 272 B | 257.35 ms | 14.34x |
| v2 exact transition hit | 5 | 464 B | 260.37 ms | 14.21x |

首轮 v2 trace 显示两波 DMA 分别稳定在 157.92 ms、79.57 ms，但 DMA 前 CPU 分别为
598.65 ms、290.92 ms。原因是 v2 每次回放都用纯 Rust SHA-256 扫描完整模板，实测约
17.4 MB/s。加入有界 exact TaskBinding transition cache 后，DMA 前 CPU 降为 0.18 ms、
0.20 ms；DMA 总计 237.86 ms，有效聚合 payload 带宽 62.05 MiB/s。v2 fixed 相比 before
提升 4.41x，与 v1 control 仅相差 1.17%。

![Loading cache HIL](evidence/20260804-loading-cache-hil.png)

证据：

- `evidence/20260804-stream-cache-deploy-v2-hil.json`：修复前 v2。
- `evidence/20260804-stream-cache-deploy-v1-control-hil.json`：同二进制 v1 控制。
- `evidence/20260804-stream-cache-deploy-v2-binding-cache-hil.json`：修复后 v2。
- `evidence/20260804-loading-cache-hil-analysis.json`：trace 聚合和 before/after 计算。
- 三份 `20260804-darwin-node-*-trace.jsonl`：Node/DMA 原始真机追踪。

尚未解决的是 cold admission：当前 explicit、streamed 相比引入 canonical template key 前
的历史样本分别增加约 866 ms、1002 ms。现有数据指向 ARM 上额外的 template SHA-256，
但这不是同一二进制 A/B；下一步应让可信 Cluster 在流式 begin 中携带预计算 template key，
或为 Node SHA 提供更快实现，并保持内容身份校验。

## 2026-08-05 cold admission 优化与同机 A/B

`RustDeployStream` v2 的 Begin entry 现在携带由可信 Cluster 预计算的 `template_key` 和
legacy `task/board/raw-body key`。Node 仍接受 v1；v2 Data 在 DMA 成功后直接追加到最终
`Vec<u32>` template unit，Commit 直接转成 canonical cache object，不再重建完整 byte body、
重新解析 `DeployBody`，也不再在 Cortex-A9 上计算这两个不可变 key。状态相关的 ordered
deployment digest 仍由 Node 覆盖完整 body 计算，因此 task digest、sequence 和 WAL 对账
语义未改变。未认证的 Host->Node 链路本来就能提交任意 DMA；生产环境启用 v2 前仍应将
Node 私有端口限制在可信 Cluster 网络内。

同一 ARM 二进制、同一双 97-core/DMA2+DMA3 workload、1 MiB chunk；v1/v2 两组之间重启
Node 清空 cache，各 1 次预热和 5 次正式样本：

| 路径 | v1 mean | v2 mean | 变化 |
|---|---:|---:|---:|
| streamed cold admission | 4046.62 ms | 2314.24 ms | **1.75x，-42.81%** |
| explicit batch control | 3694.99 ms | 3698.32 ms | +0.09% |
| warm cache replay | 260.94 ms | 261.26 ms | +0.12% |

v2 Begin 总计只增加 `288 B` identity metadata。Node trace 将 streamed 路径分解为：

| 每次完整部署 | v1 | v2 | 结论 |
|---|---:|---:|---|
| Begin | 0.85 ms | 0.87 ms | 不变 |
| Data 合计 | 1325.61 ms | 1325.79 ms | 不变 |
| 其中 stream DMA rounds | 274.31 ms | 273.72 ms | 不变，不是本次瓶颈 |
| Commit 合计 | 1821.06 ms | 78.44 ms | 减少 1742.62 ms |
| Host E2E 减去 Node stream timer | 899.11 ms | 909.15 ms | 传输/ACK 残差不变 |

因此结论从“推测额外 SHA”升级为同二进制因果 A/B：慢点是 ARM cold admission，具体集中
在 Commit 的 raw-body reparse、template SHA 和 legacy SHA，而不是 Node->Darwin DMA。
当前 v2 仍有一遍 ordered deployment SHA，Data 去除 DMA 后约 `1.05 s`；下一步可研究
Host 计算 next digest + Node 对 `expected_previous_digest/deploy_sequence` 做 CAS，以及
双 buffer/windowed ACK 来降低约 `0.91 s` 的传输残差。普通 explicit batch 尚未携带
预计算 identity，因此本轮没有优化它。

机器可读证据为 `evidence/20260805-cold-admission-analysis.json` 及其中列出的两份 HIL
报告和两份原始 trace。两组每轮 task digest/count 检查通过，最终 Node task 状态均为空；
测试后官方 `DarwinOS-Node` 已恢复并监听 9217。
