# 单主板 Registry 在线版本管理

更新日期：2026-08-02。

## 1. 目标与边界

`registry-install` 仍负责离线读取 DPK/config、放置模型并生成自包含候选目录。运行中的
Cluster 不重复编译模型，而是把完整候选目录发布为一个不可变版本：

```text
registry-install -> candidate directory
                         |
                         v
catalog/versions/<version>/      immutable artifact
catalog/catalog.json             active pointer + SHA-256 metadata
task-journal.json                task -> version + artifact digest
```

激活版本只改变后续 `task_create` 的解析目标。已经部署到 Darwin 的任务继续使用创建时的
bundle、版本号和摘要，不会被热替换或迁移。旧版本只有在不是 active 且内存任务/WAL 都
不再引用时才能卸载。

当前边界仍是单主板、单 Cluster owner。版本管理 API 是 Rust 私有运维扩展，不属于官方
RuntimeOS 协议，也没有独立认证层；服务应绑定 loopback 或受权限保护的 IPC endpoint。

## 2. 使用方式

先生成候选目录，再初始化 catalog：

```bash
darwin-cluster-lab registry-install install-manifest.json candidate-v1

darwin-cluster-lab registry-catalog-create \
  /var/lib/darwin-cluster/catalog v1 candidate-v1
```

以 versioned managed 模式启动：

```bash
darwin-cluster-lab rpc-serve-catalog-managed \
  tcp://127.0.0.1:18089 \
  /var/lib/darwin-cluster/catalog \
  /var/lib/darwin-cluster/task-journal.json \
  tcp://172.31.111.35:9217 \
  tcp://0.0.0.0:49327 \
  tcp://0.0.0.0:49328 \
  refuse
```

运行中通过同一 RPC endpoint 管理版本：

```bash
darwin-cluster-lab registry-catalog-status tcp://127.0.0.1:18089

darwin-cluster-lab registry-catalog-publish \
  tcp://127.0.0.1:18089 v2 candidate-v2 inactive

darwin-cluster-lab registry-catalog-activate \
  tcp://127.0.0.1:18089 v2

darwin-cluster-lab registry-catalog-uninstall \
  tcp://127.0.0.1:18089 v1
```

`publish ... activate` 可以在一次事务中发布并激活。候选路径是 Cluster Host 本地路径；
发布成功后候选目录可删除。Cluster 停止时可用 `registry-catalog-inspect <catalog-dir>`
取得独占锁并完整验证所有 artifact；运行中应使用 `registry-catalog-status`。

## 3. 磁盘格式和校验

```text
catalog/
  catalog.json
  catalog.lock
  versions/
    v1/
      registry.json
      bundles/...
      configs/...
    v2/...
```

`catalog.json` format v1 包含 board ID、单调 `generation`、`active_version`，以及每个
版本的相对 root、安装时间、model aliases 和整棵目录的 SHA-256。目录摘要覆盖排序后的
相对路径、文件长度和内容；符号链接、特殊文件、非 UTF-8 路径均被拒绝。

加载时还会验证：

1. 每个 `registry.json` 的 bundle 都位于对应版本根目录内；
2. 所有版本的 board ID 和 `board_node_id` 一致；
3. catalog 中的 model aliases 与 registry 实际值一致；
4. 实际目录摘要与 catalog 记录完全相等；
5. 只有一个进程持有 `catalog.lock`。

因此 catalog 不是一个可随意改写 bundle 的符号链接集合。任何已发布文件被修改，下一次
打开都会失败；升级必须发布新版本。

## 4. 发布、激活和卸载事务

发布顺序：

```text
validate candidate ownership
  -> SHA(candidate before)
  -> copy into versions/.VERSION.version.staging-*
  -> fsync copied files/directories
  -> SHA(candidate after) == SHA(copy)
  -> rename staging -> versions/VERSION
  -> fsync versions/
  -> atomically persist catalog.json generation+1
```

激活只原子更新 `active_version` 和 generation，不发送 Node/DMA 命令。因为管理请求和
`task_create` 在同一个 REP event loop 中串行处理，创建操作只会看到切换前或切换后的
完整 catalog，不会看到半版本。

创建 versioned task 时，Cluster 把 `registry_version` 与 `artifact_sha256` 同时保存到：

- 内存 `ActiveTask`；
- 持久化任务 WAL；
- `clst_hal` type 8/9 的 task list。

卸载先汇总内存任务与 WAL 引用。active 版本、有引用的版本、以及存在无法解析 artifact
identity 的旧日志时都会拒绝。通过检查后先原子删除 catalog 记录，再删除版本目录；若
最后的目录清理失败，返回 `cleanup_error`，但该版本已不再可被新任务解析，重启时会继续
清理孤儿目录。

## 5. 崩溃窗口

| 崩溃位置 | 磁盘状态 | 重启处理 |
|---|---|---|
| staging copy 中 | 只有隐藏目录 | 删除 staging |
| version rename 后、catalog 提交前 | 完整但未引用的版本目录 | 删除 orphan version |
| catalog 提交后 | 新版本是 authoritative | 重载并校验摘要 |
| activate 提交中 | 旧或新完整 JSON | rename 保证二选一 |
| uninstall catalog 提交后、目录删除前 | catalog 已无该版本，目录仍在 | 删除 orphan version |

任务生命周期仍由独立 WAL 保证。format v1 的旧 WAL 没有版本字段时，服务尝试用
`bundle_root` 反查版本；无法反查的记录会阻止任何卸载，不能通过猜测绕过。`refuse/reset`
恢复策略和 Type 9 整板清场语义不变。

## 6. 真实 Darwin HIL

环境为本地 Rust Cluster、远端 ARM Rust Node 和单颗 Darwin3。开始与结束均通过官方
API 确认 `1 node / 0 task / 0% core usage`。

1. v1 catalog 摘要为 `30eb80...c4a72`，创建 DVS task 1 `(0,7)`，77 核，完成
   Reset/Write 和 55 tick SPK。
2. DVS 保持驻留时发布并激活 v2，摘要为 `ce2fef...b8614`。catalog generation 变为 2，
   active=v2，但 v1 仍显示 `referenced_task_ids=[1]`。
3. 卸载 v1 返回 `status=1`：`tasks {1} still reference it`。该操作没有产生任何 Node
   命令或 DMA 流量。
4. DVS 正常 Destroy 后，v1 卸载成功，generation 变为 3，`cleanup_error=null`。
5. 从 v2 创建 fanout task 2 `(0,0)`，97 核，完成 Reset/Write、10 tick SPK、Read 和
   Destroy；最终 WAL generation 8、`tasks=[]`。
6. Cluster 停止后，Rust Node 私有状态为 parity 0、recovery=false、`tasks=[]`；随后
   恢复官方 Cluster/Node并再次确认空板。

Node 共记录 19 个请求（含最终只读 status）：

```text
NodeReset,
Deploy x2 / SetTickLen / Reset / Write / Spk55 / Write / Destroy (DVS),
Deploy x2 / SetTickLen / Reset / Write / Spk10 / Read / Write / Destroy (fanout),
RustNodeStatus
```

机器可读证据见
[evidence/20260802-versioned-registry-hil.json](evidence/20260802-versioned-registry-hil.json)。

## 7. 尚未实现

- 运行中任务迁移、热替换或神经元状态转换；
- 自动 canary、流量分配、健康检查和失败后自动回滚；
- 发布身份认证、签名、远端 artifact store 和权限模型；
- 多 Cluster 共享 catalog、多主板版本一致性和分布式事务；
- 无损接管旧 Node task；当前仍只有 `refuse` 或整板 `reset`。

在这些能力出现前，“回滚”是把仍保留的旧版本重新 activate，只影响后续创建；它不会
改变已部署任务，也不会恢复已经卸载的 artifact。
