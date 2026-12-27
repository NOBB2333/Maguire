# 02 — 统一式 Runtime 架构详解

本文档深入说明 `Maguire.Framework` 的核心运行时机制：**部署角色、HRW 分片与 Epoch 栅栏、Frontier 与精确去重、ALC 热插拔、九维非叠加配额与五阶段资源预算、CAS 安全资产、双阶段 Inbox 与 Outbox，以及 Schema V12 数据模型**。

---

## 一、总体架构与统一进程 / 拆分角色部署

`Maguire.Host` 采用**一套代码、按角色装配**的统一式 Runtime 设计（`MaguireHostRole`）：

| 角色（`--role`） | 启用的子系统 | 典型用途 |
|---|---|---|
| `All` | HTTP `/v1` 控制面 + gRPC `MaguireClusterControl` + Coordinator（Cronos/Lease/Sweep）+ Worker（拉取与执行） | 本地开发、单机部署、中小规模一体机 |
| `Api` | HTTP `/v1` 控制面、SSE、OpenAPI、Prometheus `/metrics`、健康探针、gRPC（若配置 `--grpc-port`） | 无状态水平扩展的控制面入口 |
| `Coordinator` | Cronos 计划扫描（`pg_try_advisory_lock` 选主）、分区租约管理、集群 gRPC 数据面/控制面、探针 | 集群协调者与分片仲裁者 |
| `Worker` | 仅拉取/执行任务（可直连数据库，或通过 `--coordinator-grpc` 走纯 gRPC 远端数据面）、进程/卷/可选硬件采样、探针 | 无公网入口的弹性计算节点 |

```mermaid
flowchart LR
    Platform["Maguire.Platform\n(控制面 UI / B2B API)"] -->|"REST /v1 + SSE"| API["Maguire.Host\nrole=api"]
    API -->|"权威状态读写"| DB[("PostgreSQL 16\n或 SQLite WAL\nSchema V12")]
    Coord["Maguire.Host\nrole=coordinator"] -->|"Advisory Lock\nCronos & Lease"| DB
    Worker1["Maguire.Host\nrole=worker #1"] -->|"gRPC MaguireClusterControl\nPullTasks / CommitBatch"| Coord
    Worker2["Maguire.Host\nrole=worker #2"] -->|"gRPC 或直连"| DB
    Worker1 -.->|"可选全局配额权威"| Redis[("Redis")]
    Worker1 -->|"CAS 二进制对象"| Obj[("Local / S3 对象存储")]
    Coord -->|"Outbox 投递"| Delivery["Webhook / RabbitMQ / Kafka"]
```

核心设计准则：
- **权威状态唯一**：Run、Task、Attempt、DedupKey、PluginVersion、QuotaPolicy、Outbox 全部以关系数据库（PG16 / SQLite）为唯一事实源。
- **不以中央 MQ 搬运完整 HTTP 响应**：MQ 仅作为事件通知与 Outbox 下发通道；响应解析与结构化结果直写存储，大二进制资产直落 CAS 对象存储。
- **轻量全局 Observer（不做通用爬虫 Middleware 链）**：只在 Run / Task Attempt / Request 三个固定边界暴露 `IExecutionObserver` 与 OpenTelemetry/Serilog 观测，业务逻辑（签名、解密、解析）全部写在普通 C# 方法中。

---

## 二、HRW 一致性分片与 Epoch 栅栏

当 `--partitions > 1` 时，任务 Frontier、计划触发与运行分区计数会按分区切片，避免单点锁竞争：

1. **加权集合哈希（Weighted Rendezvous Hashing, HRW）**：
   - 位置：`Maguire.Cluster.PlacementEngine`（`ComputeRendezvousAndFitnessScore`）。
   - 根据 Worker 实时能力画像（槽位余量、本地性、失败惩罚）和分片 ID 计算 Rendezvous 分数选出 Top-K 候选节点，并在 `cluster.placement_reservation` 中记录带 TTL 的防超卖预留记录。
   - 相比传统取模分片，节点扩缩容时仅迁移最小比例的分片。
2. **分区租约与单调 `OwnerEpoch` 栅栏**：
   - Worker 必须先调用 `AcquirePartition` 获得某分片的租约及严格递增的 `OwnerEpoch`，执行期间通过 `RenewPartition` 续租。
   - 在分区存储（`IPartitionFencedFrontierStore`）下，所有 `PullTasks` 与 `CommitBatch` **必须携带 `has_partition_fence=true`、`fenced_partition_id` 与 `fenced_owner_epoch`**。
   - 若旧 Worker 发生 GC 长停顿或网络分区导致租约被新 Worker 接管（`OwnerEpoch` 递增），旧 Worker 的滞后提交将被原子拒绝（归类到 `fenced_task_ids`），彻底杜绝双写与脑裂。
3. **Run 与 Attempt 级双重栅栏**：
   - `RunGeneration` 与 `CommandRevision`（乐观锁）：防止并发 Pause/Resume/Cancel 覆盖指令。
   - `AttemptEpoch`：每次重试或租约过期接管都会递增，旧尝试无法回写覆盖新尝试的结果。

---

## 三、Frontier 漏斗、L1/L2/L3 与 XxHash128 精确去重

任务在 Frontier 内遵循严格可观测的状态漏斗：

```mermaid
flowchart LR
    Unexpanded["Unexpanded\n(未展开 Seed)"] --> Ready["Ready\n(就绪待执行)"]
    Ready --> Leased["Leased\n(租约执行中)"]
    Leased -->|"成功 + 原子提交\nResults/ChildTasks/Assets/Events/Checkpoints"| Succeeded["Succeeded"]
    Leased -->|"可重试错误"| RetryWait["RetryWait\n(退避等待)"]
    RetryWait -->|"到期"| Ready
    Leased -->|"耗尽重试 / 不可重试"| Dead["Dead\n(死信冻结)"]
    Dead -->|"受控重放 (Dry-Run 后)"| Ready
    Leased -->|"跨分片迁移"| TransferPending["TransferPending"]
    Leased -->|"取消"| Cancelled["Cancelled"]
```

- **三级存储层次**：
  - **L1（热工作集）**：数据库 `runtime.task` 与 `runtime.run_partition_counters` 维护当前活跃任务与计数。
  - **L2（精确去重索引）**：`frontier.key_index` 存储精确去重键。
  - **L3（超大规模冷段）**：`frontier.segment_manifest`、`frontier.block`、`frontier.block_override` 与 `LocalSegmentStore` 将海量冷任务切块落盘（按读取租约 `segment_read_lease` 和退役队列 `segment_retirement` 回收），避免把百万/亿级任务全部塞入 RAM。
- **XxHash128 精确去重（绝不概率跳过）**：
  - 使用纯 BCL `System.IO.Hashing.XxHash128`（`DedupKeyFingerprint`）对规范化业务键字节与 `DedupScope`（`TenantId` / `ScopeKind` / `ScopeId` / `SourceId` / `AuthorizationScope` / `TaskKind`）生成 128 位指纹，并保留规范键字节用于精确判等。
  - 每次 `CommitBatch` 在**同一个数据库事务**中原子写入：任务终态、产出结果（`runtime.result`）、派生子任务（`runtime.task` + 去重校验）、资产引用（`assets.reference`）、Outbox 领域事件（`events.outbox`）和游标检查点（`runtime.checkpoint`）。

---

## 四、ALC 可回收热插拔与卸载诊断

位置：`Maguire.Hosting.Plugins.Loading.CollectibleAlcPluginLoader`

1. **隔离加载**：每个 `(packageId, version, contentHash)` 装入独立的 `CollectibleSpiderLoadContext`（继承 `AssemblyLoadContext(isCollectible: true)`），支持同进程同时运行同一爬虫的多个版本（例如老版本排空 `Draining`，新版本已 `Active` 承接新流量）。
2. **生命周期状态机**：`Installed` → `Loaded` → `Active` → `Draining` → `Unloaded`（或 `UnloadFailed`）。
   - 老版本进入 `Draining` 后**停止接收新 Run/顶层任务，但允许在途任务必要派生子任务**，确保已接受的任务完整性。
3. **无反射源生成注册**：编译期由 `Maguire.Generators` 生成 `ISpiderPackageRegistration` 静态分发委托，运行期零反射调用。
4. **卸载与泄漏诊断（`PluginUnloadDiagnostic`）**：
   - 卸载时先调用 `SpiderJsonDefaults.ReleaseCollectibleContext(ctx)` 清理 `System.Text.Json` 反射缓存，再调用 `DetachAndUnload()`，保存 `WeakReference(trackResurrection: false)` 并执行多轮 GC 验证。
   - 若因静态事件、后台线程或静态集合仍持有强引用导致 ALC 无法回收，诊断状态会标记为 `PluginLifecycleState.UnloadFailed` 并记录原因（例如 `Collectible AssemblyLoadContext remained alive after N GC verification rounds`），供平台「制品包与矩阵」页面直观告警。

---

## 五、九维非叠加配额与五阶段资源预算

位置：`Maguire.Abstractions.Ports.IResourceGovernor`、`ClusterResourceGovernor`

### 1. 九维非叠加作用域（`ResourceScopeKind`）

维度之间**不是累加关系，而是最严约束生效（Min-Cap）**：一个请求必须同时满足全部适用维度的并发上限、速率桶（TPS/QPS）与缓冲字节上限。

| 枚举值 | 维度 | 说明 |
|---|---|---|
| `0` | `Global` | 集群全局上限 |
| `1` | `Tenant` | 单租户上限 |
| `2` | `Solution` | 单方案（Solution）上限 |
| `3` | `Spider` | 单逻辑 Spider 上限 |
| `4` | `Run` | 单次运行（Run）上限 |
| `5` | `Source` | 横切授权数据源上限 |
| `6` | `Domain` | 横切目标域名上限（礼貌抓取保护） |
| `7` | `Ip` | 横切目标 IP 上限（防止多域名指向同一源站打爆） |
| `8` | `Worker` | 单 Worker 节点容量上限 |

- **动态调低采用自然排空（`PolicyEnforcementState.Draining`）**：下调上限不会强杀在途请求，而是拒绝新准入，直到在途数自然回落到新上限以下。
- **单Authority原则**：可选启用 Redis（`RedisQuotaAndCacheAdapter`）作为全局配额权威，未启用时使用 PostgreSQL（`PostgresQuotaGrantAuthority`）或 SQLite 进程内权威，不会出现双权威脑裂。

### 2. 五阶段独立资源许可（`ResourceStageKind`）

避免慢解析或磁盘写入长期占用宝贵的 HTTP 连接槽位：

| 枚举值 | 阶段 | 职责 |
|---|---|---|
| `0` | `Http` | 物理 HTTP 请求执行许可 |
| `1` | `CpuParse` | CPU 解析与计算槽位（**绝不跨越网络等待持有**） |
| `2` | `Storage` | 持久化存储提交槽位 |
| `3` | `FileTransfer` | 流式大文件下载传输槽位（`MeteredMultipartDownloaderTransport`） |
| `4` | `Browser` | 隔离无头浏览器槽位（`PlaywrightBrowserTransport`） |

---

## 六、CAS 安全资产与脱敏流式读取

位置：`Maguire.Assets`（`AssetEngine`、`RuntimeAssetStager`）与 `Maguire.Storage.Local` / `Maguire.Storage.S3`

1. **内容寻址去重（CAS）**：二进制附件（PDF、图片、压缩包、报告）写入前在暂存目录流式计算 **SHA-256 摘要（`AssetId`）**，底层对象表 `assets.object` 按摘要物理去重保存，不同任务/运行仅在 `assets.reference` 新增逻辑引用，直观节省存储空间。
2. **断点续传下载检查点**：`assets.download_checkpoint` 配合 `MeteredMultipartDownloaderTransport` 支持分块计量下载与恢复。
3. **零路径暴露**：对外控制面接口 `GET /v1/runs/{id}/assets` 只返回脱敏引用 metadata（`referenceId`、`safeFileName`、`sha256`、`lengthBytes`、`availability`），永不暴露底层磁盘路径或 S3 Bucket/Key；读取内容必须经鉴权接口 `GET /v1/runs/{id}/assets/{referenceId}/content` 流式代理。
4. **S3 适配器支持**：支持 AWS S3、SeaweedFS 及 MinIO 对照配置，默认开启 `EnforceTenantNamespacing = true`。

---

## 七、双阶段 Inbox 与事务性 Outbox

位置：`Maguire.Delivery`（`OutboxDispatcher`、`InboxProcessor`）

1. **事务性 Outbox**：领域事件随任务 `CommitBatch` 同事务写入 `events.outbox`（与业务数据强一致），由 `OutboxDispatcher` 按租约领取投递至 Webhook（带 SSRF 安全策略与租户 AES-GCM 签名密钥）、RabbitMQ 或 Kafka。超过最大重试次数（默认 6 次）进入 `DeadLetter`，支持按单条 `EventId` 从控制面人工重放。
2. **双阶段 Inbox（`InboxProcessor`）**：
   - 当存储支持 `SupportsTwoPhaseProcessing` 时，消费 `(consumerId, eventId)` 自动升级为**两阶段租约**：
     1. `TryBeginProcessingAsync` 抢占 `Processing` 租约并取得单调递增的 `ProcessingEpoch`；已完成则返回 `AlreadyCompleted` 自动去重，活跃占用则抛 `InboxLeaseConflictException`。
     2. 执行业务 handler；若抛异常，使用 `ProcessingEpoch` 栅栏调用 `TryAbortProcessingAsync`（**绝不删除更新一代 Worker 的租约或已完成行**）。
     3. 在 `catch` 块之外调用 `CompleteProcessingAsync` 标记完成——确保即使完成写回偶发超时，也不会误回滚已提交的业务副作用。

---

## 八、Schema V12 表族速览

PostgreSQL 与 SQLite 均使用 `CurrentSchemaVersion = 12`（定义于 `PostgresDatabaseMigrator.cs` 与 `SqliteDatabaseMigrator.cs`），PostgreSQL 按 4 个 Schema 逻辑分层：

| Schema | 核心表 | 职责 |
|---|---|---|
| `runtime` | `schema_migrations`、`id_allocator`、`run`、`task`、`attempt`、`result`、`checkpoint`、`plan`、`plan_occurrence`、`http_validator_cache`、`entity_state`、`entity_history`、`plugin_version`、`invocation`、`control_operation`、`run_event`、`tenant_fairness`、`tenant_secret`、`task_failure_event`、`run_partition_counters`、**`plan_ownership`（V12 新增）** | 运行生命周期、任务状态、结果、Cronos 计划、插件版本、AES-GCM 租户密钥、失败历史、事件流、计划属主永久登记 |
| `frontier` | `key_index`、`segment_manifest`、`segment_read_lease`、`segment_retirement`、`block`、`block_override`、`shard_transfer`、`shard_transfer_inbox` | XxHash128 精确去重索引、L3 冷段清单与租约、跨分片迁移箱 |
| `cluster` | `worker`、`partition`、`quota_grant`、`resource_policy`、`rate_bucket`、`fenced_worker`、`rebalance`、`route_manifest`、`placement_reservation` | 节点心跳/遥测、分片租约、九维配额策略与速率桶、HRW 预留、再平衡 |
| `events` | `outbox`、`outbox_target`、`inbox`、`subscription`、`delivery`、**`subscription_ownership`（V12 新增）** | 事务性 Outbox、订阅与投递记录、双阶段 Inbox、订阅属主永久登记 |
| `assets` | `object`、`reference`、`download_checkpoint` | CAS 物理对象、脱敏逻辑引用、下载断点 |

> **Schema V12 核心安全增量**：新增 `runtime.plan_ownership` 与 `events.subscription_ownership` 两张永久属主绑定表（迁移时自动从 `runtime.plan` 与 `events.subscription` 回填），确保即使某租户删除了一个 `plan_id` 或 `subscription_id`，其他租户也无法抢注同名 ID 来窥探或复用历史执行/投递记录。
