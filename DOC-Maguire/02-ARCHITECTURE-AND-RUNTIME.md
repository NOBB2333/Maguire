# 02 — 统一式 Runtime 架构详解

本文档深入说明 `Maguire.Framework` 的核心运行时机制：**部署角色、HRW 分片与 Epoch 栅栏、Frontier 与精确去重、ALC 热插拔、九维非叠加配额与五阶段资源预算、CAS 安全资产、双阶段 Inbox 与 Outbox，以及 Schema V13 数据模型（物理数据集表与统一全量 HTTP/HTTPS 抓包追踪）**。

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
    API -->|"权威状态读写"| DB[("PostgreSQL 16\n或 SQLite WAL\nSchema V13")]
    Coord["Maguire.Host\nrole=coordinator"] -->|"Advisory Lock\nCronos & Lease"| DB
    Worker1["Maguire.Host\nrole=worker #1"] -->|"gRPC MaguireClusterControl\nPullTasks / CommitBatch"| Coord
    Worker2["Maguire.Host\nrole=worker #2"] -->|"gRPC 或直连"| DB
    Worker1 -.->|"可选全局配额权威"| Redis[("Redis")]
    Worker1 -->|"CAS 二进制对象"| Obj[("Local / S3 对象存储")]
    Coord -->|"Outbox 投递"| Delivery["Webhook / RabbitMQ / Kafka"]
```

核心设计准则：
- **权威状态唯一**：Run、Task、Attempt、DedupKey、PluginVersion、QuotaPolicy、Outbox、业务数据集（`datasets.tbl_*`）与 180 天抓包（`runtime.http_exchange`）默认全部以 PostgreSQL 为唯一事实源；超高并发场景下可选接入 Redis/Garnet 互斥替代分布式配额锁。
- **远端 Worker 极简部署**：生产扩容时，远端采集服务器**只需部署单进程 `Maguire.Host --role Worker`**（通过 `--coordinator-grpc` 接入主节点），**不需要部署 `Maguire.Platform` 的后端或前端**；`Maguire.Platform` 全网只需集中部署 1 套。
- **不以中央 MQ 搬运完整 HTTP 响应**：MQ 仅作为事件通知与 Outbox 下发通道；响应解析与结构化结果直写存储，大二进制资产直落 CAS 对象存储。
- **轻量全局 Observer（不做通用爬虫 Middleware 链）**：只在 Run / Task Attempt / Request 三个固定边界暴露 `IExecutionObserver` 与 OpenTelemetry/Serilog 观测，业务逻辑（签名、解密、解析）全部写在普通 C# 方法中。
- **空闲 CPU 自适应退避与 0ms 即时唤醒**：Worker 空闲轮询与在途空 Claim 均采用 **`15ms → 500ms`** 指数退避（`IdlePollInterval` / `MaxIdlePollInterval` / `MaxInFlightEmptyClaimDelay`），配合合并式唤醒信号（`CoalescingWakeSignal`）；控制变更（插件安装/激活/卸载、排空、重平衡）通过 `ControlGeneration` 立即触发节点状态与插件同步，普通任务完成（`WorkGeneration`）仅唤醒待领任务而不触发冗余控制查表。Coordinator 扫库采用 **`50ms → 1000ms`** 指数退避，且 `TryFinalizeRunAsync` 先执行无锁 `SELECT EXISTS` 预判避免对执行中 Run 加 `FOR UPDATE` 锁。
- **配额等待与单租户公平 Claim**：PG/SQLite 令牌桶返回全部不足桶的最长等待时间（钳位 `[5ms, 3600s]`）；`ClusterResourceGovernor` 按 `_policyChanged` / `_concurrencyChanged` / `_stateChanged` 三套信号隔离唤醒，并以 `(ScopesKey, ConsumeRate)` 共享冷却时间表与 `_policyGeneration` 版本栅栏彻底消灭 `50ms` 重试风暴与共享唤醒风暴。单租户多 Run/Spider 时复用 `ix_runtime_task_ready_run` 与 `CROSS JOIN LATERAL` 按分片级游标 `(Spider, Run)` 同优先级公平穿插（事务提交后按选序推进游标）。
- **轻量遥测与角色显式上报**：默认 `TelemetryReportInterval = 3s`、`ProcessSampleIntervalSeconds = 10s`、`PluginSyncInterval = 5s`、`WorkerStateCheckInterval = 3s`、`PartitionSyncInterval = 5s`。插件版本水位改由 PostgreSQL 端 `COUNT(*)` + `bit_xor(hashtextextended(...))` 计算，资源遥测走零数据库查询的 `GetLocalTelemetrySnapshot()`。节点心跳/遥测显式携带 `hostRole`（`All` / `Api` / `Coordinator` / `Worker`）与 `workerConcurrency`。生产扩容建议初始规划 `--partitions 64`（50+ Host 规模建议 `128–256`），避免固定小分片数导致新增节点空闲。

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

### 3. Playwright 单浏览器多上下文共享架构（`ChromiumPlaywrightBrowserProvider`）

位置：`adapters/Maguire.Transport.Playwright/IPlaywrightBrowserProvider.cs`

- **单 Host 共享 1 个 `IBrowser` 主进程**：`ChromiumPlaywrightBrowserProvider` 在首个浏览器任务到来时懒启动唯一的 `IBrowser` Chromium 进程（`_browser`，由 `_initGate` 并发互斥保护，`BrowserProcessCount` 恒为 `0` 或 `1`），无需为每个爬虫或每次运行启动多个浏览器实例。
- **多任务/多爬虫隔离 `IBrowserContext`**：每个并发任务、租户或会话通过 `browser.NewContextAsync(...)` 创建轻量的隔离上下文（Cookie/LocalStorage/缓存完全隔离，强制 `IgnoreHTTPSErrors = false`、`AcceptDownloads = false`、`ServiceWorkers = Block`、`ChromiumSandbox = true`），并通过 `RouteWebSocketAsync("**/*")` 默认阻断所有 WebSocket 握手。
- **逐上下文出口代理与自动重启**：启动时固定使用 `Proxy = { Server = "per-context" }`，为每个上下文注入独立 `PlaywrightEgressProxy` 鉴权凭据；若浏览器主进程异常断开，`EnsureBrowserAsync` 自动递增 `_crashRestartCount` 并重建唯一主进程。
- **实测观测指标（`GET /v1/resources/snapshot`）**：可实时查看 `totalBrowserProcessCount`、`browserSessions`（`activeSessionCount`、`totalCreatedCount`、`totalCreateFailures`、`totalCloseFailures`）及各节点的 `browserProcessCount` / `browserActiveSessions` / `browserCrashRestartCount`。
  - **本机 macOS 实测**：`--playwright-executable` 指向 `chromium-1254` 的 `Google Chrome for Testing`，`worker-local-01`（跨 `browser-snapshot` 与 `browser-dynamic-probe` 共创建 8 个隔离上下文，0 失败）与 `worker-local-02` 均维持 `browserProcessCount = 1`。
  - **NucBox Linux 实测**：`--playwright-executable /usr/bin/google-chrome`，`nucbox-01` 并发运行两个 Playwright 爬虫（共创建 3 个隔离上下文，0 失败）同样维持 `browserProcessCount = 1`。
- **多节点路由与子任务跨分片转移一致性（已修复）**：在 `PinnedWorkers` / `Zone` 路由策略下，`PostgresFrontierStore.ClusterSharding.cs` 在 `CommitBatchFencedAsync` 暂存 `outgoingTransfers` 与 `AcceptIncomingTransferAsync` 落库两个阶段均按最新权威 `runtime.run.routing_policy_json` 重映射至合格分片（即使运行中热切换了路由，子任务也不会卡在非目标 Worker 的 `Ready` 队列）。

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

## 八、Schema V13 按 Schema 物理数据集表（`datasets.tbl_*` / `dataset_*`）

在通用 `runtime.result` 之外，Schema V13 新增按业务 Schema 落地的物理数据集表与元数据登记表，兼顾原始无损备份、强溯源、动态演进与直接 SQL/API 分析导出：

1. **登记表与物理表命名**：
   - 元数据登记表：`runtime.dataset_registry`（PostgreSQL）/ `runtime_dataset_registry`（SQLite），按 `(tenant_id, schema_id)` 主键记录 `table_name`、`spider_id`、`display_name`、`columns_json`、`row_count`、`latest_run_id`、`latest_collected_at_utc`。
   - 物理表命名：PostgreSQL 位于独立 `datasets` Schema 下，格式为 `datasets.tbl_<slug>`；SQLite 为 `dataset_<slug>`。若不同 `schema_id` 映射到同名 slug，会自动附加哈希后缀消歧。
2. **固定 9 个溯源列**（所有物理表统一创建）：
   - `result_id`（主键，唯一且单调递增）
   - `tenant_id`（租户隔离标识）
   - `run_id`（所属运行 ID）
   - `task_id`（产出该结果的子任务 ID）
   - `attempt_epoch`（任务尝试纪元号）
   - `exchange_id`（关联的 `runtime.http_exchange` 抓包追踪 ID，可空）
   - `business_key`（业务主键，用于 `latestOnly` 去重与检索，可空）
   - `collected_at_utc`（UTC 采集时间）
   - `raw_payload`（完整无损 JSON 载荷；PG 为 `JSONB`，SQLite 为 `TEXT`）
3. **动态业务列自动演进与并发 DDL 安全**：
   - 写入结果时自动识别新增 JSON 业务字段并执行 `ALTER TABLE` 增列（PG 映射为 `TEXT` 或 `JSONB`）。
   - PostgreSQL 侧在建表与增列事务内先获取 **`pg_advisory_xact_lock(hashtext('maguire.dataset.' || @schema_id))`**，严格串行化跨 Worker/多进程的同 Schema DDL。
4. **一次性幂等回填**：
   - 宿主启动时（`HostWiring.cs`）以及首次访问数据集 REST 端点时（`EnsureBackfilledOnceAsync`），若检测到 `dataset_registry` 为空而 `runtime.result` 存在存量数据，会自动调用 `IDatasetStore.BackfillFromResultsAsync` 幂等回填至对应物理表。
5. **数据库总览与物理存储指标**：
   - `GET /v1/datasets` 返回 `{ database, items }`：
     - `database` 包含 `engine`、`databaseName`、`schemaName`、`serverVersion`、`databaseSizeBytes`、`datasetsTotalSizeBytes`、`tableCount`、`totalRowCount`。
     - 每项 `items` 附带 `packageId`、`columnCount` 及单表 `totalSizeBytes`、`tableSizeBytes`、`indexSizeBytes`（PG 实时采自 `pg_database_size`、`pg_total_relation_size`、`pg_relation_size`、`pg_indexes_size` 与 `information_schema.columns`）。
   - 支持按 `spiderId` / `packageId` 过滤，并通过 `GET /v1/datasets/dictionary` 直接从 PG/SQLite 物理元数据实时导出 Markdown / CSV / JSON 数据字典。

---

## 九、Schema V13 统一全量 HTTP/HTTPS 抓包追踪（`runtime.http_exchange`）

位置：`HttpExchangeCapture.cs`、`PostgresHttpExchangeStore` / `SqliteHttpExchangeStore`、`MaguireClusterGrpcService.WriteHttpExchanges`

1. **单表统一存储（不拆分 Inline/CAS）**：
   - PostgreSQL 使用 `runtime.http_exchange`，SQLite 使用 `runtime_http_exchange`；全部元数据、脱敏请求/响应头、分段耗时与有界报文体统一落于单表，便于按 `run_id`、`task_id`、`status_code`、`worker_id` 索引快速排查。
2. **默认全量采集与运维可控保留**：
   - `HttpTraceOptions` 默认 **`CaptureLevel = HttpTraceCaptureLevel.Full`**（可选 `Off` / `ErrorsOnly` / `MetadataOnly` / `Full`）。
   - **`MaxCapturedBodyBytes = 2 MiB`**（`2 * 1024 * 1024` 字节），超出时置 `request_body_truncated` / `response_body_truncated = true`；二进制响应记录占位标记 `[binary <content-type> <bytes> bytes]`。
   - 默认 **180 天保留期**（写入 `expires_at_utc`），且 **`AutoPurgeEnabled = false`**——由运维按需触发或显式开启清理，避免历史抓包被静默删除。
3. **节点与网络溯源字段**：
   - 每条记录自动采集真实 **`worker_host`**、**`worker_ip`**、目标 **`remote_ip`**、**`partition_id`**、**`hop_index`** 及分段耗时（`admission_wait_ms`、`connect_headers_ms`、`body_read_ms`、`duration_ms`）。
4. **敏感头自动脱敏**：
   - `HttpExchangeSanitizer.RedactHeadersToJson` 复用 `LogRedactor.IsSensitiveKey`，将 `Authorization`、`Proxy-Authorization`、`Cookie`、`Set-Cookie`、`X-Api-Key`、`X-Maguire-Api-Key`、`X-Auth-Token`、`X-Signature`、`X-Sign-V1/V2/V3`、`X-Download-Grant`、`User-Sign` 等敏感头值统一替换为 `[REDACTED]`。
5. **`primary_exchange_id` 溯源绑定与 gRPC 对齐**：
   - `AttemptHttpExchangeScope` 在单次 Attempt 内收集全部抓包，提交前统一刷盘（消除读后竞争），并将最后一条 `exchange_id` 绑定到 `runtime.result.primary_exchange_id` 与物理数据集表 `exchange_id`。
   - 远端纯 Worker 节点通过 gRPC **`WriteHttpExchanges`** 批量上报抓包，并在 `CommitBatch` 携带 `primary_exchange_id`，与直连数据库模式完全一致。

---

## 十、Schema V14 表族速览

PostgreSQL 与 SQLite 均使用 `CurrentSchemaVersion = 14`（定义于 `PostgresDatabaseMigrator.cs` 与 `SqliteDatabaseMigrator.cs`），PostgreSQL 按 5 个 Schema 逻辑分层：

| Schema | 核心表 | 职责 |
|---|---|---|
| `runtime` | `schema_migrations`、`id_allocator`、`run`（V14 增 `routing_policy_json`）、`task`、`attempt`、`result`（V13 增 `spider_id`/`attempt_epoch`/`primary_exchange_id`）、`checkpoint`、`plan`、`plan_occurrence`、`http_validator_cache`、`entity_state`、`entity_history`、`plugin_version`、`invocation`、`control_operation`、`run_event`、`tenant_fairness`、`tenant_secret`、`task_failure_event`、`run_partition_counters`、`plan_ownership`（V12）、**`dataset_registry`（V13）**、**`http_exchange`（V13）** | 运行生命周期与分布式路由策略、任务状态、结果、Cronos 计划、插件版本、AES-GCM 租户密钥、失败历史、事件流、计划属主永久登记、数据集注册表、统一全量 HTTP/HTTPS 抓包 |
| `datasets` | **`tbl_<slug>`（V13 动态建表，SQLite 为 `dataset_<slug>`）** | 按业务 Schema 隔离的物理数据集表（9 个固定溯源列 + 动态业务列） |
| `frontier` | `key_index`、`segment_manifest`、`segment_read_lease`、`segment_retirement`、`block`、`block_override`、`shard_transfer`、`shard_transfer_inbox` | XxHash128 精确去重索引、L3 冷段清单与租约、跨分片迁移箱 |
| `cluster` | `worker`、`partition`、`quota_grant`、`resource_policy`、`rate_bucket`、`fenced_worker`、`rebalance`、`route_manifest`、`placement_reservation` | 节点心跳/遥测、分片租约、九维配额策略与速率桶、HRW 预留、再平衡 |
| `events` | `outbox`、`outbox_target`、`inbox`、`subscription`、`delivery`、`subscription_ownership`（V12） | 事务性 Outbox、订阅与投递记录、双阶段 Inbox、订阅属主永久登记 |
| `assets` | `object`、`reference`、`download_checkpoint` | CAS 物理对象、脱敏逻辑引用、下载断点 |

> **Schema V12–V14 核心增量**：V12 新增 `runtime.plan_ownership` 与 `events.subscription_ownership` 永久属主绑定表（迁移时自动回填，防止删除后被其他租户抢注同名 ID）；V13 新增 `datasets` Schema（`datasets.tbl_*` / `dataset_*`）、`runtime.dataset_registry`、`runtime.http_exchange`（`runtime_http_exchange`）以及 `runtime.result` 的 `spider_id` / `attempt_epoch` / `primary_exchange_id` 溯源列；**V14 新增 `runtime.run.routing_policy_json` 分布式路由策略列，配合有界负载 HRW 自动均衡、gRPC `ListPartitions` 拓扑发现与 `PATCH /v1/runs/{id}/routing` 运行中热迁移待跑任务。**

---

## 十一、参考架构评估（OpenSandbox / Means）三档取舍

针对沙箱/弹性扩展参考仓库（`AIDotNet/OpenSandbox` 与 `AIDotNet/Means`）的联合评估结论如下，指导后续演进而不引入冗余基础设施：

| 档位 | 技术概念 | 结论 |
|---|---|---|
| **立即落地** | 单调控制版本号（Means `ControlRevision` 思路） | 已以 PostgreSQL 端 `bit_xor` 水位与版本缓存落地，替代全表扫描 SHA-256 指纹 |
| **立即落地** | 健康状态与运行活动分离（OpenSandbox 思路） | 控制面将节点健康与活动拆分为 `在线 · 空闲` / `在线 · 执行中` / `失联 · 未知`，角色直接取自 `hostRole` |
| **立即落地** | Filter → Score 节点放置思路 | 复用现有 `PlacementEngine.cs` 的能力、容量、版本、健康过滤及预留表机制，不重复造轮子 |
| **中长期路线图** | 事件驱动差量同步（PG `LISTEN/NOTIFY` + 版本补偿） | 用于进一步降低大规模集群轮询与插件清单全量覆盖开销 |
| **中长期路线图** | 可逆 `Cordoned` 状态 / `Labels & NodeSelector` / 容量加权与 `FaultDomain` | 支撑异构节点（浏览器、出口地域）、平滑摘流与容灾滞后迁移 |
| **中长期路线图** | Playwright `WarmPool` / 容器隔离 / Linux `nftables` 出口隔离 | 面向不可信插件与强多租户出站安全隔离 |
| **中长期路线图** | 任务级执行预算与不可取消插件进程隔离 | 若未来接入第三方/不可信插件忽略 `CancellationToken` 且租约持续续期导致占槽，再引入有界执行超时与子进程强杀；内部受控爬虫暂不引入（按需人工介入即可） |
| **暂不引入** | `SystemPool`、`HLC`、对象存储放置算法、`Hibernate-to-S3`、内置计费系统 | Maguire 已有 PostgreSQL 权威状态 + `Incarnation`/`OwnerEpoch` 栅栏，引入会显著抬高维护成本 |
