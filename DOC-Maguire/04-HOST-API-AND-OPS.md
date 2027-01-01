# 04 — Maguire.Host 参数、API 契约与运维手册

本文档基于 `host/Maguire.Host/`、`src/Maguire.Hosting/Api/`、`src/Maguire.Hosting/Protos/maguire_cluster.proto` 与 `MaguirePrometheusMetricsCollector.cs` 真实源码整理。

---

## 一、CLI 子命令速查

| 命令 | 示例 | 用途 |
|---|---|---|
| `serve`（或直接传 `--*` 参数） | `serve --role all --storage sqlite ...` | 启动 Host（HTTP/gRPC/Coordinator/Worker） |
| `doctor` | `doctor [--storage sqlite\|postgres --connection <cs>]` | 校验运行时、框架版本与数据库 Schema 连通性 |
| `migrate` | `migrate --storage postgres --connection <cs>` | 仅执行数据库幂等迁移至 Schema `V14` |
| `new spider` | `new spider <name> [--output <dir>] [--package-id <id>] [--spider-id <id>] [--version 1.0.0]` | 生成爬虫工程脚手架 |
| `pack` | `pack --project <csproj> [--configuration Release] [--output <dir>]` | 编译并打包 `.spider` 归档，返回 SHA-256 `contentHash` |
| `install` | `install <dir-or-spider> [--activate] [--api <url> --token <tok>]` | 安装（并可选激活）制品包 |
| `list` | `list [--api <url> --token <tok>]` | 列出已注册制品包版本 |
| `activate` / `drain` / `unload` | `drain <id> --version <ver> [--api <url> --token <tok>]` | 制品包生命周期切换 |
| `test` | `test --spider <id> --operation <op> --package <dir-or-spider> [--input <json\|file>] [--allow-loopback <host:port>]` | 本地隔离测试已构建目录或 `.spider` |
| `dev` | `dev --project <csproj> [--once\|--watch] [--spider <id> --operation <op> --input <json>] [--allow-loopback <host:port>]` | 开发态增量编译热重载 |
| `run` | `run --spider <id> [--seal] [--api <url> --token <tok>]` | 创建 Run |
| `status` | `status --run <runId> [--api <url> --token <tok>]` | 查询 Run 进度快照 |
| `pause` / `resume` / `cancel` | `pause --run <runId> [--mode Drain\|HardPause] [--expected-revision <rev>]` | 运行控制指令 |
| `worker drain` | `worker drain --worker <workerId> [--api <url> --token <tok>]` | 安全排空 Worker 节点 |

---

## 二、`serve` 完整启动参数与环境变量表

配置优先级（高 → 低）：**命令行 `--flag` > 扁平环境变量 `MAGUIRE_*` > 层级环境变量 `MAGUIRE__*` > `--config` 指定的 JSON（默认当前目录 `appsettings.json`，支持 `${ENV_VAR}` 占位符）> 内置默认值**。

### 核心与网络

| CLI 参数 | 环境变量 | 配置键（`Maguire:*`） | 默认值 | 说明 |
|---|---|---|---|---|
| `--config` | `MAGUIRE_CONFIG_FILE` | — | `./appsettings.json` | 显式配置文件路径（不存在时启动报错） |
| `--role` | `MAGUIRE_ROLE` | `Role` | `All` | `All` / `Api` / `Coordinator` / `Worker` |
| `--storage` | `MAGUIRE_STORAGE` | `Storage` | `Sqlite` | `Sqlite` / `Postgres` |
| `--connection` | `MAGUIRE_CONNECTION_STRING` | `ConnectionString` | SQLite 临时库；PG **必填** | 数据库连接串 |
| `--partitions` | `MAGUIRE_PARTITIONS` | `PartitionCount` | `1` | 分区数量（必须 `>= 1`） |
| `--packages-root` | `MAGUIRE_PACKAGES_ROOT` | `PackagesRoot` | `<temp>/maguire_packages` | 包安装目录（父级自动建 `assets/`、`segments/`） |
| `--host` | `MAGUIRE_HTTP_HOST` | `HttpHost` | `127.0.0.1` | 监听地址（容器内通常设 `0.0.0.0`） |
| `--port` | `MAGUIRE_HTTP_PORT` | `HttpPort` | `8080` | HTTP/1.1 监听端口 |
| `--grpc-port` | `MAGUIRE_GRPC_PORT` | `GrpcPort` | 不启用 | HTTP/2 gRPC 端口（`Api` / `Coordinator` / `All` 生效） |
| `--worker-id` | `MAGUIRE_WORKER_ID` | `WorkerId` | `worker-<MachineName>` | Worker 标识 |
| `--zone` | `MAGUIRE_WORKER_ZONE` | `WorkerZone` | 无 | 节点所属区域/机房标签（如 `cn-east`、`cn-west`），供 `Zone` 路由策略匹配 |
| `--incarnation` | `MAGUIRE_WORKER_INCARNATION` | `WorkerIncarnation` | 当前 Unix 毫秒 | Worker 启动代次 |
| `--concurrency` | `MAGUIRE_WORKER_CONCURRENCY` | `WorkerConcurrency` | `8` | Worker 执行并发度 |
| `--coordinator-grpc` | `MAGUIRE_COORDINATOR_GRPC_URL` | `CoordinatorGrpcUrl` | 空 | 纯 Worker 节点连接的协调者 gRPC URL（远端采集机只需部署 `Maguire.Host --role Worker`，**无需部署 `Maguire.Platform`**） |
| `--coordinator-token` | `MAGUIRE_COORDINATOR_TOKEN` | `CoordinatorGrpcToken` | 空（回退取 `cluster:write` Key） | Worker 调 Coordinator 的凭证 |
| `--print-ready-json` | — | — | `false` | 就绪后向 stdout 输出单行 JSON |

> **空闲 CPU 自适应退避（默认开启）**：`MaguireServerOptions` 内置 Worker 空闲轮询 `IdlePollInterval = 15ms → MaxIdlePollInterval = 500ms` 指数退避、Coordinator 扫库 `CoordinatorSweepInterval = 50ms → MaxCoordinatorIdleSweepInterval = 1000ms` 退避；新任务 / 追加 / 恢复 / 提交通过 `RunCompletionNotifier` **0ms 即时唤醒**。

### 安全、等待与限流

| CLI 参数 | 环境变量 | 配置键（`Maguire:*`） | 默认值 | 说明 |
|---|---|---|---|---|
| `--api-keys` | `MAGUIRE_API_KEYS` | `Security:ApiKeys` | 空（**fail-closed**） | 格式 `token=tenant[:admin][:scope1,scope2];...` |
| `--secret-master-key` | `MAGUIRE_SECRET_MASTER_KEY` | `SecretMasterKeyBase64` | 空 | 32 字节 Base64 AES-GCM 主密钥 |
| `--require-persistent-master-key` | `MAGUIRE_REQUIRE_PERSISTENT_MASTER_KEY` | `Security:RequirePersistentMasterKey` | PG=`true`，SQLite=`false` | 缺少持久化主密钥时拒绝启动 |
| `--allow-ephemeral-secret-key` | — | — | `false` | 显式关闭持久化主密钥强制校验（仅开发） |
| `--allowed-artifact-root`（可多次） | `MAGUIRE_ALLOWED_ARTIFACT_ROOTS` | `Security:AllowedArtifactRoots` | 空 | `POST /v1/spiders` 允许读取的根目录白名单 |
| `--allow-loopback`（可多次） | — | — | 空 | 允许出站访问的回环地址，如 `127.0.0.1:18089` |
| `--allow-loopback-webhooks` | `MAGUIRE_ALLOW_INSECURE_LOOPBACK_WEBHOOKS` | `AllowInsecureLoopbackWebhooks` | `false` | 放行回调到 loopback 的 Webhook |
| `--default-wait-ms` | `MAGUIRE_DEFAULT_WAIT_TIMEOUT_MS` | `DefaultWaitTimeoutMs` | `5000` | 同步等待超时默认毫秒数 |
| `--max-wait-ms` | `MAGUIRE_MAX_WAIT_TIMEOUT_MS` | `MaxWaitTimeoutMs` | `30000` | 同步等待最大毫秒数 |
| `--max-inline-bytes` | `MAGUIRE_MAX_INLINE_RESULT_BYTES` | `MaxInlineResultBytes` | `262144`（256 KiB） | 响应内联结果字节阈值 |

### 外部适配器与可观测性

| CLI 参数 | 环境变量 | 说明 |
|---|---|---|
| `--object-store` / `--s3-endpoint` / `--s3-region` / `--s3-store-id` / `--s3-provider-kind` / `--s3-access-key` / `--s3-secret-key` / `--s3-force-path-style` | `MAGUIRE_OBJECT_STORE`、`MAGUIRE_S3_ENDPOINT`、`MAGUIRE_S3_REGION`、`MAGUIRE_S3_PROVIDER_KIND`、`MAGUIRE_S3_ACCESS_KEY`、`MAGUIRE_S3_SECRET_KEY` | 对象存储切换（`Local` / `S3`，支持 `AwsS3` / `SeaweedFs` / `MinIoLegacyComparison`） |
| `--redis` / `--redis-prefix` | `MAGUIRE_REDIS_CONNECTION`、`MAGUIRE_REDIS_ENABLED`、`MAGUIRE_REDIS_PREFIX` | 启用 Redis 分布式全局配额权威（默认前缀 `maguire:quota:default`） |
| `--rabbitmq-host` / `--rabbitmq-port` / `--rabbitmq-vhost` / `--rabbitmq-user` / `--rabbitmq-password` / `--rabbitmq-exchange` | `MAGUIRE_RABBITMQ_*` | 启用 RabbitMQ Outbox 投递通道 |
| `--kafka-brokers` / `--kafka-client-id` | `MAGUIRE_KAFKA_BROKERS`、`MAGUIRE_KAFKA_ENABLED` | 启用 Kafka 幂等事件流投递通道 |
| `--enable-hardware-sampling` / `--process-sample-interval-sec` / `--volume-sample-interval-sec` / `--hardware-sample-interval-sec` / `--local-staging-volume-path` | `MAGUIRE_LOG_LEVEL`、`OTEL_EXPORTER_OTLP_ENDPOINT`、`MAGUIRE_HARDWARE_SAMPLING_ENABLED` 等 | Serilog 有界日志（默认 `Warning`、队列 8192）与周期采样 |
| `--http-trace-level` | `MAGUIRE_HTTP_TRACE_LEVEL`（`HttpTrace:CaptureLevel`） | 统一抓包级别：`Full`（默认）/ `MetadataOnly` / `ErrorsOnly` / `Off` |
| `--http-trace-max-body-bytes` | `MAGUIRE_HTTP_TRACE_MAX_BODY_BYTES`（`HttpTrace:MaxCapturedBodyBytes`） | 单侧请求/响应体捕获上限，默认 `2097152`（2 MiB） |
| `--http-trace-retention-days` | `MAGUIRE_HTTP_TRACE_RETENTION_DAYS`（`HttpTrace:RetentionDays`） | 抓包记录保留天数（写入 `expires_at_utc`），默认 `180` 天 |
| `--http-trace-auto-purge` | `MAGUIRE_HTTP_TRACE_AUTO_PURGE`（`HttpTrace:AutoPurgeEnabled`） | 是否开启过期抓包自动清理，默认 `false`（由运维可控清理） |
| `--playwright-executable` | `MAGUIRE_PLAYWRIGHT_EXECUTABLE`（`Playwright:ExecutablePath`） | 显式指定本地 Chrome/Chromium 可执行文件路径（如 macOS `Google Chrome for Testing` 或 Linux `/usr/bin/google-chrome`），避免受限于 `Microsoft.Playwright` 默认期望的 Chromium revision |
| `--enable-js-sandbox` | `MAGUIRE_JS_SANDBOX_ENABLED`（`JsSandbox:Enabled`） | 启用宿主托管的 Node.js 24+ 补环境沙箱（`js.node.v1`），默认关闭 |

---

## 三、认证、Scope 与归属保护（Schema V12 / V13）

### 1. 认证方式与 Fail-Closed 行为
- 所有 `/v1/*` 与 `/metrics` 端点支持两种凭据头：`Authorization: Bearer <token>` 或 `X-Maguire-Api-Key: <token>`，采用恒定时间字节比较（`CryptographicOperations.FixedTimeEquals`）。
- **默认 fail-closed**：未配置 `MAGUIRE_API_KEYS` 时，任何请求（包括 `/metrics`）都会被拒绝返回 `401 Unauthorized`（`application/problem+json`）。`/metrics` 在端点处理器内还设有二次防绕过校验（即使出现 `/metrics/` 等非规范路径也不会放行）。
- **Worker 身份绑定**：在 Scope 中写入 `worker:<workerId>` 可将某把 Token 限制为只能代表指定 Worker 调用 gRPC 控制/数据面 RPC（`CallerPrincipal.CanActAsWorker`）。
- **无需认证的端点**：`/health/live`、`/health/ready`、`/openapi/v1.json`。

### 2. 全部 20 个授权 Scope

源码提取自 `src/Maguire.Hosting/Api/*.cs`（管理员 `admin`/`true` 自动拥有全部权限）：

| 领域 | Scope |
|---|---|
| 制品包 / Spider | `spiders:read`、`spiders:write`、`spiders:invoke` |
| 远程开发会话 | `dev:write` |
| 运行与任务 | `runs:read`、`runs:write` |
| 物理数据集与字典 | `results:read`、`results:write`（Schema V13 数据集端点） |
| 调度计划 | `plans:read`、`plans:write` |
| 资源策略与快照 | `policies:read`、`policies:write`、`resources:read` |
| 集群与节点 | `cluster:read`、`cluster:write` |
| 资产与密钥 | `assets:read`、`secrets:write` |
| 订阅与 Outbox | `subscriptions:read`、`subscriptions:write` |
| 可观测指标 | `metrics:read` |

### 3. Batch 3 / Schema V12 归属表保护与 Fail-Closed
- **计划与订阅永久属主绑定**：`runtime.plan_ownership` 与 `events.subscription_ownership` 永久记录 `plan_id` / `subscription_id` 的创建租户。
  - 访问 `GET /v1/plans/{id}/executions` 或 `GET /v1/subscriptions/{id}/deliveries` 时，系统同时核对归属表与实体表：若记录缺失、属主不一致或不属于当前调用租户，一律 **fail-closed** 返回 `403` 或 `404`。
  - 即使原租户删除了计划或订阅，其它租户也无法抢注同名 ID 来继承或窥探历史记录。
- **Outbox 死信重放属主保护**：`POST /v1/outbox/{eventId}/replay` 校验 `ev.TenantId`（为空则回溯关联 `Run.TenantId`）；对于**无归属（unattributed）事件，非管理员直接 `403` 拒绝**。
- **开发会话租户隔离**：`/v1/dev/sessions/*` 强制校验 `session.OwnerTenantId`，禁止跨租户部署或调用。

---

## 四、控制面 REST 接口速查表

所有业务接口位于 `/v1` 前缀下，错误统一返回 RFC 7807 `application/problem+json`（带 `traceId` 扩展字段）：

| 分组 | 方法与路径 | 说明 |
|---|---|---|
| **基础与探测** | `GET /health/live` · `GET /health/ready` · `GET /openapi/v1.json` · `GET /metrics` · `GET /v1/capabilities` | 存活/就绪探针、OpenAPI 文档、Prometheus 指标、能力发现（`schemaVersion: 14`，`features` 含 `"http-trace"`、`"datasets"`、`"cluster-rebalance"`、`"run-routing"`） |
| **Spider 与制品包** | `POST /v1/spiders` · `GET /v1/spiders` · `GET /v1/spiders/{id}/operations` · `POST /v1/packages/uploads` · `GET /v1/spiders/{packageId}/versions/{version}/docs` · `GET /v1/spiders/{packageId}/versions/{version}/docs/file?path=...` | 本地路径安装、列表、查 Operation 契约、流式上传 `.spider`、包内 `docs/` 清单与安全文件读取（支持 Markdown + PNG/JPG/WebP/GIF，禁 `.svg`） |
| **生命周期** | `POST /v1/spiders/{id}/versions/{version}/{activate\|drain\|unload}` · `GET /v1/operations/{id}` | 激活/排空/卸载（支持幂等键 `Idempotency-Key`）及异步控制操作查询 |
| **Operation 调用** | `POST /v1/spiders/{id}/operations/{operation}/invoke` · `GET /v1/invocations/{id}` | 同步等待或异步 202 调用单个 Operation 与状态查询 |
| **运行管理** | `POST /v1/runs` · `GET /v1/runs` · `GET /v1/runs/summary` · `GET /v1/runs/{id}` · `GET /v1/runs/{id}/progress` | 创建、游标分页列表、汇总统计、详情、进度快照 |
| **运行控制与结果** | `POST /v1/runs/{id}/tasks` · `POST /v1/runs/{id}/{pause\|resume\|cancel}` · `PATCH /v1/runs/{id}/routing` · `GET /v1/runs/{id}/tasks` · `GET /v1/runs/{id}/results` · `GET /v1/runs/{id}/events` | 追加任务（可封口）、暂停/恢复/取消（支持期望 revision）、**运行中热调整分布式节点路由并迁移待跑任务（V14）**、任务/结果列表、SSE 事件流 |
| **运行关联视角** | `GET /v1/runs/{id}/workers` · `GET /v1/runs/{id}/assets` · `GET /v1/runs/{id}/assets/{referenceId}/content` · `GET /v1/runs/{id}/wait-age-histogram` · `GET /v1/runs/{id}/outputs/summary` | 参与节点、脱敏资产列表与流式读取、等待年龄直方图、产出体积汇总 |
| **HTTP/HTTPS 抓包追踪（V13，`runs:read`）** | `GET /v1/runs/{runId}/requests` · `GET /v1/tasks/{taskId}/requests` · `GET /v1/requests/{exchangeId}` | 查询运行级抓包列表（支持 `statusClass`/`statusCode`/`method`/`workerId`/`taskId`/`q`/`limit`/`offset`）、单任务全部重试/跳转请求明细、单次抓包完整头与报文体 |
| **物理数据集与数据字典（V13，`results:read`）** | `GET /v1/datasets?spiderId=...&packageId=...` · `GET /v1/datasets/{schemaId}/records?runId=...&latestOnly=...&q=...&limit=...&offset=...` · `GET /v1/datasets/{schemaId}/export?format=csv\|jsonl` · `GET /v1/datasets/dictionary?spiderId=...&packageId=...&schemaId=...&format=markdown\|csv\|json` | 返回 `{ database, items }`（含数据库/数据集/单表/索引大小、`packageId`、`columnCount`）、物理表记录查询（默认 `latestOnly=true`）、流式 CSV/JSONL 导出、直接读取 PG/SQLite 物理元数据实时导出数据字典 |
| **故障与重放** | `GET /v1/failures` · `GET /v1/tasks/{id}/attempts` · `POST /v1/tasks/{id}/replay` | `current`/`history` 故障目录、单任务尝试与阶段耗时、死信重放 |
| **调度计划** | `POST /v1/plans` · `GET /v1/plans` · `GET /v1/plans/{id}` · `PATCH /v1/plans/{id}` · `DELETE /v1/plans/{id}` · `POST /v1/plans/{id}/trigger` · `GET /v1/plans/{id}/executions` | Cronos / Interval / OneShot 计划管理、手动触发与触发审计历史 |
| **集群与资源** | `GET /v1/workers` · `POST /v1/workers/{id}/drain` · `GET /v1/workers/{id}/activity` · `GET /v1/partitions` · `POST /v1/cluster/rebalance` · `GET /v1/cluster/plugins/matrix` · `GET /v1/cluster/wait-age-histogram` · `GET /v1/outputs/summary` | Worker 列表（含 `zone`）/排空/活动、分区归属、**手动触发有界 HRW 分片重均衡（V14）**、节点×制品矩阵、全集群直方图与汇总 |
| **资源策略** | `GET /v1/resources/snapshot` · `GET /v1/resource-policies/{scope}/{id}` · `PATCH /v1/resource-policies/{scope}/{id}` | 实时五阶段/浏览器/等待者快照、九维非叠加策略读写 |
| **订阅与 Outbox** | `GET\|POST /v1/subscriptions` · `PATCH\|DELETE /v1/subscriptions/{id}` · `GET /v1/subscriptions/{id}/deliveries` · `GET /v1/outbox` · `POST /v1/outbox/{eventId}/replay` | 事件订阅 CRUD、投递记录、Outbox 查询与单条死信重放 |
| **租户密钥库** | `PUT /v1/secrets/{secretRef}` | AES-GCM 加密写入租户密钥（只写不回显） |
| **远程开发会话** | `POST\|GET /v1/dev/sessions` · `GET\|DELETE /v1/dev/sessions/{id}` · `POST /v1/dev/sessions/{id}/{packages\|deploy\|invoke}` | 隔离开发会话（不影响生产分区与默认路由） |

---

## 五、gRPC `MaguireClusterControl` 接口速查

定义文件：`src/Maguire.Hosting/Protos/maguire_cluster.proto`（需 `--grpc-port` 且使用 HTTP/2）：

| RPC | 方向 | 职责 |
|---|---|---|
| `RegisterWorker` | Worker → Coord | 注册节点身份、代次与已加载插件版本 |
| `Heartbeat` | Worker → Coord | 心跳续活与遥测序号上报 |
| `ReportWorkerTelemetry` | Worker → Coord | 上报节点活动/浏览器/下载/缓冲区/cgroup 内存 JSON 遥测（≤ 1 MiB） |
| `AcquirePartition` / `RenewPartition` / `ListPartitions` | Worker → Coord | 获取与续约分片租约及 `OwnerEpoch`；`ListPartitions` 供远端 Worker 自动发现集群分片数并即时响应 HRW 重均衡 |
| `GetCapabilities` | 任意 → Host | 发现协议版本与能力集合 |
| `WatchRun` | 客户端 → Host（服务端流） | 按 `after_event_seq` 流式订阅运行事件 |
| `PullTasks` / `RenewLeases` / `ReleaseTask` / `CommitBatch` | Worker → Coord | 远端 gRPC 数据面拉取任务（强制分区栅栏）、批量续租、释放/失败与原子提交（支持携带 `primary_exchange_id`） |
| `WriteHttpExchanges` | Worker → Coord | 远端 gRPC 批量上报 HTTP/HTTPS 全量抓包记录至 `runtime.http_exchange`（与直连模式对齐） |

---

## 六、SSE 事件流与断点续传

端点：`GET /v1/runs/{id}/events`（`Content-Type: text/event-stream; charset=utf-8`）

1. **断点续传**：请求头传 `Last-Event-ID: <seq>` 或查询参数 `?lastEventId=<seq>`。若游标为空/0，首帧 `event: snapshot` 不带 `id:`，避免客户端误将合成的 `0` 记为真实序号。
2. **窗口过旧保护**：如果请求的 `lastEventId` 早于服务器保留的最早事件序号，服务端会先发 `event: resync_required`（原因 `last_event_id_behind_retained_window` 与 `earliestRetainedSeq`），再发送最新 `event: snapshot`，提示前端全量刷新。
3. **一次性快照模式**：传 `?once=true` 可在发送当前快照后立即结束（方便测试与轮询回退）。

---

## 七、Prometheus `_bucket` 指标

端点：`GET /metrics`（需要管理员或 `metrics:read` Scope，严格限制低基数标签 `stage`、`outcome`、`wait_reason`、`role`、`pool`、`source_class`）：

| 指标名 | 类型 | 说明 |
|---|---|---|
| `maguire_executions_started_total` | `counter` | 启动的执行阶段总数 |
| `maguire_executions_completed_total` | `counter` | 完成的执行阶段总数 |
| `maguire_observer_errors_total` | `counter` | 被隔离吞掉的观测器错误总数 |
| `maguire_executions_duration_ms` | `histogram`（`_bucket` / `_sum` / `_count`） | 执行阶段耗时直方图（ms） |
| `maguire_admission_wait_ms` | `histogram`（`_bucket` / `_sum` / `_count`） | 资源准入等待耗时直方图（ms） |

直方图固定分桶边界（ms）：`1, 5, 10, 25, 50, 100, 250, 500, 1000, 2500, 5000, 10000, 30000, 60000, +Inf`。

---

## 八、常见故障排查清单

| 现象 | 排查步骤与解决方法 |
|---|---|
| 所有 `/v1/*` 和 `/metrics` 返回 `401` | 检查是否设置了 `MAGUIRE_API_KEYS` 或 `--api-keys`；检查请求头是否为 `Bearer <token>` 或 `X-Maguire-Api-Key: <token>` 且无多余换行/空格。 |
| PG 模式启动即崩溃，提示缺少持久化主密钥 | 设置 32 字节 Base64 `MAGUIRE_SECRET_MASTER_KEY`（`openssl rand -base64 32`）；仅临时测试可传 `--allow-ephemeral-secret-key`。 |
| `/health/ready` 返回 `503` | 核对 PG 连接串、库权限与网络连通性；先运行 `maguire doctor --storage postgres --connection "..."` 验证数据库与 Schema `V14`。 |
| `POST /v1/spiders` 返回 `400 Symlink Source Path Rejected` | 传入的 `.spider` 或目录是软链，或不在 `MAGUIRE_ALLOWED_ARTIFACT_ROOTS` 允许根目录下；改用真实路径或加入白名单。 |
| 爬虫请求公网域名报 SSRF / 拒绝 IP | 检查是否开启了 Clash/Surge Fake-IP TUN（`198.18.0.0/15`）。开发态用 `samples/demo-relay.py` + `--allow-loopback 127.0.0.1:18089`。 |
| 插件卸载后变为 `UnloadFailed` | 查看泄漏诊断原因；排查爬虫是否把类型/委托写入了静态集合、是否未释放后台线程或 `HttpResponse`。 |
| `CommitBatch` 出现大量 `fenced_task_ids` | 常见于 Worker GC 暂停或网络抖动导致分区租约过期被其他节点接管；检查 cgroup 内存与 GC 指标、调低并发或扩容节点。 |
| 某租户查不到/重放不了 `Plan` 或 `Outbox` | 核对 `runtime.plan_ownership` / `events.subscription_ownership`；无归属事件只有 `admin` 可重放，这是 Batch 3 的预期 fail-closed 保护。 |
| `GET /v1/packages/uploads` 或上传返回 `404` | 检查服务端 `MaguireServerOptions.EnablePackageUploads` 是否开启，以及请求是否携带 `spiders:write` Scope。 |
| `Playwright Chromium binary is not installed` / `transport.playwright.v1` 不可用 | 只需安装 Chrome/Chromium（无需 Firefox/WebKit）；可传入 `--playwright-executable`（或 `MAGUIRE_PLAYWRIGHT_EXECUTABLE`）复用已有的 `Google Chrome for Testing` 或 `/usr/bin/google-chrome`，并用 `GET /v1/capabilities` 验证 `playwright.available: true`。 |
| `POST /v1/runs/{id}/tasks` 返回 `400`（`Invalid Task Specification`） | 确认请求体符合 `SubmitRunTasksHttpRequest` 契约：`{ "tasks": [...], "seal": true }`；当 `tasks` 缺失或空数组且 `seal: false` 时返回 RFC 7807 `400`（已修复早先的 `500 NullReferenceException`）。 |
