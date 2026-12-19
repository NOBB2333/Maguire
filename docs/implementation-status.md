# 实施状态

Maguire（马奎尔）按总体 WP00–WP11（`TECHNICAL-SPEC.md` §16）、能力范围 F01–F09（§1.2）、详细设计 D01–D11（`10-IMPLEMENTATION-AND-ACCEPTANCE.md`）及验收门禁 R01–R18 / P01–P18 / W01–W18（§15.4–15.9）逐项如实记录。

> **双栏如实台账口径（ADR-0008 / ADR-0017 审查校准）**：
> 为杜绝将“本机单机/局部切片通过”上推为“规定目标集群/长跑全量通过”，所有条目统一区分：
> 1. **本机功能与多进程集成实测**（已覆盖 macOS arm64 + 本地 PG 16.14 与 Windows x64 `.NET 11.0.101` + Docker 真实 `postgres:16-alpine` / `redis:7.4-alpine` / `rabbitmq:4.0-alpine` / `apache/kafka:3.9.0` + SQLite WAL + 真实 Kestrel 模拟源 + `Maguire.Host` 多进程）
> 2. **规定目标集群 / 全量门禁状态**（`TECHNICAL-SPEC.md` §15.2–15.9 定义的 H2/H3/H4/H5 裸机多机集群、10GbE 存储带宽、8h/72h 长跑、同步备库 HA、Playwright 真实 Chromium 浏览器二进制与云端 SSH DevWorker）。
> 状态值严格限定为 `{PASS, FAIL, NOT_RUN, BLOCKED}`。

## 1. WP00–WP11 总览

| 工作包 | 本机功能与多进程集成实测 | 规定目标集群/全量门禁状态 | 证据与未测边界说明 |
|---|---|---|---|
| WP00 | **PASS** | **PASS**（结构/锁定） | `./scripts/verify-all.sh`：严格 30 Framework + 6 Platform `.csproj`、`--locked-mode` 还原、冷 `maguire.*` 缓存 + 跨目录零 `.git` 字节一致 `.nupkg`、`Release` 编译 `0 warnings / 0 errors`、`SolutionArchitectureTests`、0 漏洞包（远程 GitHub Actions CI 为 `NOT_RUN`）。 |
| WP01 | **PASS** | **PASS** | `Abstractions` / `Sdk` / `Generators` 契约、状态机、`[Spider]` 源生成与 `MAG0001`–`MAG0004` 编译诊断全数通过。 |
| WP02 | **PASS** | **PASS**（单库双引擎） | 真实 SQLite WAL 与 PG 16.14 实测通过 100 种子 3 级动态发现、精确去重（含 128-bit 碰撞链）、租约到期与失租 `RetryPolicy.None` / 时钟基准 / 封口统一准入（`Q03`/`Q06`/`Q07`/`ADR-0009`）、原子父子提交与暂停屏障（`R01–R04, R10`）。 |
| WP03 | **PASS** | **NOT_RUN** | 本机实测通过层级 DRR、4 级时间轮、`CronTriggerEngine` 4 协调器零重复触发、`D08` 4-Worker PG16 + `16→6` 排空、`ClusterResourceGovernor` 锁内预留首份额度与 Redis Lua 累计差额结算对齐（`ADR-0009`）；目标集群 `D08` 1000→500 参量、`P14` W05/W06 全量 JSON P99 与 `P17` W11 100k 计划 + 1M 延迟任务为 `NOT_RUN`。 |
| WP04 | **PASS** | **PASS** | 固定 `RequestExecutor`、准入后业务签名（`D04`）、JSON/HTML/XML/CSV 金样本、`BoundedByteBudgetSink` 与 `D11` 观测硬门禁全数通过（`P10`/`P15` 目标硬件挑战单列于 WP10/P10/P15）。 |
| WP05 | **PASS** | **NOT_RUN** | 本机实测通过 `AssetEngine`（Range/If-Range/ETag/CAS 先落盘后记断点）、`LocalObjectStore`、`S3ObjectStore` 契约、`Downloader`/`Playwright` 计量与端到端资产同事务提交（`Q05`）；**8h 大文件混跑**、外部 S3/SeaweedFS 集群及 `P13` 2.5/10GbE 带宽为 `NOT_RUN`。 |
| WP06 | **PASS** | **NOT_RUN** | 本机实测通过 L3 `MGL3` 不可变段、4 种布局 10k 规模 100% 等价、`BinaryFuse16` (`P08`) 与 `R11`/`R16`–`R18` 故障恢复；百万/亿级 `W13`/`W14` 目标集群容量为 `NOT_RUN`。 |
| WP07 | **PASS** | **NOT_RUN**（百万规模） | 本机实测通过 4 层增量（`P16` 50 商品切片）、PG16 + Kestrel HMAC Webhook `Outbox`/`Inbox`（含两阶段 `Processing` 租约与 `ProcessingEpoch` 崩溃恢复）以及 **Windows x64 真实 Docker `redis:7.4-alpine` / `rabbitmq:4.0-alpine` / `apache/kafka:3.9.0` 端到端容器实测**（`ADR-0017`）；`P16` `W08` 百万级规模与多节点外部集群为 `NOT_RUN`。 |
| WP08 | **PASS** | **NOT_RUN** | 本机实测通过 Weighted Rendezvous Hashing (`XxHash3` HRW 零既有分片扰动)、V11 `cluster.placement_reservation` 数据库原子容量预留、双 PG 16 分片库跨片采集、gRPC 调用方 `WorkerId` 绑定/强制分区围栏/跨片 `outgoingTransfers` 透传、3 协调器 + 4 Worker、`Q04` 与 `R15` 8 步迁移故障注入；多机同步副本高可用 `R13` 与多机扩容 `W15`/`W16` 为 `NOT_RUN`。 |
| WP09 | **PASS** | **NOT_RUN** | 本机实测通过 `Maguire.Host` 全角色（PG16 无锁快路径 `MigrateAsync` + `coordinator + worker + api` 多进程）、`LoadFromStream` 零 Windows DLL 锁可卸载 ALC + 精准 STJ 缓存淘汰、`.spider` 目录项炸弹/符号链接/跨进程发布锁防护、REST/SSE（`resync_required`）/OpenAPI/gRPC/`/metrics`（鉴权闭环）、`/v1/resources/snapshot` 跨租户作用域过滤、`AllowedArtifactRoots`、D07 `/v1/dev/sessions/*`、`RequirePersistentMasterKey` 失败闭合与 `D05`/`D06`/`D09`；`D07` 云端 SSH DevWorker 与 `D10` 全量集群为 `NOT_RUN`。 |
| WP10 | **PASS**（H1 子集） | **NOT_RUN** | 已留存 `macos-arm64`（`benchmarks/results/local-macos-arm64/`）及 **Windows x64 统一内核 H1**（`benchmarks/results/h1-win-x64-unified/`，含真实 Docker PG16 `P09`）Release Micro/E2E 基准、`scripts/verify.ps1` 9 门禁、零 `:latest`/非 root 硬化 Compose & K8s 清单与 62/62 故障注入测试；H2/H3/H4/H5 10GbE 集群 `W01–W18`、外部 `DotnetSpider` 基准对照与 72h `W10`/`P18` 长跑为 `NOT_RUN`。 |
| WP11 | **PASS** | **BLOCKED** | 本机实测：独立 `platform/Maguire.Platform.slnx`（严格 6 `.csproj`、零跨方案引用、冷 `maguire.*` 缓存 `--locked-mode` + `MAGUIRE_EXTERNAL_HOST_DLL` 独立目录构建测试 **11/11** 通过）、PG16 `platform.*`/`ecommerce.*` 独立 schema 与旧 `public.*` 事务对账/共存迁移、PG16/SQLite 故障注入单事务原子 Inbox + 单调乱序快照 + `pg_advisory_xact_lock` 新 SKU 并发串行化、严格 Webhook 字段与 RFC 3339 时区时间校验（非 ISO/无时区拒收零增量）、强制 `AuthorizedDataSource` 与 `secretRef` 全入口（Run/SubmitTasks/Plan）一致性绑定、零明文任务/计划凭据扫描（`inputBytes` 全量解码 + 正对照）及共享 `--secret-master-key` 跨进程与重启解密、Host 2.7s 断线补投对账及 Vue 3 / `vxe-table` 构建全过；**待裁决/未跑边界（`BLOCKED`/`NOT_RUN`）**：独立 Git 仓库物理拆分与 Vben Admin 壳框架集成待所有者裁决（`ADR-0008`），浏览器交互 UI E2E 为 `NOT_RUN`。 |

## 2. F01–F09 能力范围验收矩阵

| ID | 能力范围 | 本机实测 | 目标全量门禁 | 证据与边界说明 |
|---|---|---|---|---|
| F01 | 动态请求、游标/依赖/汇聚、上下文、重试、结果与资产 | **PASS** | **PASS** | `D03` 3 级动态发现 + 未 seal 不自动完成、`R04` 原子提交、`Q05` `InlineAsset`/`RemoteAsset` 同事务入库、`Maguire.Samples` 与 `WP11` 3 页动态电商 Spider 全过。 |
| F02 | 单机与分布式运行、多 Spider/Run、暂停恢复、失败重放 | **PASS** | **NOT_RUN** | 本机 PG16 `--role all` 与 3 进程拆分角色、`pause`/`resume`、210 Run 零饥饿屏障、`replay` 与 `worker drain` 全过；多物理机 H2/H3 部署未在集群环境运行（`NOT_RUN`）。 |
| F03 | 三级 Frontier、精确去重、版本化段、动态入队 | **PASS** | **NOT_RUN** | L1/L2/L3 完整实现并经 10k–100k 实测通过；100M/1B 极端规模 `W07` 未在 H3/H4 运行（`NOT_RUN`）。 |
| F04 | 资源感知、公平调度、全局配额、分片与故障转移 | **PASS** | **NOT_RUN** | `WP03` (`P02`/`P14`/`P17` + `D08`) 与双 PG `R15` 全过；多物理机扩容 `W15`/`W16` 与 `D08` 1000→500 为 `NOT_RUN`。 |
| F05 | 流式下载、内容校验、Range/无 Range 路径、CAS | **PASS** | **NOT_RUN** | `WP05` (`R09`/`A04`/`A12`) 实测通过；8h 混跑与 `P13` 2.5/10GbE 带宽未在目标硬件运行（`NOT_RUN`）。 |
| F06 | 外部 Open API、SSE 实时事件、计划、任务与节点管理、gRPC | **PASS** | **PASS** | `D09ExternalApiIntegrationTests` 与 `WP11` 外部独立进程通过 HTTP/SSE/gRPC/CLI 完整闭环，无内部 DB 绕过。 |
| F07 | Benchmark、基线、故障测试、性能与资源预算 | **PASS** | **NOT_RUN** | 本机 Micro + EndToEnd + 30/30 故障测试 + `P15` 字节预算可执行并留证；外部 `DotnetSpider` 基准与 H2/H3 集群压测为 `NOT_RUN`。 |
| F08 | .NET 11-only、强类型 SDK、零反射源生成、局部可测热点优化 | **PASS** | **PASS** | 全局 `net11.0` + C# `15.0`、`MaguireRegistrationGenerator` 静态派发（含 NuGet 包内 analyzer 验证）、`ShardedExactKeyIndex` (`0 B/op`)、`DenseOrdinalBitmap` (`<= 16 MiB`)。 |
| F09 | 独立 Platform 业务平台案例验收 | **PASS** | **BLOCKED** | 本地 `Maguire.Platform.slnx` (6 工程 + Vue 3 / `vxe-table`) 独立构建并通过 PG16 `platform.*`/`ecommerce.*`、原子 Inbox 故障注入、授权与 `Maguire.Host` 断开补投全链路；独立 Git 仓库物理拆分与 Vben Admin 壳集成待所有者裁决（`ADR-0008`，故全量门禁标 `BLOCKED`），浏览器端到端交互 UI 为 `NOT_RUN`。 |

## 3. D01–D11 设计原型验收矩阵

| ID | 本机实测 | 目标全量门禁 | 证据与说明 |
|---|---|---|---|
| D01 | **PASS** | **PASS** | `SourceGeneratorContractTests` (7/7)、`OwnershipAndEffectsContractTests`、`Maguire.Samples` 及 `Maguire.Platform.Solutions.Ecommerce` NuGet analyzer 编译运行通过。 |
| D02 | **PASS** | **PASS** | `D02DownloaderIntegrationTests` 对 Kestrel 实测流式单所有权、取消归还预算、跨租户 Cookie 隔离与逐跳重定向安全。 |
| D03 | **PASS** | **PASS** | `FrontierPersistenceIntegrationTests` 在 SQLite WAL & PG 16 实测 100 种子 3 级发现 + 0 HTTP 离线任务与 210 条金样本等价。 |
| D04 | **PASS** | **PASS** | `D04ChainedSpiderIntegrationTests` 与 `WP11` `EcommerceCatalogSpider` 实测准入后 HMAC 重签、非幂等 POST 不重试及恶意 origin 拦截。 |
| D05 | **PASS** | **PASS** | `D05SpiderPackageTests` 与 `WP11` `Maguire.Host pack` 实测 `.spider` 打包/安装校验，拒绝 zip-slip/bomb/伪造 manifest。 |
| D06 | **PASS** | **PASS** | `D06PluginUnloadAndDrainTests` 实测 100 冲突插件隔离卸载、1,000 次 load/execute/unload 零泄漏（`-2955.5 KiB`）与优雅排空 `R07`。 |
| D07 | **PASS**（本地） | **NOT_RUN** | 本地 `SpiderDevHost` F5 脱敏追踪、20 轮 watch-reload (`P50=329.4ms / P95=552.2ms`)、`maguire test/dev` 通过；云端专用 DevWorker 远程 SSH IDE 断点调试为 `NOT_RUN`。 |
| D08 | **PASS** | **NOT_RUN** | `D08ClusterQuotaIntegrationTests` 4 Worker + PG 16 实测跨租户限额、16→6 降额排空与失联冻结；目标 1000→500 集群参量未测（`NOT_RUN`）。 |
| D09 | **PASS** | **PASS** | `D09ExternalApiIntegrationTests` 实测无 Platform 单进程与 3 进程 PG16 `Maguire.Host`：Python 外部闭环、REST/gRPC fail-closed、动态插件水印同步、计划触发与 CLI 全过。 |
| D10 | **PASS**（架构/局部） | **NOT_RUN** | 30+6 工程 DAG 约束、R01–R12 / R14–R18 及本地套全过；外部 `DotnetSpider` 对照（`W18`）、8h/72h 长跑、H2/H3/H4 集群、`D07` 云端 SSH 与 `R13` 同步备库切换均 `NOT_RUN`。 |
| D11 | **PASS** | **PASS** | `D11ClusterPluginObservabilityTests` 硬门禁（身份不串、提交后 `OnCompleted`、异常隔离、`BoundedSerilogSink` 守恒 `dropped=0`、ALC 无强引用泄漏）全过；`macos-arm64` P10/D11 对照数据另见 WP10 记录。 |

## 4. R01–R18 可靠性与一致性验收矩阵

| ID | 本机实测 | 目标全量门禁 | 实测证据 / 未测原因 |
|---|---|---|---|
| R01 | **PASS** | **PASS** | `FrontierPersistenceIntegrationTests`：SQLite WAL & PG 16 重启后已确认任务/结果/待领任务 0 丢失；L3 manifest+段 SHA-256 校验通过。 |
| R02 | **PASS** | **PASS** | `D03`/`D04`/`D11`/`D09` (`Q02` 8 线程并发幂等屏障)：100% 金样本一致、重复副作用 = 0、失败/取消/重试全程可追踪。 |
| R03 | **PASS** | **PASS** | `FrontierFaultInjectionTests`：过期 `AttemptEpoch` 及租约过期未清扫窗口（`Q03`）续租与提交在 SQLite WAL & PG 16 均 100% 拒绝。 |
| R04 | **PASS** | **PASS** | `FrontierFaultInjectionTests` 与 `Q04`：事务提交前注入故障或错 epoch 提交，result/child task/asset/outbox/跨片转移全部回滚为 0。 |
| R05 | **PASS** | **PASS** | `FrontierPersistenceIntegrationTests` & `D09`：`RequestPauseAsync` < 200ms 持久化，barrier 后 `ClaimAsync` 返回 0，210 Run 零饥饿完成暂停屏障。 |
| R06 | **PASS** | **PASS** | `FrontierFaultInjectionTests`：租约到期恢复推进 epoch 后旧 worker 提交全部被拒绝。 |
| R07 | **PASS** | **PASS** | `D06PluginUnloadAndDrainTests` & `Q07` 三进程拆分部署：`Draining` 允许必要派生、未 `Active` 拒绝新 Run/Invoke、`Frozen` 阻断 claim。 |
| R08 | **PASS** | **NOT_RUN**（多机集群） | PG 16 + Kestrel HMAC Webhook（两阶段 `Inbox` 租约与 `ProcessingEpoch` 崩溃恢复 + DLQ 重放 + SSRF 阻断）以及 **Windows x64 真实 Docker `rabbitmq:4.0-alpine` / `apache/kafka:3.9.0` 端到端联调**均实测 `PASS`（`ADR-0017`）；多物理机高可用集群与 72h 长跑为 `NOT_RUN`。 |
| R09 | **PASS** | **PASS** | `AssetEngineRangeIntegrationTests` & `AssetDeliveryEndToEndAndFaultTests`：先 `FlushToDisk` 后记断点、`200` 拒拼、`ETag` 变更重下、CAS 同事务入库。 |
| R10 | **PASS** | **PASS** | `FrontierFaultInjectionTests`：24 并发提交 + 128-bit 合成碰撞在 SQLite WAL & PG 16 均 100% 精确去重。 |
| R11 | **PASS** | **PASS** | `L3BlockFaultAndConcurrencyTests`：半封存段、PG 提交前崩溃孤儿段与压缩切代恢复 0 虚增/0 不可达段。 |
| R12 | **PASS** | **NOT_RUN** | `EndpointSecurityTests`、`D02`、`D08`、`D09`、`LogRedactor` 脱敏回归、`WP11`（REST/gRPC fail-closed、跨租户 Run/Plan/Task/DataSource 403/404、AllowedDomains 约束、AES-GCM 密钥保护、SSRF 与 zip-bomb/zip-slip 防护）本地实测通过；浏览器交互与云端外部环境未跑（`NOT_RUN`）。 |
| R13 | **NOT_RUN** | **NOT_RUN** | 需多节点 PostgreSQL 同步副本高可用集群验证 RPO=0 / RTO<=120s，本机单机环境无同步备库。 |
| R14 | **PASS** | **PASS** | `D09ExternalApiIntegrationTests` & `WP11`：unsealed Run 拒报虚假百分比，SSE `/v1/runs/{id}/events` 支持 `snapshot` + `Last-Event-ID` 断点续传。 |
| R15 | **PASS** | **PASS** | `ClusterEpochRebalanceFaultTests`：PG 16 优雅/强制转移共 8 个崩溃检查点 0 双有效 owner、0 陈旧提交。 |
| R16 | **PASS** | **PASS** | `L3BlockFaultAndConcurrencyTests`：段/pack/object 原子 manifest 切换 + checksum 一致 + 活跃租约排空后延迟回收。 |
| R17 | **PASS** | **PASS** | `IdentifierAndSlotTests` & `FrontierStructuresTests`：`SlotPool` / `TimerHandle` ABA 代次防护拒绝旧句柄写入与释放。 |
| R18 | **PASS** | **PASS** | `L3BlockFaultAndConcurrencyTests`：4 并发块展开与随机 cancel/override 一致，故障恢复零重复零遗漏。 |

## 5. P01–P18 性能与容量验收矩阵

| ID | 本机子集实测 | 规定目标硬件全量门禁 | 本机实测值 / 目标门槛与未测说明 |
|---|---|---|---|
| P01 | **PASS** | **PASS** | Release `EndToEnd` (`macos-arm64`)：`SingleOwnerRingReadyQueue` 1P/1C 中位数 **`4,008,442 items/s`**，`BoundedChannelReadyQueue` MPMC 4x4 中位数 **`1,748,024 items/s`**（≥ 1M/s 挑战）；`Micro` 单线程 `10,829,934` / `8,623,617 ops/s`。 |
| P02 | **PASS** | **PASS** | Release `WP03` 100 活跃源 DRR+credits：**`1,046,051 admissions/s`**，`p99 = 0.50 us`（门槛 ≥ 100k/s，p99 ≤ 1ms）。 |
| P03 | **NOT_RUN** | **NOT_RUN** | 1M/10M/100M 逐条 PG 任务 + 1B 逻辑块容量需专用 H2/H3 Linux 集群验证。 |
| P04 | **NOT_RUN** | **NOT_RUN** | backlog 1M→100M Worker RSS 增幅 ≤ 20% 需 W07 极端规模实测。 |
| P05 | **PASS** | **PASS** | `Unsafe.SizeOf<TaskDescriptor>() == 40` 字节（门槛 ≤ 48B，无托管引用字段）。 |
| P06 | **PASS** | **PASS** | `DenseOrdinalBitmap` 1 亿 ordinal 实际分配 **`12,500,000` 字节**（`11.92 MiB <= 16 MiB`；仅限段内稠密 ordinal，不替代任意键去重）。 |
| P07 | **PASS** | **PASS** | Release `EndToEnd` 预置 1M 键 `ShardedExactKeyIndex` 查询分配 **`0.00 B/op`**，中位数 **`24,584,038 lookups/s`**；`Micro` 10k 键 `161.78 ns/op` vs `ConcurrentDictionary` `272.31 ns/op`。 |
| P08 | **PASS** | **PASS** | 100k 键 `BinaryFuse16SegmentFilter`：`falseNegatives = 0`，FP ≤ 0.15%，`Micro` 查询 `68.53 ns/op` (`14,592,283 ops/s`, `0 B/op`)。 |
| P09 | **NOT_RUN** | **NOT_RUN** | H3 独立 PG ≥ 10,000 rows/s 挑战未在 H3 运行；本机 macOS PG16 单机参考：`batch=64` 中位 `1,699 rows/s`、`batch=256` 中位 `1,899 rows/s`。 |
| P10 | **NOT_RUN** | **NOT_RUN** | H2 Linux 裸机 ≥ 90% 原生挑战未在 H2 运行；本机 `macos-arm64-loopback` 参考：`Native_HttpClient` `61,514.8 res/s` vs `Maguire_ObserverOff` `35,511.8 res/s` vs `Maguire_ObserverOn` `36,124.2 res/s`。 |
| P11 | **NOT_RUN** | **NOT_RUN** | H2+独立 PG 单节点 ≥ 1,000 Task/s 业务吞吐需 H2/W01 独立节点跑测。 |
| P12 | **NOT_RUN** | **NOT_RUN** | H3 4 节点 ≥ 80% 线性扩容效率需多机集群测试。 |
| P13 | **NOT_RUN** | **NOT_RUN** | 2.5/10GbE 独立存储 ≥ 80% 带宽需专用网络与独立存储节点测试。 |
| P14 | **PASS**（切片） | **NOT_RUN** | `WP03` 4 源等权重偏差 `0.00%`、混合大文件+JSON 前 100 条 JSON 需 102 调度步；`W05`/`W06` 真实混合负载下 JSON P99 ≤ 2x 单类基线尚未在 H2 运行（`NOT_RUN`）。 |
| P15 | **PASS**（切片） | **NOT_RUN** | `D02`/`D11`/`BoundedByteBudgetSink` 实测受管字节预算不超限且取消/异常后准确归还至 0；H2 `W05` 256/512/1024 MiB 全量压力与 RSS/native 对账尚未在 H2 运行（`NOT_RUN`）。 |
| P16 | **PASS**（切片） | **NOT_RUN** | `IncrementalP16IntegrationTests` 50 商品 0%/10%/100% 实测通过；`W08` 百万级增量长跑尚未运行（`NOT_RUN`）。 |
| P17 | **PASS**（切片） | **NOT_RUN** | `WP03` 100k 时间轮 `96.97 ms` + 4 协调器零重复触发通过；`W11` 10 万持久化计划 + 百万近端延迟任务压测尚未运行（`NOT_RUN`）。 |
| P18 | **NOT_RUN** | **NOT_RUN** | 72h 连续运行内存/句柄/连接稳定性测试（需长跑环境）。 |

## 6. W01–W18 标准与扩展工作负载矩阵

| ID | 本机切片验证 | 规定全量门禁状态 | 说明 |
|---|---|---|---|
| W01 | **PASS**（局部切片） | **NOT_RUN** | 100 万小 JSON 独立 H2/H3 负载待 WP10 集群实测；功能与协议已在 `D02`/`D09`/`EndToEnd` 验证。 |
| W02 | **PASS**（局部切片） | **NOT_RUN** | 100 万 HTML 页面解析待 WP10 实测；`Parsing` Micro 基准已测 `HtmlSelectTitleAndPrice` (`37,253 ns/op`, `26,843 ops/s`)。 |
| W03 | **PASS**（局部切片） | **NOT_RUN** | 10 万×500KiB 图片与外部 S3/CAS 带宽测试待 WP10 实测；CAS 与本地 Range 已通过 `WP05`。 |
| W04 | **PASS**（局部切片） | **NOT_RUN** | 1MiB–1GiB 混合 8h 大文件测试待 WP10 实测；1 MiB Range/If-Range/断连测试已通过 `R09`。 |
| W05 | **PASS**（局部切片） | **NOT_RUN** | 全量混合负载与 Playwright 真实网站长跑待 WP10 实测；公平性切片已通过 `P14`。 |
| W06 | **PASS**（局部切片） | **NOT_RUN** | 100/1000 Spider 长期隔离容量待 WP10；100 Spider + 4 Worker 并发已通过 `D11`/`D06`。 |
| W07 | **PASS**（局部切片） | **NOT_RUN** | 100M PG / 1B L3 逻辑块极端规模待 WP10 集群实测；10k–100k L3/filter 已通过 `WP06`。 |
| W08 | **PASS**（局部切片） | **NOT_RUN** | 百万级增量长跑待 WP10；50 商品 0%/10%/100% 增量变更已通过 `P16`。 |
| W09 | **PASS**（局部切片） | **NOT_RUN** | 慢 DB 1/10 / 磁盘满 / MQ 关闭长跑背压待 WP10；单点背压与死信/磁盘上限已通过 `WP05`/`WP07`。 |
| W10 | **NOT_RUN** | **NOT_RUN** | 72h steady + 发版长跑待专用环境。 |
| W11 | **PASS**（局部切片） | **NOT_RUN** | 10 万计划/百万近端重试待 WP10；100k 时间轮 + 20 计划并发触发 + DST 已通过 `WP03`。 |
| W12 | **PASS**（进程故障） | **NOT_RUN** | 真实断电与硬件集群隔离实验待专用实验室；进程级故障注入已通过 `Tests.Fault` (30/30)。 |
| W13 | **PASS**（局部切片） | **NOT_RUN** | 100 万随机 SKU 存储/WAL/压缩率基线待 WP10；10k 4 布局容量已通过 `WP06`。 |
| W14 | **PASS**（局部切片） | **NOT_RUN** | 100 万同模板 SKU 全量规模待 WP10 集群实测；4 种任务布局 10k 规模等价已通过 `L3FourLayoutsEquivalenceTests` 与 `R18`。 |
| W15 | **PASS**（双库切片） | **NOT_RUN** | 4/8/16 Worker 多机异构扩容效率待 WP10；双 PG 4 Worker 跨分片与 `R15` 迁移已通过 `WP08`。 |
| W16 | **PASS**（单机双库 + Docker 切片） | **NOT_RUN**（多机集群） | 多物理机 H2–H5 Redis/MQ/PG 集群灾备为 `NOT_RUN`；本机 PG 故障转移（`WP08`）及 Windows x64 单机 Docker `postgres:16-alpine` / `redis:7.4-alpine` / `rabbitmq:4.0-alpine` / `apache/kafka:3.9.0` 适配器联调已 `PASS`（`ADR-0017`）。 |
| W17 | **NOT_RUN** | **NOT_RUN** | 100 万小对象对比 MinIO/SeaweedFS 待 WP10/多机存储集群实测。 |
| W18 | **PASS**（本地基线子集） | **NOT_RUN** | 完整 `DotnetSpider`/多语言跨机对比为 `NOT_RUN`；本机 `macos-arm64` 及 Windows x64 `h1-win-x64-unified` 4 配置已实测保存于 `e2e-summary.json`。 |
| Docker 外部依赖 | **PASS**（单机 PG16/Redis/RMQ/Kafka） | **NOT_RUN**（多机 H2–H5 + SeaweedFS） | Windows x64 已通过真实 Docker `postgres:16-alpine`、`redis:7.4-alpine`、`rabbitmq:4.0-alpine`、`apache/kafka:3.9.0` 容器端到端实测（`0` 残留容器，`ADR-0017`）；多机 H2–H5 外部集群及 SeaweedFS 大对象压力保持 `NOT_RUN`。 |


## WP00 实测证据

- **ID**: `WP00`
- **需求文档**: `TECHNICAL-SPEC.md` §2.1, §2.2, §2.3, §2.5, §3, §16, §17
- **变更路径**:
  - 根目录：`Maguire.Framework.slnx`, `global.json`, `NuGet.config`, `.editorconfig`, `Directory.Build.props`, `Directory.Build.targets`, `Directory.Packages.props`
  - 30 个 `.csproj` 及对应 `packages.lock.json`（12 `src/*`, 9 `adapters/*`, `host/Maguire.Host`, 4 `tests/*`, 3 `benchmarks/*`, `samples/Maguire.Samples`）
  - 架构门禁测试：`tests/Maguire.Tests.Unit/Architecture/SolutionArchitectureTests.cs`
  - ADR 与证据：`docs/adr/ADR-0001-wp00-sdk-generator-and-package-locks.md`, `docs/evidence/wp00-package-licenses.md`
  - 基线与 CI：`benchmarks/baselines/README.md`, `benchmarks/results/.gitkeep`, `scripts/verify-wp00.sh`, `.github/workflows/ci.yml`
- **运行命令**:
  - `./scripts/verify-wp00.sh`（依次执行 `dotnet restore`, `dotnet restore --locked-mode`, `dotnet build Maguire.Framework.slnx -c Release --no-restore`, `dotnet test Maguire.Framework.slnx -c Release --no-build`）
  - `dotnet list Maguire.Framework.slnx package --vulnerable --include-transitive`
- **环境**: macOS (`Darwin` `arm64`), `.NET SDK 11.0.100` (commit `297acf930f`), MSBuild `18.12.2`
- **结果**: `PASS`
  - Restore & `--locked-mode`：30/30 工程锁定成功
  - Release Build：30/30 工程编译通过，0 Warning(s), 0 Error(s)
  - Tests：`Maguire.Tests.Unit` 7/7（含 FsCheck 100 次 DAG 随机游走属性测试），`Maguire.Tests.Contract` 1/1，`Maguire.Tests.Integration` 1/1，`Maguire.Tests.Fault` 1/1；合计 `total: 10, succeeded: 10, failed: 0, skipped: 0`
  - Vulnerability Scan：30/30 工程均报告 `0` vulnerable packages

## WP01 实测证据

- **ID**: `WP01`, `D01`
- **需求文档**: `TECHNICAL-SPEC.md` §4, §5, §6, §8.2, §10.1, §12.3–12.5, §13.1, §16；`docs/design/01, 02, 03, 04, 06, 08, 09, 10, 11`
- **变更路径**:
  - `src/Maguire.Abstractions/Identifiers/*`: `PositiveInt64IdJsonConverter.cs`, `PositiveInt64Ids.cs`, `MonotonicEpochs.cs`, `ScopedIds.cs`, `SlotPool.cs`, `DedupKey.cs`, `IdRange.cs`
  - `src/Maguire.Abstractions/Lifecycle/*`: `InvalidStateTransitionException.cs`, `RunStateMachine.cs`, `TaskStateMachine.cs`, `WorkerStateMachine.cs`, `PluginStateMachine.cs`, `RebalanceStateMachine.cs`
  - `src/Maguire.Abstractions/Ownership/*`: `ResponseBody.cs`
  - `src/Maguire.Abstractions/Models/*`: `StoredObjectRef.cs`, `TransportModels.cs`, `RequestModels.cs`, `TaskModels.cs`, `PersistenceContractValidator.cs`, `TaskEffects.cs`
  - `src/Maguire.Abstractions/Observability/*`: `ExecutionObservation.cs`
  - `src/Maguire.Abstractions/Ports/*`: `IFrontierStore.cs`, `IResourceGovernor.cs`, `ITransport.cs`, `IContentProcessor.cs`, `IResultSink.cs`, `IObjectStore.cs`, `ISegmentStore.cs`, `ITriggerEngine.cs`, `IClusterCoordinator.cs`, `IControlPorts.cs`, `IPluginContracts.cs`, `IIndexContracts.cs`
  - `src/Maguire.Sdk/*`: `SpiderAttributes.cs`, `SpiderJsonDefaults.cs`, `SpiderDefinitions.cs`, `RequestBuilder.cs`, `SpiderHttp.cs`, `SpiderContext.cs`
  - `src/Maguire.Generators/*`: `MaguireRegistrationGenerator.cs`, `AnalyzerReleases.Unshipped.md`, `Maguire.Generators.csproj`
  - `samples/Maguire.Samples/*`: `Program.cs`, `Maguire.Samples.csproj`
  - `tests/Maguire.Tests.Unit/*`: `Identifiers/IdentifierAndSlotTests.cs`, `Lifecycle/LifecycleStateMachineTests.cs`, `Contracts/OwnershipAndEffectsContractTests.cs`
  - `tests/Maguire.Tests.Contract/*`: `SourceGeneratorContractTests.cs`, `Maguire.Tests.Contract.csproj`, `packages.lock.json`
  - `scripts/verify-wp01.sh`
- **运行命令**:
  - `dotnet restore Maguire.Framework.slnx --locked-mode`
  - `dotnet build Maguire.Framework.slnx -c Release --no-restore`
  - `dotnet test Maguire.Framework.slnx -c Release --no-build`
  - `dotnet run --project samples/Maguire.Samples/Maguire.Samples.csproj -c Release --no-build`
- **环境**: macOS (`Darwin` `arm64`), `.NET SDK 11.0.100`, MSBuild `18.12.2`
- **结果**: `PASS`
  - `--locked-mode` Restore：30/30 工程锁定成功
  - Release Build：30/30 工程编译通过，0 Warning(s), 0 Error(s)
  - Tests：`Maguire.Tests.Unit` 33/33（含 FsCheck 属性测试与 R10/R17/D01/D04 验证），`Maguire.Tests.Contract` 7/7（含真实编译 `[Spider("catalog")]` 静态派发与 `MAG0001`–`MAG0004` 编译诊断测试），`Maguire.Tests.Integration` 1/1，`Maguire.Tests.Fault` 1/1；合计 `total: 42, succeeded: 42, failed: 0, skipped: 0`
  - Sample：`Maguire.Samples` 编译并运行输出 `spiders=1`
- **遗留问题与下一步**:
  - 下一步：进入 **WP03**（`Maguire.Scheduling` 层级 DRR + 时间轮 + Trigger Engine + 分布式配额）。

## WP02 实测证据

- **ID**: `WP02`, `D03`, `R01–R06`, `R10`, `P05`, `P06`
- **需求文档**: `TECHNICAL-SPEC.md` §4.4, §5.1–5.2, §6.1–6.3, §7.1, §7.5, §8.1, §11.3, §13.2, §15.6–15.7, §16；`docs/design/03-EXECUTION-AND-STATE.md`, `10-IMPLEMENTATION-AND-ACCEPTANCE.md`
- **变更路径**:
  - `src/Maguire.Abstractions/Ports/`: `IIdBlockStore.cs`, `IRunStore.cs`
  - `src/Maguire.Frontier/`: `TaskDescriptor.cs`, `IReadyQueue.cs`, `BoundedChannelReadyQueue.cs`, `SingleOwnerRingReadyQueue.cs`, `HiLoIdAllocator.cs`, `DedupKeyFactory.cs`, `DenseOrdinalBitmap.cs`, `ShardedExactKeyIndex.cs`
  - `src/Maguire.Runtime/Execution/`: `ExecutionEngine.cs`, `WorkerExecutionLoop.cs`
  - `adapters/Maguire.Persistence.Sqlite/`: `AssemblyInfo.cs`, `TaskSpecJsonCodec.cs`, `SqliteFrontierStoreOptions.cs`, `SqliteDatabaseMigrator.cs`, `SqliteFrontierStore.cs`
  - `adapters/Maguire.Persistence.PostgreSql/`: `AssemblyInfo.cs`, `TaskSpecJsonCodec.cs`, `PostgresFrontierStoreOptions.cs`, `PostgresDatabaseMigrator.cs`, `PostgresFrontierStore.cs`
  - `tests/Maguire.Tests.Unit/Frontier/`: `FrontierStructuresTests.cs`
  - `tests/Maguire.Tests.Integration/Persistence/`: `FrontierStoreFixture.cs`, `FrontierPersistenceIntegrationTests.cs`
  - `tests/Maguire.Tests.Fault/`: `FrontierFaultInjectionTests.cs`
  - `scripts/verify-wp02.sh`
- **运行命令**:
  - `./scripts/verify-wp02.sh`（依次执行 `dotnet restore`, `dotnet restore --locked-mode`, `dotnet build Maguire.Framework.slnx -c Release --no-restore`, `dotnet test Maguire.Framework.slnx -c Release --no-build`, `dotnet run --project samples/Maguire.Samples/Maguire.Samples.csproj -c Release --no-build`）
- **环境**: macOS (`Darwin` `arm64`), `.NET SDK 11.0.100`, PostgreSQL `16.14` (`127.0.0.1:5432`), SQLite (`Microsoft.Data.Sqlite 11.0.1`)
- **结果**: `PASS`
  - `--locked-mode` Restore：30/30 工程锁定成功
  - Release Build：30/30 工程编译通过，0 Warning(s), 0 Error(s)
  - Tests：`Maguire.Tests.Unit` 60/60，`Maguire.Tests.Contract` 7/7，`Maguire.Tests.Fault` 7/7，`Maguire.Tests.Integration` 16/16；合计 `total: 90, succeeded: 90, failed: 0, skipped: 0`
  - 门禁实测要点：
    - `P05`: `Unsafe.SizeOf<TaskDescriptor>() == 40 <= 48` 且无任何托管引用字段
    - `P06`: 1 亿 ordinal `DenseOrdinalBitmap` 实测占用 `12,500,000` 字节（`<= 16 MiB`），跨字边界及原子 CAS 准确
    - `R01`: SQLite WAL / PostgreSQL 16 关闭重开后 25 个任务、10 条结果与 15 个待领任务零丢失
    - `R02`/`D03`: 100 种子 3 级动态发现（310+ 任务）与离线任务在 SQLite WAL / PostgreSQL 16 均产出一模一样的 210 条金样本结果
    - `R03`/`R06`: 150ms 租约到期恢复 + `epoch=2` 接管提交后，`epoch=1` 迟到续租与提交全部被拒绝
    - `R04`: 注入事务提交前崩溃钩子，`runtime.result` / `runtime.task` 子任务 / `runtime.checkpoint` / `events.outbox` 100% 原子回滚为 0，恢复后精准提交 1 条
    - `R05`: `RequestPauseAsync` 持久化延迟 < 200ms，`Pausing` 期间 `ClaimAsync` 立即返回 0，`Drain` 允许在途任务提交子任务至 `Ready`，`HardPause` 与过期 `RunGeneration` 提交被拒绝
    - `R10`: 24 并发线程提交重叠任务 + 合成 128-bit 碰撞不同字节键在 SQLite WAL 与 PostgreSQL 16 上均产生精确 1 个去重任务与 2 个不同碰撞任务（`collision_ordinal = 0, 1`），100 条批量提交走 PG `NpgsqlBinaryImporter` `COPY` 暂存归并

## WP04 实测证据

- **ID**: `WP04`, `D02`, `D04`, `D11`（部分核心门禁）
- **需求文档**: `TECHNICAL-SPEC.md` §2.2, §4.3, §9.1, §10.1, §10.2, §10.4, §13.3, §16；`docs/design/01, 02, 03, 04, 10, 11`
- **变更路径**:
  - `src/Maguire.Abstractions/Ports/IRequestExecutionPorts.cs`
  - `src/Maguire.Sdk/`: `RequestBuilder.cs`, `SdkExecutionBridge.cs`
  - `src/Maguire.Transport.Http/`: `EndpointSecurityPolicy.cs`, `HttpClientConnectionGroupPool.cs`, `HttpTransport.cs`
  - `src/Maguire.Parsing/`: `JsonContentParser.cs`, `HtmlContentParser.cs`, `XmlContentParser.cs`, `CsvContentParser.cs`, `CompositeContentProcessor.cs`
  - `src/Maguire.Runtime/`: `Governance/LocalResourceGovernor.cs`, `Session/InMemorySessionManager.cs`, `Execution/RequestExecutor.cs`, `Execution/ResultPipeline.cs`, `Execution/ExecutionEngine.cs`, `Observability/RuntimeTelemetry.cs`, `Observability/LogRedactor.cs`, `Observability/RuntimeLogMessages.cs`, `Observability/FaultIsolatedExecutionObserver.cs`
  - `src/Maguire.Hosting/Observability/`: `BoundedSerilogSink.cs`, `ObservabilityServiceCollectionExtensions.cs`
  - `benchmarks/Maguire.Benchmarks.WorkloadServer/`: `SyntheticWorkloadServer.cs`, `Program.cs`
  - `tests/Maguire.Tests.Unit/`: `Parsing/ParsingGoldenTests.cs`, `Transport/EndpointSecurityTests.cs`, `Observability/ObservabilityAndBoundedSerilogTests.cs`
  - `tests/Maguire.Tests.Integration/`: `Maguire.Tests.Integration.csproj`, `TestRuntimeHarness.cs`, `D02DownloaderIntegrationTests.cs`, `D04ChainedSpiderIntegrationTests.cs`, `D11MultiSpiderConcurrencyIntegrationTests.cs`
  - `scripts/verify-wp04.sh`
- **运行命令**:
  - `dotnet restore Maguire.Framework.slnx`
  - `dotnet restore Maguire.Framework.slnx --locked-mode`
  - `dotnet build Maguire.Framework.slnx -c Release --no-restore`
  - `dotnet test Maguire.Framework.slnx -c Release --no-build`
  - `./scripts/verify-wp04.sh`
- **环境**: macOS (`Darwin` `arm64`), `.NET SDK 11.0.100`, MSBuild `18.12.2`
- **结果**: `PASS`
  - `--locked-mode` Restore：30/30 工程锁定成功
  - Release Build：30/30 工程编译通过，0 Warning(s), 0 Error(s)
  - Tests：`Maguire.Tests.Unit` 53/53，`Maguire.Tests.Contract` 7/7，`Maguire.Tests.Integration` 10/10（全部基于真实 Kestrel `SyntheticWorkloadServer`），`Maguire.Tests.Fault` 1/1；合计 `total: 71, succeeded: 71, failed: 0, skipped: 0`
- **遗留问题与下一步**:
  - `D11` 的 4-Worker 集群与插件 `AssemblyLoadContext` 卸载及 W18/P10 性能基线待 WP08/WP09/WP10 补齐后方可标记全项 `PASS`。
  - 下一步：推进 **WP05**（Asset、Local/S3、Downloader/Playwright）。

## WP03 实测证据

- **ID**: `WP03`, `D08`, `P02`, `P14`, `P17`
- **需求文档**: `TECHNICAL-SPEC.md` §8, §12.3.4, §15.6.1, §16；`docs/design/08-CONCURRENCY-OPTIONS.md`；`docs/evidence/TECH-STACK-AUDIT.md` (A01, A05, A08, A09)；`docs/adr/ADR-0002-wp03-quota-grant-and-trigger-persistence.md`
- **变更路径**:
  - `src/Maguire.Abstractions/Ports/`: `IResourceGovernor.cs`, `IQuotaGrantAuthority.cs`, `ITriggerEngine.cs`
  - `src/Maguire.Runtime/Execution/`: `RequestExecutor.cs`
  - `src/Maguire.Scheduling/`: `InMemoryQuotaGrantAuthority.cs`, `AutoThrottleController.cs`, `ClusterResourceGovernor.cs`, `HierarchicalDrrScheduler.cs`, `HierarchicalTimingWheel.cs`, `InMemoryTriggerStore.cs`, `CronTriggerEngine.cs`
  - `adapters/Maguire.Persistence.PostgreSql/`: `PostgresDatabaseMigrator.cs`, `PostgresQuotaGrantAuthority.cs`, `PostgresTriggerStore.cs`
  - `adapters/Maguire.Persistence.Sqlite/`: `SqliteDatabaseMigrator.cs`, `SqliteTriggerStore.cs`
  - `tests/Maguire.Tests.Unit/Scheduling/`: `HierarchicalDrrSchedulerTests.cs`, `HierarchicalTimingWheelTests.cs`, `CronTriggerDstTests.cs`, `ResourceGovernanceUnitTests.cs`
  - `tests/Maguire.Tests.Integration/Scheduling/`: `D08ClusterQuotaIntegrationTests.cs`
  - `tests/Maguire.Tests.Fault/`: `QuotaFaultInjectionTests.cs`
  - `docs/adr/`: `ADR-0002-wp03-quota-grant-and-trigger-persistence.md`
  - `scripts/`: `verify-wp03.sh`
- **运行命令**:
  - `./scripts/verify-wp03.sh`（依次执行 `dotnet restore`, `dotnet restore --locked-mode`, `dotnet build Maguire.Framework.slnx -c Release --no-restore`, `dotnet test Maguire.Framework.slnx -c Release --no-build`, `dotnet run --project samples/Maguire.Samples/Maguire.Samples.csproj -c Release --no-build`，并校验 PostgreSQL 无残留测试库）
- **环境**: macOS (`Darwin` `arm64`), `.NET SDK 11.0.100`, PostgreSQL `16.14` (`127.0.0.1:5432`), SQLite (`Microsoft.Data.Sqlite 11.0.1`), `Cronos 0.13.0`
- **结果**: `PASS`
  - `--locked-mode` Restore：30/30 工程锁定成功
  - Release Build：30/30 工程编译通过，0 Warning(s), 0 Error(s)
  - Tests：`Maguire.Tests.Unit` 76/76，`Maguire.Tests.Contract` 7/7，`Maguire.Tests.Fault` 10/10，`Maguire.Tests.Integration` 20/20；合计 `total: 113, succeeded: 113, failed: 0, skipped: 0`
  - 门禁实测指标（直接取自 Release 测试输出）：
    - `P02`（100 活跃源纯内存 DRR 调度）：`100,000` admissions / `95.60 ms` => **`1,046,051 admissions/s`**，抽样 `p99 = 0.50 us`（门槛 `>= 100,000/s`, `p99 <= 1ms`）
    - `P14`（公平性与混合隔离）：等权重 4 源连续 backlog 成本份额偏差 **`0.00%`**（门槛 `<= 15%`）；混合 `LargeAsset(cost=50)` + `InteractiveJson(cost=1)` 前 100 条 JSON 仅需 **`102`** 调度步
    - `P17`（4 级时间轮与 4 协调器触发）：`100,000` 定时器（含同 tick `10,000` 并发到期 + `14,286` O(1) 取消 + 跨级时钟跳跃）`96.97 ms` 精确有序触发 `85,714` 条，零 `System.Threading.Timer`；4 个并发 `CronTriggerEngine` 实例对 PG 16 中 20 个到期计划并发触发，创建精确 `20` 个 `Run`、重复 `= 0`
    - `D08`（4-Worker PG 16 集群配额与动态降额）：Observer ON (`ServerPeak=15/16, TenantA=3/5, TenantB=8/8, TenantC=8/10, SpiderPrice=3/3, SharedSource=6/6`) 与 Observer OFF (`ServerPeak=14/16, TenantA=2/5, TenantB=8/8, TenantC=9/10, SpiderPrice=2/3, SharedSource=6/6`) 均零超发；`16 -> 6` 降额期间 `Draining` 阻止全部 Wave 2 准入（`Wave2DuringDrain=0`），12 路在途流自然完成后转 `Satisfied`
    - 故障注入（PG 16）：`A01` 过期 grant 冻结为 `FrozenInFlight` 直至 `ConfirmWorkerStoppedAsync` 确认后回收并围栏旧 incarnation；`A08` 权威失联仅允许消耗本地未过期有效额度随后 fail-closed (`GrantUnavailable`)；HTTP 503 重试扣减 rate token 不退还，双 `Dispose`/`ReturnCreditsAsync` 幂等不超还

## WP05–WP06 实测证据

- **ID**: `WP05`, `WP06`, `R09`, `R11`, `R16`, `R18`, `P08`, `W13`, `W14`, `A04`, `A12`
- **需求文档**: `TECHNICAL-SPEC.md` §6.2–6.3, §7.1–7.5, §9.2, §11.2, §12.5, §15.6–15.9, §16；`docs/design/02-DOWNLOADER.md` §5–6；`docs/evidence/TECH-STACK-AUDIT.md` (A04, A06, A12)；`docs/adr/ADR-0003-wp05-wp06-assets-and-l3-segments.md`
- **变更路径**:
  - `src/Maguire.Abstractions/Ports/`: `IAssetCatalogStore.cs`, `IL3BlockStore.cs`
  - `adapters/Maguire.Storage.Local/`: `LocalObjectStore.cs`, `LocalSegmentStore.cs`
  - `adapters/Maguire.Storage.S3/`: `S3StorageProfile.cs`, `S3ObjectStore.cs` (`AWSSDK.S3 4.1.100`)
  - `src/Maguire.Assets/`: `AssetEngineOptions.cs`, `InMemoryAssetCatalogStore.cs`, `AssetEngine.cs`, `AssetPack.cs`
  - `adapters/Maguire.Transport.Downloader/`: `MeteredDownloaderOptions.cs`, `MeteredMultipartDownloaderTransport.cs` (`Downloader 7.1.0`)
  - `adapters/Maguire.Transport.Playwright/`: `BrowserUnavailableException.cs`, `PlaywrightTransportOptions.cs`, `IPlaywrightBrowserProvider.cs`, `PlaywrightBrowserTransport.cs` (`Microsoft.Playwright 1.66.0`)
  - `src/Maguire.Frontier/`: `BinaryFuse16SegmentFilter.cs`, `L3SegmentFormat.cs`, `L3TaskLayouts.cs`, `L3SegmentWriter.cs`, `L3SegmentReader.cs`
  - `adapters/Maguire.Persistence.PostgreSql/`: `PostgresDatabaseMigrator.cs` (Schema V3), `PostgresAssetCatalogStore.cs`, `PostgresFrontierStore.cs`, `PostgresFrontierStore.L3Blocks.cs`
  - `adapters/Maguire.Persistence.Sqlite/`: `SqliteDatabaseMigrator.cs` (Schema V3), `SqliteAssetCatalogStore.cs`, `SqliteFrontierStore.cs`, `SqliteFrontierStore.L3Blocks.cs`
  - `benchmarks/Maguire.Benchmarks.WorkloadServer/`: `SyntheticWorkloadServer.cs` (`/api/range-file`)
  - `tests/Maguire.Tests.Unit/`: `Frontier/BinaryFuseFilterTests.cs`, `Frontier/L3FourLayoutsEquivalenceTests.cs`, `Storage/LocalAndS3ObjectStoreTests.cs`, `Transport/DownloaderAndPlaywrightMeteringTests.cs`
  - `tests/Maguire.Tests.Integration/`: `Assets/AssetEngineRangeIntegrationTests.cs`
  - `tests/Maguire.Tests.Fault/`: `L3BlockFaultAndConcurrencyTests.cs`
  - `docs/adr/`: `ADR-0003-wp05-wp06-assets-and-l3-segments.md`
  - `scripts/`: `verify-wp05-wp06.sh`
- **运行命令**:
  - `./scripts/verify-wp05-wp06.sh`（依次执行 `dotnet restore`, `dotnet restore --locked-mode`, `dotnet build Maguire.Framework.slnx -c Release --no-restore`, `dotnet test Maguire.Framework.slnx -c Release --no-build`, `dotnet run --project samples/Maguire.Samples/Maguire.Samples.csproj -c Release --no-build`，并校验 PostgreSQL 无残留测试库）
- **环境**: macOS (`Darwin` `arm64`), `.NET SDK 11.0.100`, PostgreSQL `16.14` (`127.0.0.1:5432`), SQLite (`Microsoft.Data.Sqlite 11.0.1`), `AWSSDK.S3 4.1.100`, `Downloader 7.1.0`, `Microsoft.Playwright 1.66.0`
- **结果**: `PASS`
  - `--locked-mode` Restore：30/30 工程锁定成功
  - Release Build：30/30 工程编译通过，0 Warning(s), 0 Error(s)
  - Tests：`Maguire.Tests.Unit` 101/101，`Maguire.Tests.Contract` 7/7，`Maguire.Tests.Fault` 18/18，`Maguire.Tests.Integration` 27/27；合计 `total: 153, succeeded: 153, failed: 0, skipped: 0`
  - Sample：`Maguire.Samples` 输出 `spiders=1`；PostgreSQL 残留临时库：`0`
  - 门禁实测要点：
    - `R09`（SQLite WAL + PG 16 + `LocalObjectStore` + Kestrel `SyntheticWorkloadServer`）：1 MiB 下载中断后 `RandomAccess.FlushToDisk` 先落盘再写断点（`FlushedBytes` 严格不超已落盘字节），`206` + `If-Range` 续传后 SHA-256 100% 一致；无 Range 服务返回 `200` 不追加，截断从 `0` 重下；强 `ETag` 变更（含 RFC `If-Range` 降级与错配 `206` 注入）拒绝混拼并重下新版本；同租户 CAS 去重复用、并发慢流与 10 个短 JSON 无队头阻塞。
    - `A04`/`A12`：`LocalObjectStore` 路径越狱拦截、磁盘上限背压、Multipart 与 `AssetPack` 单项 Range GET（仅读单条目 `StoredLength`）；`S3ObjectStore` 强制 `MinIoLegacyComparison` 所有者许可及租户前缀；`MeteredMultipartDownloaderTransport` 256 KiB 分片下载每次物理请求 1:1 经过 `IResourceGovernor.AcquireHttpPermitAsync`（与 Kestrel `TotalPhysicalRequests` 完全一致，并发峰值受控 ≤ 2）；`PlaywrightBrowserTransport` 上下文隔离、SSRF/`file://`/跨源拦截、子请求逐次计量及缺失二进制抛出 `BrowserUnavailableException`。
    - `P08` & `W13`/`W14`：100,000 键 `BinaryFuse16SegmentFilter` 实测 `falseNegatives = 0`、100,000 非成员探测误判率 ≤ 0.15%、CRC32 损坏检测及正命中二次查精确索引；`ExplicitTask`、`TemplateBlock`、`RangeBlock`、`PackedSpecBlock`（Raw/Brotli）10,000 任务全量与随机读取 100% 字段字节等价，单页随机读取不解压整段。
    - `R11`/`R16`/`R18`（SQLite WAL + PG 16）：半写未封存段与 L2 提交前崩溃孤儿段 0 虚增任务并由宽限期 GC 清理；`ExpandNextBatchAsync` 提交前故障回滚保持 `cursor` 与任务原子一致、重试零重复零遗漏；4 并发 `ExpandNextBatchAsync` + 并发 `RecordOrdinalOverrideAsync`（取消 + 重设优先级）与逐条精确基线 100% 一致；`SwitchSegmentManifestAtomicallyAsync` CAS 原子切代且旧段保留至活跃读者租约排空后才回收。
- **未测边界说明**:
  - `S3ObjectStore` 契约验证使用可注入内存 `IAmazonS3` 代理（无外部云 S3/SeaweedFS 进程）；`PlaywrightBrowserTransport` 子资源 `A04` 计量与隔离使用可注入 `IPlaywrightBrowserProvider` 契约会话及真实 `BrowserUnavailableException` 探针（完整多节点 S3 吞吐 `W17` 与浏览器真实网页长跑属于 WP10）。

## WP07–WP08 实测证据

- **ID**: `WP07`, `WP08`, `P16`, `R08`, `R15`
- **需求文档**: `TECHNICAL-SPEC.md` §5.2, §6.2.5, §11.1–11.3, §12.2–12.6, §15.6–15.9, §16；`docs/evidence/TECH-STACK-AUDIT.md` (A01, A05, A08)；`docs/adr/ADR-0004-wp07-wp08-incremental-delivery-and-cluster-sharding.md`
- **变更路径**:
  - `src/Maguire.Abstractions/Ports/`: `IIncrementalStateStore.cs`, `IDeliveryPorts.cs`, `IClusterShardingPorts.cs`
  - `src/Maguire.Runtime/Incremental/`: `RefreshGroupScheduler.cs`, `HttpValidatorCache.cs`, `WindowedPaginationReconciler.cs`, `ContentStreamHasher.cs`, `CanonicalBusinessFieldEncoder.cs`, `IncrementalEntityEvaluator.cs`
  - `src/Maguire.Delivery/`: `OutboxDispatcher.cs`, `InboxProcessor.cs`, `WebhookEndpointValidator.cs`, `WebhookDeliveryTransport.cs`
  - `src/Maguire.Cluster/`: `ShardRouter.cs`, `PlacementEngine.cs`, `RebalanceCoordinator.cs`, `CrossShardTransferCoordinator.cs`, `Maguire.Cluster.csproj`
  - `adapters/Maguire.Coordination.Redis/`: `RedisClusterHashSlotValidator.cs`, `IRedisQuotaDatabase.cs`, `RedisQuotaAndCacheAdapter.cs` (`StackExchange.Redis 3.5.15`)
  - `adapters/Maguire.Messaging.RabbitMq/`: `IRabbitMqChannelSession.cs`, `RabbitMqDeliveryTransport.cs`, `RabbitMqInboxConsumer.cs` (`RabbitMQ.Client 7.3.1`)
  - `adapters/Maguire.Messaging.Kafka/`: `IKafkaSessions.cs`, `KafkaEventStreamTransport.cs`, `KafkaEventReplayConsumer.cs` (`Confluent.Kafka 2.16.0`)
  - `adapters/Maguire.Persistence.PostgreSql/`: `PostgresDatabaseMigrator.cs` (Schema V4), `PostgresFrontierStore.cs`, `PostgresFrontierStore.ClusterSharding.cs`, `PostgresIncrementalStateStore.cs`, `PostgresDeliveryStore.cs`, `PostgresClusterCoordinator.cs`
  - `adapters/Maguire.Persistence.Sqlite/`: `SqliteDatabaseMigrator.cs` (Schema V4), `SqliteFrontierStore.cs`, `SqliteIncrementalStateStore.cs`, `SqliteDeliveryStore.cs`
  - `benchmarks/Maguire.Benchmarks.WorkloadServer/`: `SyntheticWorkloadServer.cs` (`/api/conditional-product/{sku}`, `/api/webhook-receiver`)
  - `tests/Maguire.Tests.Unit/`: `Incremental/FourLayerIncrementalTests.cs`, `Cluster/ShardRouterAndPlacementTests.cs`
  - `tests/Maguire.Tests.Integration/`: `Incremental/IncrementalP16IntegrationTests.cs`, `Delivery/OutboxInboxWebhookR08IntegrationTests.cs`, `Cluster/MultiShardClusterIntegrationTests.cs`
  - `tests/Maguire.Tests.Fault/`: `ClusterEpochRebalanceFaultTests.cs`
  - `docs/adr/`: `ADR-0004-wp07-wp08-incremental-delivery-and-cluster-sharding.md`
  - `scripts/`: `verify-wp07-wp08.sh`
- **运行命令**:
  - `./scripts/verify-wp07-wp08.sh`（依次执行 `dotnet restore`, `dotnet restore --locked-mode`, `dotnet build Maguire.Framework.slnx -c Release --no-restore`, `dotnet test Maguire.Framework.slnx -c Release --no-build`, `dotnet run --project samples/Maguire.Samples/Maguire.Samples.csproj -c Release --no-build`，并校验 PostgreSQL 无残留测试库）
- **环境**: macOS (`Darwin` `arm64`), `.NET SDK 11.0.100`, PostgreSQL `16.14` (`127.0.0.1:5432`), SQLite (`Microsoft.Data.Sqlite 11.0.1`), `StackExchange.Redis 3.5.15`, `RabbitMQ.Client 7.3.1`, `Confluent.Kafka 2.16.0`
- **结果**: `PASS`
  - `--locked-mode` Restore：30/30 工程锁定成功
  - Release Build：30/30 工程编译通过，0 Warning(s), 0 Error(s)
  - Tests：`Maguire.Tests.Unit` 111/111，`Maguire.Tests.Contract` 7/7，`Maguire.Tests.Fault` 26/26，`Maguire.Tests.Integration` 32/32；合计 `total: 176, succeeded: 176, failed: 0, skipped: 0`（总耗时 `34.45s`）
  - Sample：`Maguire.Samples` 输出 `spiders=1`；PostgreSQL 残留临时库：`0`
  - 门禁实测要点：
    - `P16`（SQLite WAL + PG 16 + Kestrel `/api/conditional-product/{sku}`）：50 商品首次采集 `50` 历史版本与 `50` `entity.changed` 事件；`0%` 变化经 `304 Not Modified` 下载 `0` body 字节且新增历史/事件均为 `0`；`0%` 变化经 `200 OK` 同哈希 Layer 4 路径新增历史/事件均为 `0`；`10%` 变化（5 SKU 调价）精准新增 `5` 历史版本与 `5` 事件；`ParserSchemaVersion` `1 -> 2` 升级自动使 `304` 捷径失效并全量重解析；`RefreshGroupScheduler` 严格封顶 `MaxSlaInterval`；`CanonicalBusinessFieldEncoder` 规范化 `199.50m == 199.5m`、`-0.00m == 0m`、Null/空串与 UTC 时区。
    - `R08`（SQLite WAL + PG 16 + Kestrel `/api/webhook-receiver` + HMAC-SHA256）：模拟 Receiver 已收包后 Confirm 丢失（返回 `500`）→ `OutboxDispatcher` 拒绝标 `Succeeded`，退避重发后 `InboxProcessor` 以 `(consumer_id, event_id)` 精准去重（`Processed=1, Deduplicated=1`，0 重复业务副作用）；持续不可达/500 重试 3 次后转 `DeadLetter` 并保留 `events.delivery` 审计记录，经 `ReplayDeadLetterAsync` 重放成功；`WebhookEndpointValidator` 阻断 `169.254.169.254` SSRF 永久失败。
    - **双物理 PG 16 分片集群**（2 独立 PG 16 实例 `shard_0` / `shard_1` + 3 `PostgresClusterCoordinator` + 4 Worker + `ShardRouter` 1024 桶 + `CrossShardTransferCoordinator`）：`shard_0` 根任务派生 24 SKU（含双倍重复提交），跨分片子任务入 `frontier.shard_transfer`；`TransferPending > 0` 期间 `TryFinalizeRunAsync` 拒绝结束；跨分片投递后 `shard_0 + shard_1` 协同完成全部 24 SKU 采集，结果 100% 完整且 0 重复。
    - `R15`（真实 PostgreSQL 16 逐步故障注入）：覆盖优雅迁移（`Draining`, `Checkpointed`, `OwnerTransferred`, `Active` 前崩溃）及强制接管（`Expired`, `Fenced`, `Recovering`, `Active` 前崩溃）全部 8 个检查点；任意中间态均 `0` 双有效 owner，`old_epoch` 续租、`ClaimFencedAsync` 与 `CommitBatchFencedAsync` 100% 被 PostgreSQL 拒绝，接管协调器重放 `cluster.rebalance` 日志升代至 `new_epoch = 2` 并无损完成任务（`1` 条唯一结果）。
- **未测边界说明 (`NOT_RUN` / `BLOCKED`)**:
  - 外部真实 `Redis`、`RabbitMQ`、`Kafka` Docker 容器端到端联调：`NOT_RUN` / `BLOCKED`（本机无运行中的 Docker daemon；`RedisQuotaAndCacheAdapter` 单 hash-slot `{maguire:quota:<domain>}` CRC16 与 Lua/FrozenInFlight/重启保守冻结、`RabbitMqDeliveryTransport` `Mandatory + BasicReturn` 拒收/Confirm 丢失/手动 Ack/DLQ、`KafkaEventStreamTransport` `EnableIdempotence + Acks.All` 手动 offset 提交与 `SeekForReplayAsync` 已通过进程内协议会话契约测试 100% 覆盖；Live PG 16 + Live Kestrel Webhook 已端到端实测）。

## WP09（Part A）实测证据

- **ID**: `WP09 Part A`, `D05`, `D06`, `R07`, `D07`（本地 F5 / Watch Reload）, `D11`（硬门槛）
- **需求文档**: `TECHNICAL-SPEC.md` §2.2, §6.1, §12.3.5, §13.1–13.3, §16；`docs/design/05-SPIDER-PACKAGE.md`, `06-PLUGIN-RUNTIME.md`, `07-DEVELOPMENT.md`, `11-OBSERVABILITY.md`；`docs/adr/ADR-0005-wp09-collectible-alc-plugin-runtime-and-schema-v5.md`
- **变更路径**:
  - `docs/adr/`: `ADR-0005-wp09-collectible-alc-plugin-runtime-and-schema-v5.md`
  - `src/Maguire.Abstractions/Ports/`: `IPluginRegistryStore.cs`, `IFrontierStore.cs`
  - `src/Maguire.Sdk/`: `SpiderJsonDefaults.cs`, `SpiderContext.cs`, `SpiderHttp.cs`
  - `src/Maguire.Generators/`: `MaguireRegistrationGenerator.cs`
  - `src/Maguire.Runtime/Execution/`: `WorkerExecutionLoop.cs`
  - `adapters/Maguire.Persistence.PostgreSql/`: `PostgresDatabaseMigrator.cs` (Schema V5), `PostgresFrontierStore.cs`, `PostgresPluginRegistryStore.cs`
  - `adapters/Maguire.Persistence.Sqlite/`: `SqliteDatabaseMigrator.cs` (Schema V5), `SqliteFrontierStore.cs`, `SqlitePluginRegistryStore.cs`
  - `src/Maguire.Hosting/Plugins/`:
    - `Packaging/`: `SpiderPackageManifest.cs`, `SpiderPackageOptions.cs`, `SpiderPackagePathValidator.cs`, `SpiderPackageHasher.cs`, `SpiderPackagePacker.cs`, `SpiderPackageInstaller.cs`
    - `Loading/`: `CollectibleSpiderLoadContext.cs`, `CollectibleAlcPluginLoader.cs`
    - `Registry/`: `AuthoritativePluginRegistry.cs`
    - `Discovery/`: `PluginDirectoryWatcher.cs`
    - `Development/`: `DevelopmentSession.cs`, `InMemoryDevStore.cs`, `SpiderDevHost.cs`, `IncrementalWatchReloader.cs`
  - `tests/Maguire.Tests.Integration/`: `Maguire.Tests.Integration.csproj`, `packages.lock.json`, `Plugins/DynamicPluginBuildHelper.cs`, `Plugins/D05SpiderPackageTests.cs`, `Plugins/D06PluginUnloadAndDrainTests.cs`, `Plugins/D07DevSessionAndWatchReloadTests.cs`, `Plugins/D11ClusterPluginObservabilityTests.cs`
  - `scripts/`: `verify-wp09a.sh`
- **运行命令**:
  - `./scripts/verify-wp09a.sh`
- **环境**: macOS (`Darwin` `arm64`), `.NET SDK 11.0.100`, PostgreSQL `16.14` (`127.0.0.1:5432`), SQLite (`Microsoft.Data.Sqlite 11.0.1`)
- **结果**: Part A 全部门禁测试通过（详见 `./scripts/verify-wp09a.sh` 实测汇总）
  - `D05`（2/2）：真实 `.NET 11` 外部 `.csproj` 打包与目录哈希一致，安全校验门禁全部拒绝
  - `D06`/`R07`（4/4）：100 冲突插件隔离执行与卸载（100/100）；1,000 次顺序 load→execute→unload 耗时 `19,682.5 ms`，托管堆 `13,171.0 KiB -> 10,215.5 KiB`（`delta = -2,955.5 KiB`）；保留强引用诚实报告 `UnloadFailed`；SQLite WAL & PG 16 多版本共存、优雅排空、`Frozen` 与重启恢复通过
  - `D07` 本地（2/2）：`SpiderDevHost` F5 脱敏追踪与隔离通过；20 轮增量 `dotnet build --no-restore` + staging + ALC 热切换 `P50 = 329.4 ms`, `P95 = 552.2 ms`（`Compile P95 = 485.7 ms`, `SyncStage P95 = 28.9 ms`, `LoadVerify P95 = 27.9 ms`）；C# 语法错误保留上一工作版本继续服务
  - `D11`（2/2）：4 Worker + PG 16 100 Spider 多租户并发（含 pause/resume、Observer ON/OFF 等价、抛异常 Observer 隔离、饱和 `BoundedByteBudgetSink`）与异常/DTO 日志后插件 ALC 卸载全部通过
- **未测边界说明 (`NOT_RUN`)**:
  - `D07` 云端专用 DevWorker 远程 SSH IDE 附加调试与云端代理联调：待 Part B（`/v1` API、Host CLI）及云端目标环境验证。
  - `D11` W18/P10 Release 性能挑战对照：待 WP10 端到端基准测试补齐。

## WP09（Part B）实测证据

- **ID**: `WP09 Part B`, `D09`, `F01–F08`, `R12`, `R14`
- **需求文档**: `TECHNICAL-SPEC.md` §12.4, §13.1–13.5, §14, §15.1–15.9, §16；`docs/design/05-SPIDER-PACKAGE.md` §3、`07-DEVELOPMENT.md` §2–3、`09-OPERATION-API.md`、`10-IMPLEMENTATION-AND-ACCEPTANCE.md`、`11-OBSERVABILITY.md`；`docs/adr/ADR-0006-wp09b-open-control-api-grpc-and-schema-v6.md`
- **变更路径**:
  - `docs/adr/`: `ADR-0006-wp09b-open-control-api-grpc-and-schema-v6.md`
  - `src/Maguire.Abstractions/Ports/`: `IOpenControlPorts.cs`
  - `adapters/Maguire.Persistence.PostgreSql/`: `PostgresDatabaseMigrator.cs` (Schema V6), `PostgresFrontierStore.cs`, `PostgresOpenControlStore.cs`
  - `adapters/Maguire.Persistence.Sqlite/`: `SqliteDatabaseMigrator.cs` (Schema V6), `SqliteFrontierStore.cs`, `SqliteOpenControlStore.cs`
  - `src/Maguire.Hosting/`: `Api/{MaguireApiSecurity.cs,OpenControlDtos.cs,MaguireOpenControlEndpoints.cs}`, `Grpc/MaguireClusterGrpcService.cs`, `Protos/maguire_cluster.proto`, `Observability/MaguirePrometheusMetricsCollector.cs`, `Server/{MaguireServerOptions.cs,MaguireRuntimeHostServices.cs}`, `Plugins/Loading/CollectibleAlcPluginLoader.cs`
  - `src/Maguire.Sdk/`: `Client/RemoteMaguireClient.cs`, `SdkExecutionBridge.cs`
  - `host/Maguire.Host/`: `HostWiring.cs`, `CliCommands.cs`, `Program.cs`
  - `samples/Maguire.Samples/`: `Program.cs`（多步签名目录 Spider + 内嵌 Kestrel & SQLite 端到端闭环 + `--remote` 客户端模式）
  - `deploy/`: `compose/docker-compose.{local,central,cluster,observability}.yml`, `kubernetes/base/*`, `kubernetes/overlays/cluster/kustomization.yaml`, `config/{appsettings.sample.json,maguire.config.schema.json}`
  - `tests/Maguire.Tests.Integration/`: `Api/D09ExternalApiIntegrationTests.cs`
  - `scripts/`: `verify-all.sh`
- **运行命令**:
  - `./scripts/verify-all.sh`
- **环境**: macOS (`Darwin` `arm64`), `.NET SDK 11.0.100`, PostgreSQL `16.14` (`127.0.0.1:5432`), SQLite (`Microsoft.Data.Sqlite 11.0.1`), `python3` stdlib (`urllib.request`, `http.client`)
- **结果**: `PASS`
  - 工程数检查：严格 `30` 个 `.csproj` 文件，零凭据泄漏，`--locked-mode` restore 成功，Release 编译 `0 Warning(s), 0 Error(s)`
  - 测试汇总：`Unit` 111/111, `Contract` 7/7, `Fault` 26/26, `Integration` 44/44；合计 **`total: 188, succeeded: 188, failed: 0, skipped: 0`**
  - `D09` 独立进程 Python 客户端对 PG16 `Maguire.Host --role all` 实测全过：401 鉴权、`/health/{live,ready}`、`/openapi/v1.json`、`/v1/capabilities`、`/v1/spiders` 安装与操作查询、快速同步 `invoke` (200) + `Idempotency-Key` 幂等重放 + 不同载荷 `409` 冲突、慢调用 `202 Accepted` 断连后轮询成功、批量 Run 未封口 `completionPercentage=null`、`pause`/`resume`（`expectedRevision`）、keyset cursor & `businessKey` 分页查询、`Dead` 任务历史 attempt 保留与 `replay` 升代重开成功、SSE `Last-Event-ID` 断点增量续传、Webhook 投递审计、跨租户 `403` 隔离、Prometheus `/metrics` 低基数校验
  - `RemoteMaguireClient` (`IRuntimeClient` + SSE)、gRPC `MaguireClusterControlClient`、`Maguire.Host` JSON CLI (`new spider` → `pack` → `install --activate` → `list` → `test` → `migrate` → `doctor`) 端到端通过

## WP10（本机单机实测子集）证据

- **ID**: `WP10`（整体 `NOT_RUN`，仅 `macos-arm64-loopback` 单机 Release 基准子集已实测留证）
- **原始结果路径**:
  - `benchmarks/results/local-macos-arm64/micro/micro-summary.{json,csv}`
  - `benchmarks/results/local-macos-arm64/e2e/e2e-summary.{json,csv}`
- **运行命令**:
  - `dotnet run --project benchmarks/Maguire.Benchmarks.Micro/Maguire.Benchmarks.Micro.csproj -c Release -- --smoke-suite benchmarks/results/local-macos-arm64/micro`
  - `dotnet run --project benchmarks/Maguire.Benchmarks.EndToEnd/Maguire.Benchmarks.EndToEnd.csproj -c Release -- --suite all --output benchmarks/results/local-macos-arm64/e2e`
- **环境**: `Arm64-macOS 27.2.1` (8 cores), `.NET 11.0.0`, Release, loopback + 本地 PG 16.14
- **实测数据摘要**:
  - `Micro`（7 轮中位）：`HiLoHotPathNextId` `37.80 ns/op` (`26,458,410 ops/s`, `0 B/op`)；`ShardedExactIndexTryGet` `161.78 ns/op` (`6,181,186 ops/s`, `0 B/op`) vs `ConcurrentDictionaryLookup` `272.31 ns/op`；`BinaryFuse16MayContain` `68.53 ns/op` (`14,592,283 ops/s`, `0 B/op`)；`DenseBitmapTest` `9.91 ns/op` (`100,949,776 ops/s`, `0 B/op`)；`BoundedChannelEnqueueDequeue` `92.34 ns/op` (`10,829,934 ops/s`)；`SingleOwnerRingEnqueueDequeue` `115.96 ns/op` (`8,623,617 ops/s`)；`TimingWheelScheduleAndCancel` `61.58 ns/op` (`16,239,643 ops/s`)；`Utf8SpanSourceGenParse` `482.85 ns/op` (`2,071,051 ops/s`) vs `StringJsonDeserialize` `1,082.50 ns/op` (`923,787 ops/s`)；`HtmlSelectTitleAndPrice` `37,253.08 ns/op` (`26,843 ops/s`)
  - `EndToEnd`:
    - `P01`: Ring 1P/1C 中位数 `4,008,442 items/s` (`[3,763,027..4,017,492]`)；MPMC 4x4 中位数 `1,748,024 items/s` (`[1,357,417..2,156,760]`)
    - `P07`（预置 1M 键）：中位数 `24,584,038 lookups/s` (`[14,631,349..24,832,258]`)，`alloc = 0.00 B/op`
    - `P09`（本地 PG16 fsync/commit）：`batch=64` 中位 `1,699 rows/s` (`p50=37.53ms, p95=91.25ms`)；`batch=256` 中位 `1,899 rows/s` (`p50=129.81ms, p95=154.88ms`)
    - `P10/W18/D11`（5 轮独立，800 请求/轮，并发 16）：`Native_HttpClient` `61,514.8 res/s` (`cpu=0.1114ms`, `alloc=3,740.8B`, `p99=0.429ms`)；`Maguire_ObserverOff` `35,511.8 res/s` (`cpu=0.1759ms`, `alloc=10,785B`, `p99=2.62ms`)；`Maguire_ObserverOn` `36,124.2 res/s` (`cpu=0.1759ms`, `alloc=10,785.6B`, `p99=2.495ms`)；`Maguire_ObserverPlusSerilogFile` `17,604.0 res/s` (`cpu=0.3460ms`, `alloc=34,420.9B`, `p99=4.322ms`, `droppedLogs=0`, `diskBytesPerSec=6,847,051`)
- **未测范围 (`NOT_RUN` / `BLOCKED`)**:
  - 多节点 Linux H2/H3/H4 10GbE 基准、1M–1B PG/L3 规模（`W01–W13`, `W15–W18`）、外部 `DotnetSpider` 基准对比、外部 Docker 集群（Redis/RabbitMQ/Kafka/MinIO/SeaweedFS）与 72h `W10`/`P18` 长跑均尚未在目标集群运行，保持 `NOT_RUN` / `BLOCKED`。

## Audit Remediation（Batch 1 & Batch 2 / `Q01`–`Q12`）与 Schema V7 实测补证

- **ID**: `Q01`–`Q12`, `ADR-0007` (Schema V7)
- **已验范围（单机组件 / 单进程与 PG16 三进程 Host 集成 / 本机 PG16 双库分片）**:
  - `src/Maguire.Abstractions/`: `IRuntimeAssetStager.cs`, `TaskEffects.cs`, `IFrontierStore.cs` (`AvailablePluginVersions`), `IPluginRegistryStore.cs` (`GetRegistryRevisionWatermarkAsync`), `IOpenControlPorts.cs` (`GetWorkerAsync`, `CompleteWorkerDrainAsync`, `ListPendingBarrierRunsAsync`, `ListActiveRunsKeysetAsync`), `ITriggerEngine.cs`, `IL3BlockStore.cs` (`ListUnexpandedBlocksAsync`)
  - `src/Maguire.Assets/`: `AssetEngine.cs` (`FormatTenantCasObjectKey`, `DownloadAndStageAsync`), `RuntimeAssetStager.cs`
  - `src/Maguire.Runtime/`: `ExecutionEngine.cs` (`ExecuteWithCommitAsync`, `TaskKind.AssetDownload`, pre-commit inline staging, post-commit `OnCompleted` under `Storage` permit), `WorkerExecutionLoop.cs`, `InMemorySessionManager.cs` (`EvictRunSessions`)
  - `src/Maguire.Scheduling/`: `ClusterResourceGovernor.cs` (`EvictRunScope`), `CronTriggerEngine.cs` (`TriggerDuePlansDetailedAsync`)
  - `src/Maguire.Hosting/`: `MaguireClusterGrpcService.cs` (gRPC fail-closed), `AuthoritativePluginRegistry.cs` (`ReconcileIfChangedAsync`), `OpenControlDtos.cs`, `MaguireOpenControlEndpoints.cs` (`SchemaVersion=7`, `Active` 准入校验, 计划字段透传, `ExecutionStage.Run` 观测), `MaguireServerOptions.cs`, `MaguireRuntimeHostServices.cs` (插件水印同步、Worker 排空、`IPartitionFencedFrontierStore`、`HierarchicalDrrScheduler`、租约丢失取消、L3 自动展开、零饥饿 barrier、keyset 分页与状态淘汰)
  - `adapters/Maguire.Persistence.{PostgreSql,Sqlite}/`: Schema V7 (`PostgresDatabaseMigrator`, `SqliteDatabaseMigrator`), `Asset` 原子写入与 `RemoteAssetEffect` 子任务派生, `AvailablePluginVersions` 过滤, `EXISTS` 终态短路, `runtime.plan` 目标操作与激活版本解析, `ListUnexpandedBlocksAsync`
  - `host/Maguire.Host/`: `HostWiring.cs` 挂载 `LocalObjectStore` / `LocalSegmentStore` / `AssetEngine` / `RuntimeAssetStager` / `SegmentStoreL3BlockTaskSource` / `IFrontierStore`
  - `samples/Maguire.Samples/`: 实测 `resultsCommitted=3, outboxEventsEmitted=2, assetsCommitted=2, assetObjects=2`
  - `tests/Maguire.Tests.Integration/`: `Assets/AssetDeliveryEndToEndAndFaultTests.cs`, `Api/D09ExternalApiIntegrationTests.cs` (`Q07` 三进程 PG16 拆分角色、gRPC fail-closed、调度计划触发、L3 自动展开、210 Run 零饥饿 barrier、`ExecutionStage.Run` 与 `LeaseLost` 提交后观测)
- **运行命令**: `./scripts/verify-all.sh`
- **结果**: `PASS`
  - `csproj` 数量：`30`；凭据扫描：`0`；`--locked-mode` 还原与 Release 编译：`0 Warning(s), 0 Error(s)`
  - 测试汇总：`Unit` **111/111**, `Contract` **7/7**, `Fault` **30/30**, `Integration` **60/60**；合计 **`total: 208, failed: 0, succeeded: 208, skipped: 0`**
  - `Maguire.Host doctor`：`schemaVersion = 7`；PG16 残留测试库：`0`
- **未验目标硬件与长跑边界 (`NOT_RUN` / `BLOCKED`)**:
  - 多机独立集群（H2/H3/H4）、`D08` 1000→500 大规模集群参数、8h 大文件混跑、72h `W10`/`P18`、外部 `DotnetSpider` 基准（`W18`）、`D07` 云端 SSH DevWorker、`R13` PG 同步备库切换及外部 Docker 容器（Redis/RabbitMQ/Kafka/MinIO/SeaweedFS）均未在本机环境执行，保持 `NOT_RUN` / `BLOCKED`。

## WP11 & Tier-2 Audit Remediation（`Q01`–`Q12` / `ADR-0008` / `ADR-0009`）实测证据

- **ID**: `WP11`, `F09`, `Q01`–`Q12`, `ADR-0008`, `ADR-0009`
- **需求文档**: `TECHNICAL-SPEC.md` §1.1, §1.2 (`F09`), §2.4, §2.5, §3, §13.1, §13.2, §13.5, §16 (`WP11`); `docs/design/05-SPIDER-PACKAGE.md`, `09-OPERATION-API.md`, `10-IMPLEMENTATION-AND-ACCEPTANCE.md`; `docs/adr/ADR-0008-wp11-maguire-platform-architecture-and-sqlsugar.md`, `docs/adr/ADR-0009-tier2-audit-remediation-and-deterministic-delivery.md`
- **变更路径**:
  - 确定性 SDK 打包与冷缓存交付 (`Q01`): `Directory.Build.props`, `Directory.Build.targets`, `platform/Directory.Build.props`, `platform/Directory.Build.targets`, `scripts/pack-sdk.sh`, `scripts/verify-all.sh`, `platform/**/packages.lock.json`
  - Framework Tier-2 修复 (`Q02`–`Q10`): `src/Maguire.Hosting/Api/MaguireOpenControlEndpoints.cs`, `src/Maguire.Hosting/Plugins/Registry/AuthoritativePluginRegistry.cs`, `src/Maguire.Hosting/Server/MaguireRuntimeHostServices.cs`, `src/Maguire.Runtime/Observability/LogRedactor.cs`, `src/Maguire.Scheduling/ClusterResourceGovernor.cs`, `adapters/Maguire.Coordination.Redis/IRedisQuotaDatabase.cs`, `adapters/Maguire.Persistence.{PostgreSql,Sqlite}/*`, `host/Maguire.Host/HostWiring.cs`
  - Platform 独立 Solution (`platform/Maguire.Platform.slnx` · 严格 6 工程):
    - `platform/src/Maguire.Platform.Domain/` (`ManagedPlanBinding`, `AuthorizedDataSource` secret metadata)
    - `platform/src/Maguire.Platform.Application/` (`IDataSourceSecretService`, `IWebhookTransactionContext`, 原子 Webhook 事务与单调快照、`RunAndPlanManagementService` 计划/任务/域名/密钥引用校验)
    - `platform/src/Maguire.Platform.Infrastructure/` (`SqlSugarPlatformDbContext` PG `platform`/`ecommerce` schema 映射与 `CreateTransactionalClient()`, `SqlSugarPlatformRepository`, `SqlSugarEcommerceResultRepository`, `AesGcmDataSourceSecretService`, `MaguireSdkRuntimeGateway`)
    - `platform/src/Maguire.Platform.Api/` (DI 注册 `IDataSourceSecretService`)
    - `platform/solutions/Maguire.Platform.Solutions.Ecommerce/` (`EcommerceCatalogSpider` 可选 `SigningSecret`/`SecretRef`)
    - `platform/tests/Maguire.Platform.Tests/` (`PlatformUnitTests`, `PlatformLiveHostE2ETests` 含 `MAGUIRE_EXTERNAL_HOST_DLL`、PG16/SQLite 故障注入与乱序测试)
  - Platform 前端 (`platform/web/`): Vue 3 + TypeScript + Vite + `vxe-table` + `vxe-pc-ui`（移除 UI 模板硬编码密钥字段，补全 Plan 默认参数与 DataSource `secretRef`）
- **运行命令**:
  - `./scripts/verify-all.sh`
  - 独立目录验证（`/private/tmp/standalone-platform-test` + `MAGUIRE_EXTERNAL_HOST_DLL`）
- **实测结果（本机单机 / 多进程 / PG16 & SQLite 故障注入）**:
  - `Maguire.Framework.slnx`: 严格 30 `.csproj`、`--locked-mode` restore、Release build (`0 warnings / 0 errors`)、`Unit` (**116/116**) + `Contract` (**7/7**) + `Fault` (**43/43**) + `Integration` (**68/68**) = **`234/234`** 全过；`Maguire.Samples` (`resultsCommitted=3, outboxEventsEmitted=2, assetsCommitted=2, assetObjects=2`) 与 `Maguire.Host` (`schemaVersion=7`) 通过
  - `Q01` 跨目录确定性打包与冷缓存验证：工作区与 `/tmp` 无 `.git` 目录生成的 `Maguire.Abstractions.1.0.0.nupkg` (`sha512=88f7f4cbf817ba7361ee753e...`) 与 `Maguire.Sdk.1.0.0.nupkg` (`sha512=50b7a7167b0db419cda8c3e9...`) `cmp -s` 100% 逐字节一致；排除已有 `maguire.*` 的全新缓存目录下 `dotnet restore platform/Maguire.Platform.slnx --locked-mode` 通过
  - `platform/Maguire.Platform.slnx`: 严格 6 `.csproj`、零跨方案 `ProjectReference`、`--locked-mode` restore、Release build (`0 warnings / 0 errors`)、`Maguire.Platform.Tests` **7/7** 全通过（并在仓库外 `/private/tmp/standalone-platform-test` + `MAGUIRE_EXTERNAL_HOST_DLL` 独立运行 **7/7** 全通过）：
    1. RBAC 权限隔离与多租户隔离（403 / 0 行）
    2. SQLite Webhook 消费、价格变更历史、告警与 CSV/NDJSON 导出
    3. SQLite 故障注入（`BEFORE INSERT` `RAISE(ABORT)` 触发器）原子回滚 `platform_webhook_inbox`、`EventId` 原样重放成功、3 次重放去重、乱序 `200@10:00 -> 150@10:05 -> 200@09:55` 保持快照 `150` 与零伪告警、缺失/冲突 `tenantId` 拒绝
    4. PG16 故障注入（`CHECK (price < 0)` 约束）原子回滚 `platform.webhook_inbox`、`EventId` 原样重放成功、3 次重放去重与乱序 `150` 快照保护
    5. 计划跨租户隔离（403/404）、空尝试列表任务重放拒绝（403/404）、未授权域名拒绝（403）、AES-GCM 密钥保护与启动时注入
    6. 真实 `Maguire.Host` + PG16 + `Maguire.Platform.Api` 全链路（含计划触发执行、Platform 断开期间 Host 独立跑完及 Platform 原端口重启后 Outbox 补投对账）
    7. PG16 `platform.*` / `ecommerce.*` schema 严格隔离校验（`public` 下零 `platform_*`/`ecommerce_*` 表，零读写 `runtime.*`/`frontier.*`/`cluster.*`/`assets.*`/`events.*`）
  - `platform/web/`: `vue-tsc --noEmit && vite build` 0 错误通过（571 模块）；PostgreSQL 残留 `maguire_*` 测试库：`0`
- **待所有者裁决与未测边界 (`BLOCKED` / `NOT_RUN`)**:
  - **独立 Git 仓库物理拆分** 与 **Vben Admin 壳框架集成** 保持 `Owner Decision Pending`（`ADR-0008`），不擅自篡改 `TECHNICAL-SPEC.md`。
  - 浏览器端到端交互 UI 测试、远程 GitHub Actions CI、H2/H3/H4 多物理机集群、`D07` 云端 SSH DevWorker、`R13` PG 同步备库切换、8h/72h 长跑及外部 Docker 容器（Redis/RabbitMQ/Kafka/MinIO/SeaweedFS）保持 `NOT_RUN` / `BLOCKED`。

## Round-3 权威一致性、密钥库与 Platform 收口（`ADR-0010`）实测证据

- **ID**: `P0-1`, `P0-2`, `P0-3`, `P0-4`, `P1-1`, `P1-2`, `P1-3`, `P1-4`, `ADR-0010` (Schema V8)
- **需求文档**: `TECHNICAL-SPEC.md` §5, §8, §11–§13; `docs/adr/ADR-0010-round3-incarnation-fencing-secret-vault-and-retry-authority.md`; `docs/evidence/first-principles-SKILL.md`
- **关键变更**:
  - **Framework / SDK (`Schema V8`)**: `cluster.partition.owner_incarnation` 与旧代次原子吊销/提交围栏 (`P0-1`)；统一 `RetryPolicy.None` (`max_attempts=1`) 失租/恢复/定时根任务边界、封口空 Run 写入拦截与跨批租户公平游标 (`P0-2`)；`ITenantSecretVault` (`AesGcmTenantSecretVault` + `runtime.tenant_secret`)、`PUT /v1/secrets/{secretRef}`、`RemoteMaguireClient.PutSecretAsync` 与 `SpiderContext.ResolveSecretAsync` (`P0-3`)；`--partitions`、`TryGetRunIdempotencyAsync`、`LogRedactor` 多行/无 `FROM` SQL 脱敏、观察缓存游标轮转及 `R08`/`D08`/`D11` 确定性门禁修复 (`P1-2`, `P1-3`, `P1-4`)。
  - **Platform & 交付**: `scripts/verify-all.sh` 移除 `$HOME/.nuget/packages` 删除副作用（Steps 4–8 沿用当前环境的第三方 NuGet 缓存，Steps 9–12 在隔离 `NUGET_PACKAGES` 目录对 `maguire.*` 执行冷缓存验证）；`DataSourceGovernanceService` / `RunAndPlanManagementService` / `MaguireSdkRuntimeGateway` / `EcommerceCatalogSpider` 强制 `AuthorizedDataSource` 绑定、拒收明文 `signingSecret`、仅持久化 `secretRef` 并在执行前注入加密 Vault (`P0-3`, `P1-3 #3`)；`AlertAndWebhookIngestionService` 严格校验 `sku`/`price`/`collectedAtUtc`/`inStock`/`currency` (`P0-4`)；`SqlSugarEcommerceResultRepository` PostgreSQL `pg_advisory_xact_lock` 新 SKU 并发串行化 (`P1-1`)；`SqlSugarPlatformDbContext` 旧 `public.platform_*`/`public.ecommerce_*` 自动迁移至 `platform.*`/`ecommerce.*` (`P1-3 #5`)。
- **已运行实测结果**:
  - `Maguire.Framework.slnx`: 严格 30 `.csproj`、`--locked-mode` restore、Release build (`0 warnings / 0 errors`)、`Unit` (**116/116**) + `Contract` (**7/7**) + `Fault` (**51/51**) + `Integration` (**74/74**) = **`248/248`** 全过；`Maguire.Host` `schemaVersion = 8`。
  - `platform/Maguire.Platform.slnx`: 严格 6 `.csproj`、零跨方案 `ProjectReference`、独立会话 `NUGET_PACKAGES` `--locked-mode` restore & Release build (`0 warnings / 0 errors`)、`Maguire.Platform.Tests` **`9/9`** 全过（含仓库外 `/private/tmp/standalone-platform-check` + `MAGUIRE_EXTERNAL_HOST_DLL` **`9/9`** 全过）：覆盖 PG16 2.7s 断线补投 7 事件 + 7 资产对账 + 全库零明文密钥扫描（`>= 40` 任务、`>= 1` 计划、`>= 1` Vault 密文行）、PG16 & SQLite 缺价/负价拒绝、PG16 同 SKU 并发（2 并发 + 8 并发 burst 零 `23505`）以及 `public.*` 升级迁移验证。
- **待所有者裁决与未测边界 (`BLOCKED` / `NOT_RUN`)**:
  - `WP11`/`F09` 目标全量门禁列保持 `BLOCKED`（独立 Git 仓库与 Vben Admin 壳框架待所有者裁决）；跨平台冷构建、浏览器交互 UI E2E、H2/H3/H4 集群、`D07` 云端 SSH、`R13` 同步备库切换、8h/72h 长跑及外部 Docker 中间件保持 `NOT_RUN` / `BLOCKED`。

## Round-4 权威围栏、编译元数据与 Platform P1 边界收口（`ADR-0011`）实测证据

- **ID**: `P0-1A`, `P0-1B`, `P0-2`, `P1` 时间/引用/共存迁移, `ADR-0011` (Schema V9)
- **需求文档**: `TECHNICAL-SPEC.md` §5, §8, §11–§13; `docs/adr/ADR-0011-round4-claim-rebalance-fencing-and-compiled-operation-metadata.md`; `docs/evidence/first-principles-SKILL.md`
- **关键变更**:
  - **Framework / SDK (`Schema V9`)**:
    - `P0-1A` / `P0-1B`：`PostgresFrontierStore` / `SqliteFrontierStore` 在 `ClaimAsync` 与 `ClaimFencedAsync` 统一校验 `(worker.state == Active && worker.incarnation == request.Worker.Incarnation)` 及分区 `owner_incarnation`（拒绝时零副作用）；`RebalanceCoordinator` 与 `PostgresClusterCoordinator` 在每次交接阶段传递并校验 `expectedEpoch`、`source_incarnation`/`source_epoch`/`target_incarnation`，换代注册自动 `Aborted` 陈旧交接记录且恢复重放不再污染新分区。
    - `P0-2`：持久化并校验编译期 `[SpiderOperation(IsOpenApi, IsRetryable)]` 元数据至 `runtime.plugin_version.operations_metadata_json`；`PostgresTriggerStore` / `SqliteTriggerStore` 在触发事务内锁住实际选定版本 fail-closed 校验元数据和公开性，并将 `!IsRetryable` 统一写为 `max_attempts = 1` / `RetryPolicy.None`。
  - **Platform & 交付闭环**:
    - `AlertAndWebhookIngestionService`：`collectedAtUtc` 收窄为严格 RFC 3339 / ISO-8601（强制显式 `T` 分隔符与 `Z` 或 `±HH:mm` 时区偏移，`DateTimeStyles.RoundtripKind` -> `ToUniversalTime()`），在 `ExecuteWebhookTransactionAsync` 之前拒绝 `"12/18/2026 10:05:00"` 与无时区时间戳。
    - `RunAndPlanManagementService`：统一 `LaunchRunAsync`、`SubmitTasksAsync`（强制校验 `ManagedRunBinding.DataSourceId`）与 `CreatePlanAsync` 的输入校验，要求 caller 提供的 `secretRef` 与绑定 `AuthorizedDataSource.SecretRef` 精确一致并在写 Vault / 建计划 / 提交任务前完成密钥解密校验。
    - `SqlSugarPlatformDbContext`：PostgreSQL `EnsureInitializedAsync` 在单事务内对 `public.*` 与已存在 `<schema>.<table>` 执行预检与原子对账（空目标替换迁入、空旧表清理、双非空校验列集合与 `EXCEPT` 零差异否则回滚并抛出 `InvalidOperationException`）。
    - `PlatformLiveHostE2ETests` & `scripts/verify-all.sh`：修正解码字段为 `TaskSpecJsonCodec` 的 `inputBytes` 并强制 `decodedTaskInputsCount == taskCount`（`>= 40` 条任务，实际运行 `>= 42` 条，100% 解码覆盖 + 移位 Base64 正对照）；显式传递共享持久化 `MAGUIRE_SECRET_MASTER_KEY` / `--secret-master-key` 实测 `api` (`PUT /v1/secrets/{secretRef}`) + `coordinator` + `worker` 三进程拆分部署及 Host 重启解密；`scripts/verify-all.sh` 对 `psql` 残留库检查采用 `MAGUIRE_TEST_PG_{HOST,PORT,USER}` 并显式校验退出码；NuGet 隔离边界明确区分（Steps 4–8 复用当前环境第三方缓存，Steps 9–12 在会话隔离 `NUGET_PACKAGES` 对 `maguire.*` 执行冷缓存验证）。
- **已运行实测结果**:
  - `Maguire.Framework.slnx`: 严格 30 `.csproj`、`--locked-mode` restore、Release build (`0 warnings / 0 errors`)、`Unit` (**116/116**) + `Contract` (**7/7**) + `Fault` (**55/55**) + `Integration` (**83/83**) = **`261/261`** 全过；`Maguire.Host` `schemaVersion = 9`；确定性包 `Maguire.Abstractions.1.0.0.nupkg` (`sha512=966d7132...`) 与 `Maguire.Sdk.1.0.0.nupkg` (`sha512=47e19b5a...`) 跨目录（无 `.git`）逐字节一致。
  - `platform/Maguire.Platform.slnx`: 严格 6 `.csproj`、零跨方案 `ProjectReference`、隔离 `NUGET_PACKAGES` 冷 `maguire.*` `--locked-mode` restore & Release build (`0 warnings / 0 errors`)、`Maguire.Platform.Tests` **`11/11`** 全过（含仓库外独立目录 + `MAGUIRE_EXTERNAL_HOST_DLL` **`11/11`** 全过）；`platform/web` `vue-tsc --noEmit && vite build` `571` 模块 0 错误；PG16 残留 `maguire_*` 库：`0`。
- **待所有者裁决与未测边界 (`BLOCKED` / `NOT_RUN`)**:
  - 独立 Git 仓库物理拆分与 Vben Admin 壳框架集成待所有者裁决（`ADR-0008`，故 `WP11`/`F09` 目标全量门禁列保持 `BLOCKED`）。
  - 跨平台冷构建、远程 GitHub Actions CI、浏览器交互 UI E2E、`D07` 云端 SSH DevWorker、真实 Redis/RabbitMQ/Kafka/MinIO/SeaweedFS 容器集群、H2/H3/H4 裸机集群、`R13` 同步备库切换、8h/72h 长跑及 W/P 目标硬件性能指标均未在本机执行，继续保持 `NOT_RUN` / `BLOCKED`。

## Round-5 集群统一权威、并发迁移锁、单一数据源绑定与门禁收口（`ADR-0012`）实测证据

- **ID**: `§2` `P0`, `§3` `P0-2`, `§4` `P1`, `§5.1`–`§5.3` `P1`, `§6` `P02`/脚本卫生, `ADR-0012` (Schema V9)
- **需求文档**: `TECHNICAL-SPEC.md` §5, §8, §11–§13; `docs/adr/ADR-0012-round5-cluster-authority-and-strict-metadata.md`; `docs/evidence/first-principles-SKILL.md`
- **关键变更**:
  - **Framework / SDK (`Schema V9`)**:
    - `PostgresClusterCoordinator` & `PostgresFrontierStore`：强制要求 `cluster.worker` 已注册且代次匹配；普通存储端口与围栏端口统一执行 `IsClusterAuthorityActiveAsync` 分区权威校验（拒绝未注册节点、非当前 owner、交接后旧 owner 及落后代次且零副作用）；`runtime.task` 持久化 `lease_partition_epoch`（Schema V9），在 `RenewLeasesAsync` / `ReleaseOrFailAsync` / `CommitBatchAsync` / `CommitBatchFencedAsync` 校验 `t.lease_partition_epoch == cp.owner_epoch` 以消除 `A -> B -> A` 分区返回 ABA 漏洞；`ClaimCoreAsync` 在 `UPDATE runtime.task` 内重验活体 `cp.lease_until > clock_timestamp()` 与 `@fenced_owner_epoch`；`CommitBatchCoreAsync`（普通及围栏提交）、`ReleaseOrFailAsync` 与 `RenewLeasesAsync` 在获取全部 `FOR SHARE`/`FOR UPDATE` 行锁后通过 `SELECT clock_timestamp();` 重验任务与分区 `lease_until > authoritativeNowAfterLocks` 才执行任何写入，锁等待跨分区过期后 100% 拒绝且零副作用（含混合分区批处理与 `pg_blocking_pids` 实测回归）。
    - `PostgresClusterCoordinator` 再平衡恢复区分切主前与切主后状态并清理/恢复中间态分区，拒绝未注册目标接管（永不写 `owner_incarnation = 0`），`AdvanceRebalanceAsync` 在任何 `UPDATE` 前校验参数与日志一致，在切主前阶段（`Draining`、`Checkpointed`、`Expired`）严禁传入切主参数且仅更新 `status`，确保所有权切换严格且仅发生一次于 `OwnerTransferred`/`Fenced`。
    - `PostgresTriggerStore` / `SqliteTriggerStore` / `AuthoritativePluginRegistry`：严格校验 `operations_metadata_json` 完整架构（含显式布尔 `isOpenApi`、`isRetryable`，拒绝 `"spiderId": null`、重复 `(spiderId, operationId)` 与通配/限定 `operationId` 歧义），残缺或损坏记录 fail-closed 并回填修复。
    - `HierarchicalDrrSchedulerTests`：`[CollectionDefinition("SequentialPerformanceGates", DisableParallelization = true)]` 串行隔离评测，保持 `100,000 admissions/s` 与 `p99 <= 1 ms` 门槛不降级。
  - **Platform & 交付脚本**:
    - `SqlSugarPlatformDbContext` & `SqlSugarEcommerceResultRepository` & `SqlSugarPlatformRepository`：PostgreSQL `EnsureInitializedAsync` 先取 `pg_advisory_xact_lock('maguire.platform.schema_migration.v2')` 并创建目标 schema 命名空间，再在任何 `COUNT(*)`/`EXCEPT`/表 DDL 之前按 `(schema, table)` 确定性顺序对全部受影响 `public.*` 与 `<schema>.*` 获取 `LOCK TABLE ... IN ACCESS EXCLUSIVE MODE`；校验 `pg_index.indisprimary` 主键约束、完整 CLR→PG 列类型映射（`bigint`/`integer`/`smallint`/`boolean`/`numeric(p,s)`/`double precision`/`timestamp`/`text`/`varchar(N)`）、可空性、`datetime_precision >= 6`（对旧表及仅有目标表时的 `TIMESTAMP(0)`/`TIMESTAMPTZ(0)`/`TIMESTAMP(3)` 均拒迁并回滚）与双向主键冲突；对 `TIMESTAMPTZ`（精度 6）旧表或已存在目标表在事务内通过 `AT TIME ZONE 'UTC'` 无损转换为规范 `timestamp(6) without time zone`（或跨表 `EXCEPT`/`INSERT` 投影）；仓储写入统一通过 `ToStorageUtcTimestamp`（`DateTimeKind.Unspecified` 微秒 UTC）并在 `SqlSugarPlatformDbContext` PostgreSQL `AopEvents.OnExecutingChangeSql` 将 `DateTime`/`DateTimeOffset` 参数绑定为 `DbType.DateTime2`（映射 Npgsql OID `1114` `timestamp without time zone`），在 `EnableLegacyTimestampBehavior=false` 与 `true` 下均彻底消除 PG 会话 `TimeZone='Asia/Shanghai'` 隐式转换偏移；回读与乱序比较通过 `NormalizeToUtc` 将 `DateTimeKind.Local` 经 `.ToUniversalTime()` 归算为 UTC；空目标采用 `INSERT ... SELECT` 保留目标 DDL 约束，无冲突则非破坏性 `INSERT` 合并并校验 `unmigrated == 0` 后再清理旧表；缺表 `InitTables` 与角色初始化串行化于 `schema_bootstrap.v2`。
    - `PlatformApiEndpoints` & `RunAndPlanManagementService` & `AlertAndWebhookIngestionService`：通过 `UsePlatformStrictJsonValidation`（及 `ReadStrictJsonAsync<T>`、`/webhooks/maguire`）同时覆盖前置读取与下游 Minimal API 参数绑定阶段异常（`!ctx.Response.HasStarted`），超过 `16,777,216` 字节统一返回 `413 Payload Too Large` RFC 7807 `ProblemDetails`（零 `500`、零写入）；在 ASP.NET Core DTO 绑定之前解析并递归校验所有 `/api/platform/v1/**` 写接口原始 JSON（Webhook 在 HMAC 验签后校验），拒绝顶层、数组项（`tasks[0]`）、`input` 及任意嵌套对象中的大小写重复键（HTTP 400、零写入）；`LaunchRunAsync`、`SubmitTasksAsync`、`CreatePlanAsync` 强制单一绑定 `DataSourceId` 并规范化传出任务 `SourceId`。
    - `PlatformLiveHostE2ETests` & `PlatformUnitTests` & `D02DownloaderIntegrationTests`：正式纳入 PG16 `race.log` 并发写空目标/写旧表/冲突更新与并行初始化（轮询 `pg_locks` `AccessExclusiveLock` 等待）、缺目标表 CLR 全基础类型迁移正负对照（含 `2_147_483_648L` 写回与 SqlSugar 读回）、真实 `Platform.Api` 进程与进程内 `EnableLegacyTimestampBehavior == false` 直接仓储跨 `Asia/Shanghai`/`UTC` 下的 `NATIVE` / `TIMESTAMP` / `TIMESTAMPTZ` 迁移 + `collectedatutc::text` 实落库核验 + 3 步乱序微秒 Webhook 逐事件核验（`190@10:59:55Z -> 150@.400Z -> 150@.200Z -> 120@1.800Z`）、仅有目标表时的精度拒迁与 `TIMESTAMPTZ` 转换、`TIMESTAMP(0)`/`TIMESTAMPTZ(0)`/`TIMESTAMP(3)` 拒迁保护、`16,777,216`（400）与 `16,777,217`（`Content-Length` 及 chunked 无头模式 413 零写入）边界、HTTP 绑定前信封/顶层/计划/Webhook 大小写重复键双顺序 400 零增量、PG16 `platform.alert_incidents` 晚失败回滚与同 `EventId` 重投恢复、Run-3 `events.outbox` (`delivery_state = 1`) 与 `platform.webhook_inbox` / `ecommerce.product_snapshot` / `assets.reference` 双向零差集 `7 == 7` 对账，以及 `D02` 跨租户 Cookie 隔离显式状态/拒绝数校验与过期签名 `401` 负例。
    - `scripts/verify-all.sh`, `scripts/pack-sdk.sh`, `scripts/verify-wp*.sh`：始终按活动 `dotnet` 11 实体目录覆盖 `DOTNET_ROOT` / `DOTNET_ROOT_ARM64`（并 `unset DOTNET_ROOT_X64`）；`verify-all.sh` 强制检出 `psql` 否则阻断退出 `1`；清理全仓 45 处末尾多余空行使 `git diff --cached --check` 零告警。
- **已运行实测结果**:
  - `Maguire.Framework.slnx`: 严格 30 `.csproj`、`--locked-mode` restore、Release build (`0 warnings / 0 errors`)、`Unit` (**116/116**) + `Fault` (**62/62**) + `Contract` (**7/7**) + `Integration` (**120/120**) = **`305/305`** 全过；`Maguire.Host` `schemaVersion = 9`；跨目录（无 `.git`）确定性打包 `Maguire.Abstractions.1.0.0.nupkg` 与 `Maguire.Sdk.1.0.0.nupkg` 逐字节一致。
  - `platform/Maguire.Platform.slnx`: 严格 6 `.csproj`、零跨方案 `ProjectReference`、隔离 `NUGET_PACKAGES` 冷 `maguire.*` `--locked-mode` restore & Release build (`0 warnings / 0 errors`)、`Maguire.Platform.Tests` **`36/36`** 全过；`platform/web` `vue-tsc --noEmit && vite build` `571` 模块 0 错误；PG16 残留 `maguire_*` 库：`0`。
- **待所有者裁决与未测边界 (`BLOCKED` / `NOT_RUN`)**:
  - 独立 Git 仓库物理拆分与 Vben Admin 壳框架集成待所有者裁决（`ADR-0008`，故 `WP11`/`F09` 目标全量门禁列保持 `BLOCKED`）。
  - 跨平台冷构建、远程 GitHub Actions CI、浏览器交互 UI E2E、`D07` 云端 SSH DevWorker、真实 Redis/RabbitMQ/Kafka/MinIO/SeaweedFS 容器集群、H2/H3/H4 裸机集群、`R13` 同步备库切换、8h/72h 长跑及 W/P 目标硬件性能指标均未在本机执行，继续保持 `NOT_RUN` / `BLOCKED`。

## 全仓审查整改（Batch 1–3 / `P0` #1–#11 & `P1` #12–#30 & `P2` / `ADR-0013` Schema V10）实测证据

- **ID**: `P0` #1–#11, `P1` #12–#30, `P2`, `ADR-0013` (Schema V10)
- **需求文档**: `TECHNICAL-SPEC.md` §5, §8, §9–13; `docs/adr/ADR-0013-full-audit-security-delivery-and-platform-hardening.md`; `docs/evidence/first-principles-SKILL.md`
- **关键变更（Batch 3 · Platform & Vue 3 控制台收口）**:
  - **跨租户与 RBAC 隔离 (`P0` #10, #11; `P1` #23, #24, #25)**:
    - `SpiderArtifactService`: `DeploySpiderAsync` 阻断顺序跨租户同 `SourcePath` / `PackageId` 覆盖；`ControlSpiderVersionAsync` 与 `GetSpiderOperationsAsync` 先查 Platform DB 校验租户归属后再放行至 `IRuntimeControlGateway`（未注册返回 `404`、跨租户返回 `403` 且零调用 Runtime）；`ListSpidersAsync` 仅返回当前租户已登记制品。（注：不可读包 fail-closed 预检、不可变快照与并发首次部署原子预留于 Round-9 `ADR-0014` 补全。）
    - `AlertAndWebhookIngestionService`: `CreateAlertRuleAsync` 阻止顺序跨租户同 `RuleId` 覆盖；`RegisterSubscriptionAsync` 严禁将明文 `webhookSecret` 作为 `secretRef` 传给 Runtime，外部地址缺失 `SecretRef` 返回 `400`，平台回调路径缺省 `SecretRef` 时自动将 `webhookSecret` 加密写入 `ITenantSecretVault` (`"platform-webhook-signing"`)。（注：双库并发首写竞态、精确可信回调源校验与保留 `platform-webhook-signing` 显式引用防护于 Round-9 `ADR-0014` 补全。）
    - `PlatformPermission` / `PlatformRolePermissions` / 各读控服务：`ClusterObserve`、`DataSourcesRead`、`SpidersRead`、`RunsRead`、`AlertsRead` 仅授予 `PlatformAdmin` 与 `TenantOperator`，`BusinessAnalyst` 访问全部管理/集群/告警读接口均返回 `403`（仅保留商品查询与导出）；`DrainWorkerAsync` 仅限 `PlatformAdmin`。
    - `RunAndPlanManagementService`: `LaunchRunAsync`、`SubmitTasksAsync`、`CreatePlanAsync` 校验 `AuthorizationScope` 必须为 `tenant:<tenantId>` 或 `tenant:<tenantId>:*`（缺省自动规范化），跨租户伪造 scope 在写 Vault / Runtime 前即返回 `403`。
  - **Webhook 抗重放、`SpiderId` 规则过滤、SQLite 并发与网关映射 (`P1` #26, #27, #28)**:
    - `IngestSignedWebhookAsync` 增加 5 分钟时间窗校验（支持秒/毫秒时间戳，超窗/过期/非数字返回 `401`）与 `AlertRule.SpiderId` 精准过滤。
    - `SqlSugarPlatformDbContext` / `SqlSugarPlatformRepository` / `SqlSugarEcommerceResultRepository`: SQLite 启用 `PRAGMA journal_mode=WAL; PRAGMA busy_timeout=5000;`、全写操作统一经 `SqliteWriteGate` 串行化，双引擎创建 `LOWER(username)` 唯一索引并将并发重名冲突映射为 `409 Conflict`。
    - `MaguireSdkRuntimeGateway`: 非法 `RunId`/`GlobalTaskId` 统一抛 `PlatformValidationException` (`400`)，补全 `ListSpidersAsync`、`StreamRunEventsAsync`、`GetMonitoringOverviewAsync` 的 `MaguireApiException` (`401/403/404/409/400/422`) 与 `TryGetProperty` 防御。
  - **CSV 公式防注入、Keyset 导出、P2 与前端修复 (`P1` #29, #30; `P2`)**:
    - `BusinessResultQueryAndExportService.EscapeCsv` 对以 `=`, `+`, `-`, `@`, `\t`, `\r`（含前导空格）开头的文本列加单引号前缀转义；`StreamProductsForExportAsync` 改用 `sku > @lastSku` keyset 游标分批流式导出。
    - `HmacBearerTokenService` 往返保留真实 `DisplayName`；`PlatformAuthService.LoginAsync` 对不存在用户执行等代价哑元 PBKDF2 校验；`PlatformApiEndpoints` `/runs/{id}/events` 支持 `Last-Event-ID` 请求头、多行 `data:` 拆行输出及 `200` 前鉴权。
    - `platform/web/src/`: `DataSourcesView.vue` / `client.ts` 增加 `signingSecret` 密码输入与 `SecretRef` 状态展示；`EcommerceProductsView.vue` 增加 `minPrice`/`maxPrice`/`inStock` 筛选、分页大小/翻页控件与 `首次采集`/`历史补报 (乱序)` 区分；`AlertsAndAuditView.vue` 渲染告警规则表并动态生成 `window.location.origin` Webhook 地址；`client.ts` 加固 SSE `\r\n`/`\r`/注释行/EOF flush 及延迟 `URL.revokeObjectURL`。
    - `LocalObjectStore.ComputeDirectoryUsageBytes`: 排除暂存 sidecar `.meta.part` 以匹配已提交 `.maguire.meta.json`，消除 8 KiB 上限并发写入竞态。
- **已运行实测结果 (`./scripts/verify-all.sh` 13/13 全过)**:
  - `Maguire.Framework.slnx`: 严格 30 `.csproj`、`--locked-mode` restore、Release build (`0 warnings / 0 errors`)、`Unit` (**139/139**) + `Contract` (**8/8**) + `Fault` (**62/62**) + `Integration` (**129/129**) = **`338/338`** 全过；`Maguire.Samples` (`resultsCommitted=3, outboxEventsEmitted=2, assetsCommitted=2, assetObjects=2`) 与 `Maguire.Host` (`schemaVersion = 10`) 通过；跨目录（无 `.git`）确定性打包 `Maguire.Abstractions.1.0.0.nupkg` (`sha512=c9375cc86b73eaad84301bd7...`) 与 `Maguire.Sdk.1.0.0.nupkg` (`sha512=7f8fe6013b766f3714367b32...`) 逐字节一致。
  - `platform/Maguire.Platform.slnx`: 严格 6 `.csproj`、零跨方案 `ProjectReference`、隔离 `NUGET_PACKAGES` 冷 `maguire.*` `--locked-mode` restore & Release build (`0 warnings / 0 errors`)、`Maguire.Platform.Tests` **`41/41`** 全过；`platform/web` `vue-tsc --noEmit && vite build` `571` 模块 0 错误；PG16 残留 `maguire_*` 库：`0`。
- **待所有者裁决与未测边界 (`BLOCKED` / `NOT_RUN`)**:
  - 独立 Git 仓库物理拆分与 Vben Admin 壳框架集成待所有者裁决（`ADR-0008`，故 `WP11`/`F09` 目标全量门禁列保持 `BLOCKED`）。
  - 跨平台冷构建、远程 GitHub Actions CI、浏览器交互 UI E2E、`D07` 云端 SSH DevWorker、真实 Redis/RabbitMQ/Kafka/MinIO/SeaweedFS 容器集群、H2/H3/H4 裸机集群、`R13` 同步备库切换、8h/72h 长跑及 W/P 目标硬件性能指标均未在本机执行，继续保持 `NOT_RUN` / `BLOCKED`。

## Round-9 对抗性安全、投递围栏、L3 向后兼容、单主许可与原子发布收口（`ADR-0014`）实测证据

- **ID**: Round-8 `P0` (`A`–`H`) & `P1` (`I`–`J`) + `#7`, `ADR-0014` (Schema V10 additive `claim_epoch`)
- **需求文档**: `TECHNICAL-SPEC.md` §7–13; `docs/adr/ADR-0014-round9-adversarial-security-fencing-and-format-closure.md`; `docs/evidence/first-principles-SKILL.md`
- **关键变更**:
  - **Framework (`Items A, B, F, G, H, I, J` + `#7`)**:
    - `PostgresDeliveryStore` / `SqliteDeliveryStore` / `OutboxDispatcher`：订阅 `ON CONFLICT ... WHERE tenant_id = EXCLUDED.tenant_id` 原子归属校验（`A`）；删除全部 JSON 载荷 `tenantId` 推导并在入队/读取事务内以 `runtime.run.tenant_id` 为唯一权威（`B`）；`events.outbox` / `events_outbox` 新增 `claim_epoch` 租约代次围栏，杜绝过期投递者将 `Succeeded` 回退为 `RetryWait`（`F`）。
    - `L3TaskLayouts` / `L3SegmentReader`：`PackedSpecPage` V2 显式负魔数（`0xD0535032`）+ 版本字节 `2` 区分，100% 兼容存量 V1 不可变冷段（`G`）。
    - `LocalResourceGovernor` / `ClusterResourceGovernor` / `RequestExecutor` / `MeteredMultipartDownloaderTransport` / `PlaywrightBrowserTransport` / `MaguireOpenControlEndpoints`：Stage 与 HTTP 信号量独立隔离、`TransportContext.TryTakePreAcquiredPrimaryPermit` 真单主移交确保 `MaxConcurrency = 1` 下分片/重定向/子资源顺序准入无自锁（`H`），控制面与数据面策略作用域键统一（`I`）。
    - `LocalObjectStore` / `WorkerExecutionLoop`：不可变版本化 `.blob` + 单次原子元数据指针替换与全程容量预留（`J`）；槽异常原子计数与回调（`#7`）。
  - **Platform (`Items C, D, E` + Lockfile Sync)**:
    - `SqlSugarPlatformRepository` / `AlertAndWebhookIngestionService` / `DataSourceGovernanceService` (`C`)：`UpsertAlertRuleAsync`、`UpsertDataSourceAsync`、`UpsertSpiderArtifactAsync` 全部改为双库（PG16 `platform.*` / SQLite `platform_*`）单语句原子 `INSERT ... ON CONFLICT (<pk>) DO UPDATE ... WHERE tenantid = EXCLUDED.tenantid`（保留 `createdatutc`，`rows == 0` 抛 `PlatformForbiddenException` 并保证败者零成功审计）；新增 `TryReserveDataSourceOwnershipAsync` / `ReleaseDataSourceReservationIfUncommittedAsync` 在调用 Runtime 前原子锁占新建 `DataSourceId`。
    - `SpiderArtifactService` / `SqlSugarPlatformRepository` (`D`)：`DeploySpiderAsync` 前置执行 `InspectAndFreezeImmutablePackageOrThrowAsync`，复制/封存为 Platform 托管不可变 `.spider` 快照并校验 `spider.json`（`packageId`、`version`、`spiders[].id`）与规范 SHA-256 摘要，缺失/损坏包以 `PlatformValidationException` fail-closed（零 DB 写、零 `InstallSpiderAsync` 调用）；新增 `ReserveSpiderPackageVersionAsync`（PG16 `pg_advisory_xact_lock` / SQLite `SqliteWriteGate` 事务）在调用 `InstallSpiderAsync(frozenArchivePath, ...)` 前原子占位并阻断跨租户同包新版本/并发首写抢注，安装失败自动回滚占位并校验返回身份与摘要。
    - `AlertAndWebhookIngestionService` / `Program.cs` / `PlatformApiConfiguration` (`E`)：注入 `trustedCallbackUrisProvider`（由 `Platform:PublicBaseUrl` / `MAGUIRE_PLATFORM_PUBLIC_URL` 与 Kestrel 绑定 `IServerAddressesFeature.Addresses` 解析）；`IsTrustedPlatformWebhookDestination` 对未配置回调 URI 默认 fail-closed，严格校验 `(Scheme, IdnHost, Port)`、空 `Query`/`Fragment`/`UserInfo` 与精确 `AbsolutePath == "/api/platform/v1/webhooks/maguire"`；对缺省 `SecretRef` 及显式保留引用（`"platform-webhook-signing"`、`platform-webhook*`、`platform:*`）均先校验可信目标再写入 Vault 或拒绝（零 Vault / 订阅调用）。
    - `platform/**/packages.lock.json`：按确定性重新打包的 `Maguire.Abstractions.1.0.0.nupkg` / `Maguire.Sdk.1.0.0.nupkg` 完成隔离冷缓存 `--force-evaluate` 同步并锁定还原。
- **已运行实测结果 (`./scripts/verify-all.sh` 13/13 全过 + 仓外独立 Platform 复跑全过)**:
  - `Maguire.Framework.slnx`: 严格 30 `.csproj`、`--locked-mode` restore、Release build (`0 warnings / 0 errors`)、`Unit` (**141/141**) + `Contract` (**8/8**) + `Fault` (**62/62**) + `Integration` (**139/139**) = **`350/350`** 全过；`Maguire.Samples` (`resultsCommitted=3, outboxEventsEmitted=2, assetsCommitted=2, assetObjects=2`) 与 `Maguire.Host` (`schemaVersion = 10`) 通过；跨目录（无 `.git`）确定性打包 `Maguire.Abstractions.1.0.0.nupkg` (`sha512=9d16c4a97e6d00947b4b66b3...`) 与 `Maguire.Sdk.1.0.0.nupkg` (`sha512=189d3e6bbc14fd547873772b...`) 逐字节一致。
  - `platform/Maguire.Platform.slnx`: 严格 6 `.csproj`、零跨方案 `ProjectReference`、隔离 `NUGET_PACKAGES` 冷 `maguire.*` `--locked-mode` restore & Release build (`0 warnings / 0 errors`)、`Maguire.Platform.Tests` **`46/46`** 全过（含 SQLite & PG16 `L8_RuleRace` `pg_locks` 等待与 live HTTP、DataSource 首写竞态、`L8_PreInstall` 非法/跨租户新版本/并发首部署/TOCTOU 与 `L8_Destination` 校验；仓外独立复制目录 + `MAGUIRE_EXTERNAL_HOST_DLL` **`46/46`** 全过）；`platform/web` `vue-tsc --noEmit && vite build` `571` 模块 0 错误；PG16 残留 `maguire_*` 库：`0`。
- **待所有者裁决与未测边界 (`BLOCKED` / `NOT_RUN`)**:
  - 独立 Git 仓库物理拆分与 Vben Admin 壳框架集成待所有者裁决（`ADR-0008`，故 `WP11`/`F09` 目标全量门禁列保持 `BLOCKED`）。
  - 跨平台冷构建、远程 GitHub Actions CI、浏览器交互 UI E2E、`D07` 云端 SSH DevWorker、真实 Redis/RabbitMQ/Kafka/MinIO/SeaweedFS 容器集群、H2/H3/H4 裸机集群、`R13` 同步备库切换、8h/72h 长跑及 W/P 目标硬件性能指标均未在本机执行，继续保持 `NOT_RUN` / `BLOCKED`。


## 最终生产宿主适配器、MQ 缺失 EventId DLQ、gRPC 数据面闭环与物理双独立 Git 仓拆分（`ADR-0015`）实测证据

- **ID**: `HostWiring` 四可选适配器 & `appsettings.json` (`P1`), `Q-05` MQ Missing EventId -> DLQ (`P2`), `Q-07` gRPC Data-Plane (`P2`), `ADR-0008` / `ADR-0015` 物理双 Git 仓拆分
- **需求文档**: `TECHNICAL-SPEC.md` §1.1, §2.1–2.4, §11.3, §12.4, §13.5, §16; `docs/adr/ADR-0008-wp11-maguire-platform-architecture-and-sqlsugar.md`; `docs/adr/ADR-0015-optional-host-adapters-grpc-dataplane-mq-dlq-and-two-repo-split.md`
- **关键变更**:
  - **`HostWiring` 剩余 4 适配器与 `IConfiguration` (`appsettings.json`) 绑定**:
    - 新增 `HostConfigurationLoader` 与 CLI `--config` / `MAGUIRE_CONFIG_FILE` / `appsettings.json` 加载（支持 `${ENV_VAR}` 占位符展开，优先级：显式 CLI 参数 > `MAGUIRE_*` 环境变量 > `appsettings.json` `"Maguire"` 节 > 默认值），对齐并扩展 `deploy/config/appsettings.sample.json` 与 `deploy/config/maguire.config.schema.json`。
    - `HostWiring` 正式接通 `S3ObjectStore`（`ObjectStorage:Provider == "S3"` / `--object-store s3`）、`RedisQuotaAndCacheAdapter`（`Redis:Enabled` / `--redis`）、`RabbitMqDeliveryTransport`（`Messaging:RabbitMq:Enabled` / `--rabbitmq-host`，异步延迟连接 `LazyRabbitMqChannelSession`）与 `KafkaEventStreamTransport`（`Messaging:Kafka:Enabled` / `--kafka-brokers`）。
  - **MQ 消费端缺失/非法事件 ID 失败闭合进 DLQ (`Q-05`)**:
    - `ConfluentKafkaConsumerSession` / `KafkaEventReplayConsumer` 与 `RabbitMqChannelSession` / `RabbitMqInboxConsumer` 移除缺失或非正整数 `x-maguire-event-id` / `MessageId` 时退化为 `EventId(1)` 或 `DeliveryTag + 1` 的静默兜底，标记 `HasValidEventId = false` 并跳过 `IInboxStore` 直接路由至 Kafka DLQ topic（附 `x-maguire-dlq-reason: missing_or_invalid_event_id`）或 RabbitMQ `BasicNack(requeue: false)` DLQ。
  - **gRPC 集群数据面闭环 (`Q-07`)**:
    - `maguire_cluster.proto` 新增 `PullTasks`、`RenewLeases`、`ReleaseTask`、`CommitBatch` 四个数据面 RPC；`MaguireClusterGrpcService` 对接 `IFrontierStore`（支持普通与 `ClaimFencedAsync` / `CommitBatchFencedAsync` 分区围栏）；`Maguire.Cluster` 编译客户端协议（内部命名空间 `Maguire.Cluster.Grpc.Internal` 避免 OpenAPI XML 冲突）并实现 `GrpcClusterClient` 与 `GrpcRemoteFrontierDataPlane`；`HostWiring` 暴露 gRPC 端点并支持 `--coordinator-grpc` / `Maguire:CoordinatorGrpcUrl` 远程无直连数据库的 gRPC Worker 模式。
  - **物理双独立 Git 仓库拆分 (`ADR-0008` / `ADR-0015`)**:
    - 按所有者裁决拆分为两个完全独立的物理 Git 仓库：`Maguire.Framework/`（保留原 `.git` 历史与 `origin`，严格 **30** 个 `.csproj`，零 `Platform` 文件，`scripts/pack-sdk.sh` 支持默认打包 SDK 及 `--all` 打包全部 20 个嵌入式框架/适配器 NuGet 包）与 `Maguire.Platform/`（独立 `.git` 仓库，严格 **6** 个 `.csproj` + `web/` Vue 3 前端，自带 `PlatformSolutionArchitectureTests`、`.nuget-local/` SDK 包源与 `scripts/verify-platform.sh`，零跨仓 `ProjectReference`）。
- **已运行实测结果**:
  - `Maguire.Framework` (`Maguire.Framework.slnx`): 严格 30 `.csproj`、`--locked-mode` restore、Release `-warnaserror` (`0 warnings / 0 errors`)、`Unit` (**145/145**) + `Contract` (**8/8**) + `Fault` (**62/62**) + `Integration` (**143/143**) = **`358/358`** 全过；`Maguire.Samples` 与 `Maguire.Host` (`schemaVersion = 10`) 通过；无 `.git` 跨目录确定性打包 `Maguire.Abstractions.1.0.0.nupkg` 与 `Maguire.Sdk.1.0.0.nupkg` 逐字节一致。
  - `Maguire.Platform` (`Maguire.Platform.slnx`): 严格 6 `.csproj`、零跨仓 `ProjectReference`、隔离冷 `maguire.*` `--locked-mode` restore & Release `-warnaserror` (`0 warnings / 0 errors`)、`Maguire.Platform.Tests` **`48/48`** 全过；`web` `vue-tsc --noEmit && vite build` `571` 模块 0 错误；PG16 残留 `maguire_*` 库：`0`（两独立仓库合计 **`406/406`** 自动化测试全部通过）。
- **剩余边界 (`BLOCKED` / `NOT_RUN`)**:
  - 物理双 Git 仓拆分已完成并闭合；`Maguire.Platform/web` 是否引入重型 Vben Admin 壳替换当前轻量 Vue 3 + `vxe-table` 控制台保留于 `ADR-0008`（故 `WP11`/`F09` 目标全量门禁列仍诚实保留 `BLOCKED`）。
  - 跨平台冷构建、远程 GitHub Actions CI、浏览器交互 UI E2E、`D07` 云端 SSH DevWorker、真实 Docker/外部 Redis/RabbitMQ/Kafka/MinIO/SeaweedFS 集群、Linux H2/H3/H4 多机、`R13` PG 同步备库切换、8h/72h Soak 及目标硬件 W/P 基准未在本机执行，继续诚实标记 `NOT_RUN` / `BLOCKED`。


## 双仓稳定化、.NET 11 CI 修复与前端硬编码消除收口实测证据

- **ID**: `D03` / `D11` / `L3` / `HostMultiPartitionTransfer` / `D09` fail-closed 轮询加固、`.github/workflows/ci.yml` `.NET 11 MTP` 对齐与独立 `PG16` 测试解耦、前端零硬编码回环地址
- **关键变更**:
  - **`Maguire.Framework` 测试稳定性与 CI 对齐**:
    - `FrontierPersistenceIntegrationTests` (`D03`): 将预签种子的 `SignatureWindow` 由 30s 放宽至 2 分钟（401 过期负例仍由 `D02` 独立验证），将 310 任务排干轮询上限由 30s 放宽至 90s（同时等待 `server.Stats.CurrentInFlight == 0`），并在超时时通过 `Assert.True(drained, ...)` fail-closed 抛出诊断信息；`OFFLINE-EXTRA` 由 `while (true)` 改为 60s 有界等待。
    - `D11ClusterPluginObservabilityTests` (`drainSw`/`pauseSw`)、`HostMultiPartitionTransferIntegrationTests` (`ownershipDeadline`/`partDeadline` 及先等 `/v1/workers` Active → 安装插件 → 等 `/v1/partitions` 的顺序修正，消除此前 15s 空等掩盖)、`D09ExternalApiIntegrationTests` (`/pause` 轮询断言) 与 `L3BlockFaultAndConcurrencyTests`（有界 60s / 10,000 轮保护）全部补齐 fail-closed 断言。
    - `Maguire.Framework/.github/workflows/ci.yml`：补齐 30 `.csproj` 磁盘与 Git 跟踪核验、凭据扫描、`dotnet test --solution Maguire.Framework.slnx -c Release --no-build --minimum-expected-tests 358`、`Maguire.Samples`/`Maguire.Host` 冒烟、跨目录无 `.git` 确定性打包对比、`--all` 20 包构建及 PostgreSQL 零残留库检查。
  - **`Maguire.Platform` 测试解耦、CI 修复与前端硬编码消除**:
    - 抽取 `tests/Maguire.Platform.Tests/PlatformTestHarness.cs`，分离纯本仓 `LocatePlatformApiBinary()` 与跨仓 `LocateHostAndEcommerceBinaries()`，将 15 个方法 / 29 条不依赖 `Maguire.Host.dll` 的 PG16 仓储、Schema 迁移与 Live `Platform.Api` 集成测试迁入 `PlatformPostgresIntegrationTests.cs`，`PlatformLiveHostE2ETests.cs` 仅保留真正启动 `Maguire.Host.dll` 的 3 个跨进程 E2E 测试，并在所有进程就绪/状态轮询失败路径清理进程并显式抛出上下文异常。
    - `Maguire.Platform/.github/workflows/ci.yml`：修复此前在 `.NET 11` `Microsoft.Testing.Platform` 下因误用 `--filter` 导致空跑退出的缺陷，配置 `postgres:16.6-alpine` 服务容器，在 Job 1 (`verify-platform-standalone`) 运行 `--solution Maguire.Platform.slnx --minimum-expected-tests 45 -- --filter-not-class "Maguire.Platform.Tests.PlatformLiveHostE2ETests"` 及前端构建，并在 Job 2 (`verify-platform-with-framework`, `if: vars.MAGUIRE_FRAMEWORK_REPO != ''`) 执行跨仓全量 `verify-platform.sh` (`48/48`)；同步将 `scripts/verify-platform.sh` 升级为 `--solution Maguire.Platform.slnx --minimum-expected-tests 48`。
    - `web/src/views/DataSourcesView.vue` 与 `web/src/views/RunsAndPlansView.vue`：移除 `allowedDomainsText: '127.0.0.1'`、`baseUri: 'http://127.0.0.1:5000'` 与默认回环/测试表单值，改为空白 + placeholder 提示并补齐前端提交前表单校验。
- **剩余边界 (`BLOCKED` / `NOT_RUN`)**:
  - 同上：`ADR-0008` Vben Admin 壳决策（`WP11`/`F09` 目标全量门禁仍记 `BLOCKED`）、远程 GitHub Actions 运行实绩、跨平台构建、UI 浏览器 E2E、`D07` 云端 SSH DevWorker、真实容器 Redis/RabbitMQ/Kafka/MinIO/SeaweedFS、Linux H2/H3/H4、`R13` PG 备库切换、8h/72h Soak 与目标硬件 W/P 基准继续诚实标注 `NOT_RUN` / `BLOCKED`。


## Maguire 增量改造任务（`ADR-0016`：Framework `F01`–`F06` / `M01`–`M02` / `R01` / `R08` 与 Platform `P01`–`P14`）实测证据

> **编号隔离声明**：以下增量改造编号（`F01`–`F06`、`M01`–`M02`、`R01`、`R08`、`P01`–`P14`）源自增量改造清单（`ADR-0016`），**独立于前文 V7 原始验收编号**（不覆盖 V7 `F01`–`F09` / `R01`–`R18` / `P01`–`P18` 任何条目）。

### 1. Framework 增量条目状态（Schema V10 → V11，严格 30 `.csproj`）

| 增量编号 | 内容摘要 | 本机双引擎实测 | 长稳/多机边界 | 实测证据 |
|---|---|---|---|---|
| **增量-F01** | `GET /v1/runs`（绑定权限与筛选游标、单次批量任务摘要消除 N+1）、`GET /v1/runs/summary`、`GET /v1/failures`（`mode=current` vs `mode=history`） | **PASS** | — | `Wave1AIncrementalTransformationTests` & `Wave2OpenControlAndClusterTests`（SQLite + PG16）：501 条跨来源/跨租户翻页零重漏，`pg_stat_user_tables` 验证无随行数线性扫描增长；昨日 `Dead` 任务今日重放成功后从 `current` 移除、在 `history` 仍保留原 `EnteredDead` 与 `AttemptFailed` 事实。 |
| **增量-F02** | `runtime.run` 可空 `started_at`/`terminal_at`/`source_kind`/`plan_id`（重开清空 `terminal_at` 并保留原终结事件，旧行保持 `NULL`）、`GET /v1/plans`、`GET /v1/plans/{id}/executions` | **PASS** | — | `Wave1AIncrementalTransformationTests`（SQLite + PG16）：10 个独立应触发时点（8 次执行 + 2 次重叠跳过）持久化 10 条唯一 `fire_id` 决策与 8 个可追踪 Run；暂停恢复不重置首次 `startedAtUtc`。 |
| **增量-F03** | `GET /v1/resources/snapshot`（只读快照、多层配额不重复累加、`16→6` 降配不截断在途值）与 `PlaywrightBrowserTransport` 活跃隔离会话精确登记 | **PASS** | — | `Wave2ResourceAndSamplerUnitTests` & `Wave2OpenControlAndClusterTests`：1 Chromium、3 活跃会话、4/30 已占槽位精确输出 `activeSessionCount=3, slots=4/30`；创建失败/超时/取消/`DisposeAsync` 异常均幂等归零且异常文本脱敏。 |
| **增量-F04** | `GET /v1/workers/{id}/activity`、`GET /v1/runs/{id}/workers`（分列 `leasedPending`/`executing`、会话、下载、节点包版本实际加载与 `UnloadAsync` 返回诊断；补齐 `SqliteClusterCoordinator` 与 gRPC `ReportWorkerTelemetry`） | **PASS** | — | `Wave2OpenControlAndClusterTests`（SQLite + PG16）：1 Spider × 2 Run × 6 Worker 交叉执行双向可查；节点重启升代后旧 `incarnation` 迟到上报被围栏拒绝；6 台节点中 1 台缺包时准确报告 5 台 `Loaded` 与 1 台 `LoadFailed`。 |
| **增量-F05** | 保留既有结果链路与 `ResultPipeline` 字节预算；条件触发新增 `GET /v1/runs/{id}/assets` 与 `GET /v1/runs/{id}/assets/{referenceId}/content` 重鉴权流式读取 | **PASS** | — | `Wave1AIncrementalTransformationTests` & `Wave2OpenControlAndClusterTests`：单种子派生、合法零结果带附件、同文件 3 次引用（`totalReferenceCount=3, distinctObjectCount=1`）均可查，零存储路径或源站签名泄露。 |
| **增量-F06** | 保留 `POST /v1/spiders` 路径安装；新增 `POST /v1/packages/uploads` 流式收包（默认 `activate=false`，64 MiB 上传与预解压炸弹防护，`finally` 清理暂存） | **PASS** | — | `Wave2OpenControlAndClusterTests`：无共享目录流式上传成功安装且不篡改默认激活版本；超限返回 `413`、损坏或膨胀包返回 `400` 且 `.upload-staging` 零残留。 |
| **增量-M01 / M02** | 非重叠 `30s` `Process`（`WorkingSet64`、单调时钟 CPU% 首样本 `null`、GC 增量不触发 GC）、`60s` 配置暂存卷 `DriveInfo` 及默认关闭的 `Hardware.Info 101.1.1.1` 宿主单采样者 | **PASS** | — | `Wave2ResourceAndSamplerUnitTests`：首样本 CPU 为 `null`、模拟采样挂起不阻塞心跳续租且连续 2 轮缺样标 `isStale=true`；本机回环对比（OFF `8265.3 rps / P99 0.19ms / 111MiB` vs 50ms 高频 ON `9600.8 rps / P99 0.17ms / 111MiB`）；`SolutionArchitectureTests` 强制 SDK/Abstractions 零 `Hardware.Info` 依赖。 |
| **增量-R01** | 核验生产宿主无关键外部 `IResultSink`（保持 `ExecutionEngine`/`ResultPipeline` 提交顺序不变），补失租与回执丢失对账测试 | **PASS** | — | `Wave1AIncrementalTransformationTests`：模拟失租拒绝提交产生 0 外部 Outbox 投递；已提交事件模拟回执丢失重发经 `InboxProcessor` 幂等消费仅生效 1 次。 |
| **增量-R08** | **72 小时压测** | **NOT_RUN** | **NOT_RUN** | **按增量清单明确约定保留为 `NOT_RUN`，本次改造不安排执行，不宣称已通过长稳规模验收。** |

### 2. Platform 增量模块状态（严格 6 `.csproj` + `web/` 冻结锁 `pnpm` + `vue-router` + Highcharts）

| 增量模块 | 内容摘要 | 本机与真实 Host 联调 | 说明与验证依据 |
|---|---|---|---|
| **共用底座** | 切换 `pnpm@12.8.1`（`--frozen-lockfile`）、`vue-router`（环境/租户切换自动中止请求与 SSE、状态/滚动恢复）、统一 **Highcharts** `MetricChart.vue`（`line`/`column`/`bar`/`networkgraph`/`heatmap`、卸载销毁、键盘/表格等价安全下钻）、多运行域 `X-Maguire-Runtime-Id`、5s 授权短缓存与 1m `MetricBucket` 采样（缺样留 `null`） | **PASS** | `pnpm --dir web run build`（0 TS/Vite 错误，0 ECharts 依赖，`EcommerceProductsView`/`heatmap`/`networkgraph` 独立懒加载 chunk）+ `PlatformWave3BackendTests` & `PlatformWave3BClosureTests`。 |
| **增量-P01 ~ P10** | `P01` 综合看板、 `P02` 多 Spider 包逻辑目录与按版本查能力、`P03` 网页流式上传与节点加载矩阵、`P04` 去电商默认通用运行管理与外部 Run 发现、`P05` 采集计划列表/触发决策/不推游标手动执行、`P06` 跨批当前/历史失败与受控批量重放（拦截已取消父 Run）、`P07` 集群分区热力图与邻接协同关系图、`P08` 多层配额非相加对比与降配收敛、`P09` 三阶段活动监控（区分活跃会话与槽位）、`P10` 分析员独立可读的通用 `schemaId` 结果与 `F05` 文件重鉴权下载 | **PASS** | `PlatformWave3BackendTests` & `PlatformWave3BClosureTests`：在真实双 `Maguire.Host` 进程（PG16 + SQLite）与非电商双 Spider 测试包 `AcademyCoursePackage`（`course.catalog` + `course.detail`）上端到端跑通。 |
| **增量-P11** | 客户、应用、一次性 API Key（前缀+SHA-256、即时撤销）、代码注册 `ApiEndpoint` 目录、`ApiGrant`、`.NET` `FixedWindowRateLimiter` + 数据库条件原子扣减日月硬额度、幂等键单次扣费、`ApiCallLog`、`/api/data/v1/*`（存量查询 + 实时双 Spider 单次计费 `Invoke` + 异步 `202` `Run`）及过滤管理 API 的客户专属 OpenAPI 3.1 + `Scalar.AspNetCore 3.6.0` 文档 | **PASS** | `PlatformWave3BClosureTests`：双测试客户覆盖 `401`/`403`/`409`/`429`/`200`/`202`，PG16 与 SQLite 并发争抢最后 1 个日额度严格仅 1 请求通过，单次请求触发 2 只 Spider 仅记 1 次客户调用，`/openapi/customer-data-v1.json` 与 `/scalar/customer` 零管理端点与零密钥泄露。 |
| **增量-P12 ~ P14** | `P12` 类型化时间窗口独立对象去重告警（“5 分钟内 5 个不同任务 Dead”：4 任务 + 1 重复不触发，第 5 任务仅开 1 条告警并支持确认/恢复）、`P13` 多运行域隔离（相同租户与 `RunId=1` 切环境零串数据）与系统设置、`P14` 统一 `Solutions:Ecommerce:Enabled` 开关（通用部署默认 `false`，不新建 `ecommerce.*` 表且保留既有表/数据/代码，重开立即可用） | **PASS** | `PlatformWave3BackendTests` & `PlatformWave3BClosureTests`（PG16 + SQLite + 双 `Maguire.Host` 进程实测通过）。 |


## Waves U1–U4 内核统一加固与 Windows x64 + Docker 真实中间件实测证据（`ADR-0017`）

- **ID**: `Waves U1–U4`, `WP01–WP10`, `ADR-0017` (Schema V11 additive), `H1` (`h1-win-x64-unified`)
- **需求文档**: `TECHNICAL-SPEC.md` §1–§16; `docs/adr/ADR-0017-unified-maguire-next-kernel-integration.md`; `docs/evidence/first-principles-SKILL.md`
- **关键变更（零 `Maguire.Sdk 1.0.0` 破坏性变更、零 `F01–F06`/`M01–M02`/`SecretVault` 能力回退）**:
  - **Wave U1（契约、源生成与安全日志）**: 强化 `MaguireRegistrationGenerator` 编译期诊断、`StjCollectibleCacheEvictor` 单 ALC 精准反射淘汰与 `BoundedSerilogSink` 恒定安全模板 `"{Message}"`（消除模板注入风险）。
  - **Wave U2（Frontier、调度与运行时加固）**: `runtime.attempt` 幂等提交重放、`runtime.run_partition_counters` 非串行计数、`ix_runtime_task_ready_run` 租户有界 `SKIP LOCKED` 认领、`cluster.resource_policy.is_inherited_default` 与真实 Docker `redis:7.4-alpine` 分布式配额集成验证。
  - **Wave U3（资产、L3 段与真实 MQ 投递）**: `assets.download_checkpoint.version` 单调 CAS 断点、`LocalObjectStore` 符号链接/悬空链接统一拒绝、`frontier.segment_read_lease.lease_until_utc` 租约 TTL、两阶段 `events.inbox` (`Processing` / `ProcessingEpoch` 并发冲突失败闭合) 与真实 Docker `rabbitmq:4.0-alpine` + `apache/kafka:3.9.0` 端到端集成验证。
  - **Wave U4（集群 HRW/DB 预留、可卸载插件、Open Control 安全、部署清单与 9 门禁脚本）**:
    - **WP08**: `ShardRouter.CreateUniformManifest`/`CreateWeightedManifest` 升级为 `XxHash3` + 53-bit IEEE-754 加权一致性哈希（HRW，`N -> N+1` 零既有分片互迁）；新增 `IPlacementReservationStore` 及 V11 `cluster.placement_reservation`（PG `pg_advisory_xact_lock` / SQLite 事务）杜绝多协调器双订；`MaguireClusterGrpcService` 强制调用方 `WorkerId` 绑定、`WatchRun` 租户鉴权、分区存储缺失围栏 fail-closed (`FailedPrecondition`) 与 `outgoingTransfers` 原子透传；`PostgresDatabaseMigrator.MigrateAsync` 增加无锁 V11 架构快路径与 `pg_advisory_xact_lock`，消除多进程并发启动 `ALTER TABLE` `ACCESS EXCLUSIVE` 死锁。
    - **WP09**: `CollectibleSpiderLoadContext` / `CollectibleAlcPluginLoader` 改用 `LoadFromStream` 加载程序集与 PDB（彻底消除 Windows DLL 文件锁）并替换全局 STJ 缓存清空为 `SpiderJsonDefaults.ReleaseCollectibleContext`；`SpiderPackageInstaller` 修复目录项 ZIP 炸弹、拒绝 Unix 符号链接/根项/Windows 保留设备名/大小写碰撞并增加跨进程 `.publish.lock`；新增 `IObjectStore.OpenReadAsync` 替换 64 KiB 分块循环；Open Control 收紧 `/metrics`、`/v1/workers*`、`/v1/partitions` 鉴权、`/v1/resources/snapshot` 非管理员跨租户作用域过滤、`POST /v1/spiders` `AllowedArtifactRoots` 与重解析点校验、`POST /v1/packages/uploads` 预缓冲限流、SSE `resync_required`、`AesGcmTenantSecretVault.RequirePersistentMasterKey` 失败闭合、D07 `/v1/dev/sessions/*` 与 `CliCommands` XML 转义 + MSBuild `TargetDir` 解析。
    - **WP10**: 锁定版本硬化 `deploy/compose/`（`sdk:11.0.101`/`aspnet:11.0.1` 非 root `USER 1654`、`postgres:16-alpine`、`redis:7.4-alpine`、`rabbitmq:4.0-alpine`、`apache/kafka:3.9.0`、`chrislusf/seaweedfs:3.85`，零 `:latest`）与 `deploy/kubernetes/base/`（`readOnlyRootFilesystem`、`capabilities.drop: [ALL]`、`seccompProfile: RuntimeDefault`、PDB、HPA、`preStop` 排空）、`.github/workflows/ci.yml` 4 服务容器、`DeploymentAndManifestGovernanceTests` 及跨平台 PowerShell 5.1 脚本 `scripts/pack-sdk.ps1` + `scripts/verify.ps1`（9 门禁）。
- **已运行实测结果（Windows x64 `.NET 11.0.101` + Docker PG16 / Redis 7.4 / RabbitMQ 4.0 / Kafka 3.9）**:
  - **执行命令**: `powershell -NoProfile -ExecutionPolicy Bypass -File .\scripts\verify.ps1`（**9/9 门禁全部退出 0**）
  - **结构与构建**: 严格 **`30`** 个 `.csproj`（磁盘/`slnx`/Git 一致，0 忽略 `.csproj`）；`Directory.Packages.props` 与全部 `packages.lock.json` 零修改；16 份部署清单 `0 :latest`、`0` 凭据泄漏；`--locked-mode` restore 与 Release `-warnaserror` 编译 **`0 warnings, 0 errors`**。
  - **自动化测试（4 工程合计 `494/494`，`0 failed, 0 skipped`）**:
    - `Maguire.Tests.Contract`: **`16/16`** PASS
    - `Maguire.Tests.Unit`: **`224/224`** PASS（含 `DeploymentAndManifestGovernanceTests` 4/4 与 `WaveU4HardeningUnitTests` 7/7）
    - `Maguire.Tests.Fault`: **`62/62`** PASS
    - `Maguire.Tests.Integration`: **`192/192`** PASS（含实测 Docker PG16 / Redis 7.4 / RabbitMQ 4.0 / Kafka 3.9、Windows `LoadFromStream` 零锁卸载、真实 Python 3 外部 `D09` 闭环及 `WaveU4IntegrationHardeningTests` 4/4）
  - **冒烟、确定性打包与容器清理**:
    - `Maguire.Samples`: `resultsCommitted=3, outboxEventsEmitted=2, assetsCommitted=2, assetObjects=2`；`Maguire.Host` (`--version`/`migrate`/`doctor`): `schemaVersion = 11`
    - 跨目录无 `.git` 确定性 `.nupkg` 逐字节一致：`Maguire.Abstractions.1.0.0.nupkg` (`SHA-256: 1D5C37E781FE21C9EC5C32FDE59AE81EFCF3C607E1E00761F2422E419338AFDA`)、`Maguire.Sdk.1.0.0.nupkg` (`SHA-256: 018D99EBBCB0098DE6B56BD066AC8B5EC31DEC0680A7A2AB11A67B9B90C093EB`)
    - `maguire.test=true` 残留 Docker 容器：**`0`**
  - **H1 统一内核基准实测（`benchmarks/results/h1-win-x64-unified/`，已脱敏 `machine = "Ben-host"`，`Microsoft Windows 10.0.26300 x64`，28 逻辑核，`.NET 11.0.1` Release）**:
    - `Micro`（14 项）：`InterlockedIncrement` `5.40 ns/op` (`185.2M ops/s`), `DenseBitmapTest` `5.25 ns/op` (`190.7M ops/s`), `BinaryFuse16MayContain` `36.01 ns/op` (`27.8M ops/s`, `0 B/op`), `ShardedExactIndexTryGet` `87.26 ns/op` (`11.5M ops/s`, `0 B/op`), `BoundedChannelEnqueueDequeue` `70.40 ns/op` (`14.2M ops/s`), `SingleOwnerRingEnqueueDequeue` `74.02 ns/op` (`13.5M ops/s`), `TimingWheelScheduleAndCancel` `63.08 ns/op` (`15.9M ops/s`), `HtmlSelectTitleAndPrice` `30,003.80 ns/op` (`33,329 ops/s`)
    - `P01`: Ring 1P/1C 中位数 **`2,400,796 items/s`**；MPMC 4x4 中位数 **`2,467,588 items/s`**
    - `P07`（1M 键）：中位数 **`22,881,934 lookups/s`**，`alloc = 0.00 B/op`
    - `P09`（Docker `postgres:16-alpine`）：`batch=64` 中位数 **`334 rows/s`** (`p50=190.14ms`)；`batch=256` 中位数 **`1,226 rows/s`** (`p50=207.94ms`)
    - `P10/W18/D11`：`Native_HttpClient` **`122,253.1 res/s`** (`p99=0.29ms`)；`Maguire_ObserverOff` **`75,304.0 res/s`** (`p99=0.29ms`)；`Maguire_ObserverOn` **`71,653.8 res/s`** (`p99=0.57ms`, `drop=0`)；`Maguire_ObserverPlusSerilogFile` **`20,032.5 res/s`** (`p99=4.59ms`, `drop=0`)
- **诚实保留未测 / 阻塞边界（`NOT_RUN` / `BLOCKED`）**:
  - **多物理机集群与规模基准 (`NOT_RUN`)**: H2/H3/H4/H5 多机 10GbE 集群、`P03`/`P04`/`P09` H3/`P10` H2/`P11`/`P12`/`P13`、全量 `W01–W18`、外部 `DotnetSpider` 基线对比与远程 GitHub Actions CI 均未在目标集群运行。
  - **长稳与高可用切换 (`NOT_RUN`)**: 72 小时 Soak 压测（增量 `R08` / V7 `W10` / `P18`）、8 小时大文件混跑、`R13` PostgreSQL 同步副本故障切换、`D07` 云端 SSH DevWorker 断点调试均保持 `NOT_RUN`。
  - **缺失外部二进制与待裁决项 (`BLOCKED`)**: 本机环境未安装 Playwright Chromium 浏览器二进制（`PlaywrightBrowserTransport` 通过契约与会话跟踪集成测试验证，真实 Chromium 网页渲染标 `BLOCKED`）；`ADR-0008` Vben Admin 壳框架替换与 `Maguire.Platform` 跨仓同步/双仓 E2E（排期于 Wave U6）继续诚实标 `BLOCKED` / 待后续波次验证。
