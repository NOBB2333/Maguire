# Maguire（马奎尔）Framework / Platform 技术实施总纲与验收手册

**2026-12-17 · 建设基线 · .NET 11 / C# 15**

本文为 Maguire（马奎尔）总体架构与验收规范，与根目录 `AGENTS.md`、`docs/design/` 详细设计共同构成唯一执行基线。本规范取代早期设计稿；详细设计定义具体接口语义，架构总纲定义容量、依赖及全局约束；冲突先记录 ADR，不并行维护两套实现。全部目标能力一次定义，工作包仅表示工程依赖顺序，不是 MVP 裁剪。本文不是已实现系统的设计描述；所有示例接口、SQL、二进制结构均为规范或伪代码；所有性能数字除明确引用的理论值外均为研发挑战或验收门槛，不是实测结果。

## 0. 阅读与执行规则

- **MUST**：必须实现且验证；**MUST NOT**：禁止；**SHOULD**：默认选用，变更须提交 ADR 与测试证据；**OPTIONAL**：框架必须有可插拔契约及规定的适配器，但具体部署可不开启。**EXPERIMENT**：必须纳入对照评测，不代表默认依赖或必然胜出。未通过评测的优化不得启用；能力本身由已验证的通用实现承担。
- 决策顺序：真实业务语义 → 正确性/安全 → 消除无效工作 → 数据布局/I/O/调度 → 指令级优化。任何性能手段不得反过来要求业务改成规则批处理或提前知道总数。
- 允许先进技术、自研性能热点、完整分布式架构；不允许为了模块数量、代码行数、语言新旧、Star 或跑分名次而引入功能。保持一个可验证的状态权威，适用的中间件正常使用。
- 每个工作包必须有真实实现、自动化测试、运行记录、文档与可复现基线；禁止空壳接口、假数据服务、未接通的适配器、用 mock 代替数据库故障实验来宣布完成。尚未运行的测试必须标明 `NOT_RUN`。
- 公共协议、持久化格式、工程边界、依赖白名单和验收门槛的变更须通过 ADR 并获得项目所有者批准；局部实现替换可在既定接口内凭证据进行。禁止擅自降级目标、增加历史兼容分支或为迁移虚构历史数据。

## 目录

1. 产品定义、真实需求及反目标
2. 固定 Solution、Project 清单、依赖边界
3. 技术栈白名单、版本锁定与选型门禁
4. 对外 SDK、组件与动态执行语义
5. 生命周期、任务状态机及原子派生
6. 身份、索引与去重
7. 三级 Frontier、持久化与冷段
8. 调度、时间轮、触发与资源治理
9. HTTP、文件和资产执行
10. 内容解析、内存与 .NET 11
11. 增量、结果、事件和基础设施
12. 集群、分片、负载均衡及对象存储
13. Host API、安全、部署与平台
14. DotnetSpider 源码对照及竞争目标
15. 性能、正确性及故障验收
16. 工程执行顺序与发布门禁
17. 参考证据、未验证事项和裁决流程

## 1. 产品定义、真实需求及反目标

**核心是动态数据采集运行时，不是通用分布式计算平台、压力测试软件或批处理数据库。** 可从一个 URL 或 100 个种子起步，解析响应得到下一请求的 URL、POST 参数、游标、凭据引用及业务上下文，动态发现并执行数百万任务；同时也允许已知批量输入。支持 HTTP/API、HTML、JSON、XML、CSV、NDJSON、二进制、图片、文件及浏览器适配。允许有限任务、长达数小时的单个下载、持续运行的订阅型 Spider、多个 Spider 和多个 Run 交错执行。任务总数可以未知且持续增长。

### 1.1 产品必须独立

| 产品 | 职责 | 不负责 |
|---|---|---|
| Maguire.Framework | NuGet SDK、动态 Spider、Scheduler/Downloader/Processor/Pipeline、7 大内核能力、可嵌入及独立 Host、完整控制 API/CLI/事件协议 | 商品、采购、客户等具体业务；管理 GUI |
| Maguire.Platform | 调用框架的开放 API/SDK；业务配置、用户权限、运维界面、报表、业务 Spider 包、结果消费 | 直接修改框架内部任务表、重写调度/下载/重试/去重、转发全部响应 |

框架可在 Console、Worker、WebHost 直接引用；第三方不安装 Platform 也能创建、执行、控制、观测、获取结果和订阅事件。中央式是逻辑管理权统一，不是单中央进程执行。多节点运行同一 Spider 或不同 Spider；默认 Worker 本地完成下载、解析、派生及提交。远程解析只作为资源隔离的显式执行策略。框架 Host 和业务 Platform 分成两个独立仓库/独立 Solution；本次新本地仓库首先放 Framework，Platform 在独立仓库实现，不得变成 Framework 的编译依赖。

### 1.2 能力范围与反目标

| 编号 | 必须做 | 必须不做 |
|---|---|---|
| F01 | 动态请求、依赖/游标/汇聚、上下文、重试、结果与资产 | 要求预先知道总任务数；强制整批全部完成；虚构百分比 |
| F02 | 单机及分布式运行、多个 Spider/Run、可暂停恢复、失败重放 | 每个 Spider 独占一套数据库/队列/服务；一个中央线程转发每次响应 |
| F03 | 三级 Frontier、可恢复精确去重、版本化段、动态入队 | 用全量 RAM、无限 Task/Timer 或概率误判代替持久化 |
| F04 | 资源感知、公平调度、全局配额、分片与故障转移 | 吞吐以绕过授权限额为代价；节点增加等于无限吞吐 |
| F05 | 流式下载、内容校验、Range 和无 Range 路径、CAS | 自研 HTTP/TLS/QUIC 协议栈、强制多分片、整文件进内存 |
| F06 | 外部 API、实时事件、计划、任务与节点管理、扩展协议 | 将管理后台作为依赖、把数据库内部表当公共 API |
| F07 | Benchmark、基线、故障测试、性能与资源预算 | 以 HTTP 200/入队速率替代有效结果；针对未授权网站压测 |
| F08 | .NET 11-only、现代强类型 SDK、可测的热点优化 | 兼容旧 .NET、照搬 DotnetSpider API、全局强制 AOT/unsafe/零分配 |
| F09 | 独立业务平台；以真实模拟商品/教育/文件案例验收 | 构建通用 ERP、消息平台、对象存储产品、通用工作流编排器 |

## 2. 固定 Solution、Project 清单、依赖边界

### 2.1 Framework：唯一 `Maguire.Framework.slnx`，严格 30 个 C# Project

目录、程序集及项目名均为下表固定名称；所有路径以仓库根目录为基准，文件名为项目名 + `.csproj`。**不额外创建隐形子 Solution 或临时 csproj 纳入产品**；竞品构建在仓库外隔离目录。逻辑子模块在同一工程用目录/namespace 管理。

| # | 目录 | Project | 责任 |
|---:|---|---|---|
| 1 | src | Maguire.Abstractions | 纯契约：ID/模型、端口、版本、错误、所有权、资源许可；无外部中间件依赖 |
| 2 | src | Maguire.Sdk | Spider/Operation/Handler/RequestBuilder、受控 ISpiderClient、远程客户端与 DTO、类型安全 Emit API |
| 3 | src | Maguire.Runtime | Run/Task 编排、Worker 执行循环、显式 RequestExecutor、Pipeline、增量机制、运行状态机与提交协调；Observability 固定边界 |
| 4 | src | Maguire.Frontier | L1/L2/L3 统一任务池、段格式/Manifest/展开、ID 分配、Index Engine、冷索引与去重策略 |
| 5 | src | Maguire.Scheduling | Scheduler、Resource Engine、DRR、时间轮、Trigger Engine、预算、计划与配额契约实现 |
| 6 | src | Maguire.Cluster | Cluster Engine：成员、分区、放置、租约协调、再平衡、扩缩容、批量 RPC 客户端/协议 |
| 7 | src | Maguire.Transport.Http | 原生 HttpClient 适配、连接组、请求/响应流、超时、错误及下载许可 |
| 8 | src | Maguire.Assets | Asset Engine：单流/续传/分片策略、检查点、CAS、对象引用、pack、GC |
| 9 | src | Maguire.Parsing | STJ、HTML、XML、CSV、NDJSON、binary codec 路由、解析器注册和输出等价验证 |
| 10 | src | Maguire.Delivery | Outbox/Inbox 编排、事件路由、结果 sink、Webhook、进度与订阅协议 |
| 11 | src | Maguire.Hosting | 组装 SDK/Runtime、Host 服务、REST/gRPC/SSE、鉴权、健康、角色配置、插件装载与开发会话组合、日志/OTel provider 装配 |
| 12 | src | Maguire.Generators | Roslyn incremental generator：静态 Handler/Spider 注册、诊断；analyzer，不是运行时依赖 |
| 13 | adapters | Maguire.Persistence.PostgreSql | Npgsql 专用 SQL/COPY、迁移、租约/结果/精确索引、分片路由及事务 |
| 14 | adapters | Maguire.Persistence.Sqlite | Microsoft.Data.Sqlite、单写者 WAL、单机契约、迁移 |
| 15 | adapters | Maguire.Storage.Local | NVMe/本地文件、原子发布、持久化段与 spool、文件系统持久保证 |
| 16 | adapters | Maguire.Storage.S3 | AWSSDK.S3；S3/Means/MinIO/SeaweedFS provider 能力探测、multipart 与故障域路由 |
| 17 | adapters | Maguire.Coordination.Redis | StackExchange.Redis；Redis/Garnet 兼容适配、缓存与原子配额 |
| 18 | adapters | Maguire.Messaging.RabbitMq | RabbitMQ.Client、路由/发布确认/消费确认及唤醒 |
| 19 | adapters | Maguire.Messaging.Kafka | Confluent.Kafka；事件分区、保留、消费组及回放 |
| 20 | adapters | Maguire.Transport.Downloader | bezzad/Downloader 可选适配；策略、并发预算、能力与恢复测试 |
| 21 | adapters | Maguire.Transport.Playwright | Microsoft.Playwright 隔离执行、浏览器资源池、显式安装浏览器 |
| 22 | host | Maguire.Host | 唯一可执行生产入口，`api/coordinator/worker/all` 角色和 CLI 子命令，组合可选适配器 |
| 23 | tests | Maguire.Tests.Unit | xUnit 单元、属性、状态机、并发、结构、依赖规则与金样本 |
| 24 | tests | Maguire.Tests.Contract | 统一 provider、SDK、解析器、协议、序列化及故障语义契约 |
| 25 | tests | Maguire.Tests.Integration | Testcontainers 真实 PG/Redis/MQ/S3、动态 Spider、Host API、平台外部接入 |
| 26 | tests | Maguire.Tests.Fault | 子进程 kill、网络分区、并发 fencing、持久化/迁移、长跑与恢复场景 |
| 27 | benchmarks | Maguire.Benchmarks.Micro | BenchmarkDotNet：队列、哈希、位图、过滤器、ID、时间轮、解析、分配 |
| 28 | benchmarks | Maguire.Benchmarks.EndToEnd | 组件/整链路/集群测试驱动、竞争基线适配、输出 raw JSON/CSV 与报告 |
| 29 | benchmarks | Maguire.Benchmarks.WorkloadServer | 可控 ASP.NET Core 模拟源：多级动态请求、错误、延迟、Range、文件、黄金输出 |
| 30 | samples | Maguire.Samples | 本地/嵌入式/远程 SDK 样例、动态多层 API、文件、增量、第三方接入 |

实际路径形如 `src/Maguire.Runtime/Maguire.Runtime.csproj`，其他目录同理。统计 12 src + 9 adapters + 1 host + 4 tests + 3 benchmarks + 1 samples = **30**。7 大引擎是逻辑模块，不再额外创建七个重复的工程；Frontier 含 Index、Runtime 含 Execution/Incremental、Scheduling 含 Resource、Assets 和 Cluster 各自成工程。Trigger 在 Scheduling 内，内存预算契约在 Abstractions，实现随 Runtime/Scheduling，不增加 `Maguire.Memory.csproj`。对外 SDK 可以只引用 SDK/Abstractions，实际嵌入式通过 Hosting 和必要适配器组合。

### 2.2 依赖矩阵（直接 ProjectReference 白名单）

缩写 A=Abstractions、S=Sdk、R=Runtime、F=Frontier、Q=Scheduling、C=Cluster、H=Transport.Http、B=Assets、P=Parsing、D=Delivery、G=Hosting。外部 SDK 使用包引用而非跨仓库 ProjectReference。

| 工程 | 允许的直接内部依赖 |
|---|---|
| A | 无 |
| S | A；Generators 只作为 analyzer（ReferenceOutputAssembly=false） |
| R | A（通过端口调用，不依赖实际数据库或传输） |
| F/Q/C/H/P/D | A；不得互相横向引用；组合在 Hosting，必要交互先定义端口 |
| B | A（使用 ITransport/IObjectStore 等端口） |
| G | A,S,R,F,Q,C,H,B,P,D |
| Generators | 无运行时引用；Roslyn analyzer 自身不依赖任何业务工程 |
| 所有 adapters | A；不直接依赖其他 adapter 或 Hosting；provider 复用必须通过公共契约 |
| Host | G,S,A + 9 adapters；装配和配置，不放采集业务 |
| Tests/Benchmarks/Samples | 允许引用被测试/被示例的工程；生产工程禁止引用它们 |

禁止 service locator 在热路径解析每次请求组件；仅 composition root 使用 DI 装配。禁止循环依赖、跨层引用实体、公共接口泄露 NpgsqlConnection/Redis client/Channel/HttpResponseMessage 等具体类型。Abstractions 中只有通用接口与契约，不能堆砌实现。使用架构测试扫描 csproj graph 和程序集引用；禁止隐式新增 ProjectReference。

### 2.3 Framework 根目录固定结构

```text
Maguire.Framework/
  AGENTS.md
  Maguire.Framework.slnx
  global.json
  Directory.Build.props
  Directory.Build.targets
  Directory.Packages.props
  NuGet.config
  .editorconfig
  .gitignore
  README.md
  LICENSE                          # 由所有者确认许可，未确认不擅自发布
  src/                             # 12 个固定工程，见表（插件装载在 Hosting/Plugins）
  adapters/                        # 9 个固定工程，见表
  host/Maguire.Host/
  tests/                           # 4 个固定工程
  benchmarks/                      # 3 个固定工程
    baselines/                     # 外部竞品配置/脚本/锁定 SHA，不复制第三方源码
    results/                       # 结果路径按 commit/machine/scenario；大型数据不提交 Git
  samples/Maguire.Samples/
  docs/
    architecture/TECHNICAL-SPEC.md  # 本文
    architecture/ARCHITECTURE-DIAGRAMS.md # 架构图索引
    architecture/CHANGELOG.md       # 架构演进变更与证据范围
    architecture/diagrams/         # SVG/PNG + DOT 源码
    evidence/TECH-STACK-AUDIT.md    # 全栈第一性原理复审
    evidence/GITHUB-REVIEW-PLAN.md  # 独立源码审核任务及证据模板
    design/                        # 代码详细设计 01–11
    evidence/first-principles-SKILL.md # 方法论原文
    adr/                           # 架构/依赖变更的决定记录
    evidence/                      # 源码证据、依赖许可证、测试报告与复现命令
    implementation-status.md       # Agent 实施时维护，逐验收编号
  deploy/
    compose/                       # local, central, cluster, observability
    kubernetes/                    # Helm/Kustomize/原生 manifests 选一种：默认 Kustomize
    config/                        # schema 与示例，无真实凭据
  scripts/                         # build、test、benchmark、fault、迁移及验证脚本
  .github/workflows/               # CI/release，未使用 GitHub 亦可本地执行同脚本
```

### 2.4 Platform：独立 `Maguire.Platform.slnx`，严格 6 个 C# Project

| # | 路径 | 职责与直接依赖 |
|---:|---|---|
| 1 | src/Maguire.Platform.Domain/Maguire.Platform.Domain.csproj | 用户/业务实体、业务约束；无框架内部依赖 |
| 2 | src/Maguire.Platform.Application/Maguire.Platform.Application.csproj | 用例、权限、外部 Runtime 客户端端口；依赖 Domain |
| 3 | src/Maguire.Platform.Infrastructure/Maguire.Platform.Infrastructure.csproj | SqlSugar、业务迁移、Runtime SDK 客户端、结果消费；依赖 Domain、Application |
| 4 | src/Maguire.Platform.Api/Maguire.Platform.Api.csproj | ASP.NET Core、鉴权、业务 REST API；依赖 Application、Infrastructure |
| 5 | solutions/Maguire.Platform.Solutions.Ecommerce/Maguire.Platform.Solutions.Ecommerce.csproj | 业务 Spider 示例与 DTO；仅依赖已发布 Maguire.Sdk/Abstractions，独立构建发布；不在 API 进程执行 |
| 6 | tests/Maguire.Platform.Tests/Maguire.Platform.Tests.csproj | 单元与真实 Runtime 外部接入集成测试 |

前端 `web/` 为 Vue 3 + Vben Admin + TypeScript + vxe-table，非 C# 工程；不计入 6。其他业务包后续按产品所有者批准新增，当前固定一个示范业务包，不创建空壳教育、企业等 csproj。实际采集站点须使用授权接口，样例全部指向本地模拟源。框架与平台不需要共享一个 Solution，不允许 Platform 项目被加入 Framework Solution。

### 2.5 构建硬约束

所有上述工程目标 `net11.0`、C# `15.0`、Nullable、隐式 using、确定性构建、警告视为错误（第三方已知告警必须有范围和理由），Release 正式评测；Generators 也只服务当前 .NET 11 编译器，不做历史兼容。若 Roslyn 分析器加载要求特定 TFM，先用 SDK 实测并提交 ADR，不静默修改；不承诺旧编译器支持。`global.json` 锁定验证过的 11.0 SDK；`Directory.Packages.props` 集中固定所有直接包版本；启用 packages.lock.json，CI `dotnet restore --locked-mode`。不使用浮动版本、预览包、未验证的直接 Git 源包或多个竞争框架混装。版本未核实前标记待锁定，禁止编造版本或跑分。公共 API XML 文档和 API diff；二进制数据和协议显式版本；代码 namespace 与程序集一致。

## 3. 技术栈白名单、版本锁定与选型门禁

白名单表规定技术及允许边界，不是每个工程都引入全部依赖。具体包号由 Agent 在 WP00 实际查验官方发行、许可证、net11.0 构建和安全状态后固定在 props；严禁自动升级或擅自替换。候选研究不等于生产依赖。

| 领域 | 默认/必须实现 | 可选或受控实验 | 明确禁止 |
|---|---|---|---|
| 运行时 | .NET 11/C#15，Microsoft.Extensions.Hosting/DI/Logging/Options；ASP.NET Core shared framework | JIT/PGO 默认，NativeAOT/Runtime Async/Union 专项评测 | netframework/netstandard 多目标旧兼容、全局 unsafe |
| 日志与观测 | ILogger/LoggerMessage、Serilog（默认且唯一正式日志 provider）、ActivitySource/Meter、OpenTelemetry；有界输出 | Serilog.Extensions.Hosting、必要 Console/File/Async sink 按 D11 验证锁定；ZLogger/ZeroLog/NLog 仅隔离对照 | 无界日志缓冲、热路径同步数据库日志、业务直接依赖具体 provider |
| 本地限流 | System.Threading.RateLimiting（ConcurrencyLimiter、TokenBucketRateLimiter）、有界 Channel | FixedWindow/SlidingWindow 按明确窗口语义；批量 grant 由 Resource Engine 负责 | 每任务 limiter/timer、把本地 limiter 冒充集群配额 |
| HTTP | HttpClient、SocketsHttpHandler、System.Net.Http | 经 profiler 证明且 ADR 批准的替代 transport | 自研 HTTP/TLS/DNS/压缩/QUIC、强制 HttpRemote/RestSharp |
| 内存 | System.Threading.Channels、System.IO.Pipelines、ArrayPool/MemoryPool、Span/Memory、System.IO.Hashing | SPSC ring、分片 MPSC、SIMD、自定义非装箱 union | per-task Task.Run/new Timer、无界缓冲/全局池无上限 |
| 解析 | STJ source gen/Utf8JsonReader、AngleSharp 通用 HTML、XmlReader、CsvHelper | z3l.FastHtmlParser **必须评测**；通过黄金语义及性能门禁后作只读提取默认快速路径；Lexbor/native 对照；HAP 对照 | HTML 正则万能解析、未经等价验证的全量替换、核心 Newtonsoft.Json |
| 下载 | 原生 Stream/FileStream/RandomAccess、自研 AssetEngine | Downloader 适配（必须实现）、Playwright（必须实现独立进程适配） | 下载统一强制分片，自动播放/处理所有媒体内容 |
| 计划与调度 | 自研 Trigger Engine、Cronos、PriorityQueue、分层时间轮、DRR、租约 | TickerQ 源生成/调度参考；KEDA/静态扩容 | Quartz、Hangfire、引入完整 TickerQ/通用 DAG 工作流引擎 |
| 任务存储 | Npgsql、Microsoft.Data.Sqlite；自有版本化 immutable segment 格式 | FASTER/Tsavorite/RocksDB 仅对照/ADR 后可替换段索引 | 用三套独立权威状态、ORM 作为热路径默认、重写通用数据库 |
| 去重/ID | Hi/Lo、XxHash3/128、精确索引；BCL 集合作基准，稠密段位图 | Celerity/Faster.Map、CRoaring/Roaring、Genbox/FastFilter、Yitter、UUIDv7；候选按语义和实测选择 | 默认每 Spider/Worker 全量 HashSet、假阳性跳过、ID 当数组索引 |
| 缓存协调 | StackExchange.Redis，Redis/Garnet 共用 adapter（命令测试区分） | 原子 Lua/批量授权、PG 配额后端 | Redis 与 PG 各自认定任务成功、双授权 |
| 消息 | RabbitMQ.Client、Confluent.Kafka、PG Notify、Webhook | RabbitMQ 任务唤醒/可靠事件；Kafka 事件流/重放 | 将完整响应默认发 MQ、Flink 作为框架必经路径 |
| 存储 | 本地 NVMe、AWSSDK.S3 | SeaweedFS、云 S3、Means 能力测试；MinIO 仅既有部署/隔离对照（上游仓库已归档，需所有者审查许可和维护风险） | 自建通用对象存储/纠删码协议、Means 独立命名空间前直接写负载均衡 |
| 插件与开发 | .NET AssemblyLoadContext/AssemblyDependencyResolver、MSBuild、dotnet watch、IDE SSH | Natasha Domain / McMaster Plugins 同契约 PoC，Natasha 动态编译可选实验；胜出且 ADR 批准后才入白名单 | 生产直接执行上传源码、强制 NativeAOT 动态 DLL、自己写调试协议 |
| 协议 | ASP.NET Core REST、OpenAPI、Grpc.AspNetCore/Grpc.Net.Client/Google.Protobuf/Grpc.Tools、SSE | 可靠事件游标、批量控制 | 自研 RPC/TCP 协议、传输 CLR 对象或委托 |
| 安全与监控 | TLS、ASP.NET Core auth/JWT、Meter/ActivitySource、OpenTelemetry、Prometheus/Grafana | 隔离容器/现有 orchestrator | 自研密码算法、日志泄露凭据、高基数指标标签 |
| 测试 | xUnit、Microsoft.NET.Test.Sdk、FsCheck.Xunit、Testcontainers、BenchmarkDotNet | 可控故障代理、dotnet-trace/counters、perf | 仅 mock 验收；测试代码混入生产 |
| Platform | ASP.NET Core + SqlSugarCore + PG + Vue3/Vben/vxe-table | 业务端按批准使用身份供应商 | ABP/Furion 等大型套壳作为 Framework 内核、平台直接写任务表 |

允许包仅限上述技术对应的官方/明确上游包和必要传递依赖；OpenTelemetry exporter、Npgsql/Grpc 等必要官方扩展按相同原则纳入锁定清单。FastHtmlParser 若 API/许可不合格则只记录失败，继续用 AngleSharp；不得通过削减选择器语义获得性能。高级算法的目标能力（精确去重、冷热索引、三级存储等）不能因候选库不合格而消失，必须用安全回退实现并评测。选择流程：记录问题/基线→源代码及许可证→同口径正确性→负载收益→依赖安全与运维成本→锁定版本→ADR；未被授权的包只能在隔离评测环境研究，不进入生产工程。

## 4. 对外 SDK、组件与动态执行语义

### 4.1 五个开发者组件，七个内部引擎，三个逻辑平面

Spider 是业务入口，不是整个运行时的所有者。公开组件：Scheduler（动态 Frontier/准入）、Downloader（传输与资产）、Processor（响应解析与派生）、Pipeline（结果处理与交付）、Runtime Engine（生命周期/协调）；SDK 提供 Spider/Operation/Request/Response/Handler/ISpiderClient。保留轻量全局执行观测（Middleware/Observer），不建设通用爬虫 Middleware 链；业务签名、解密是普通 C# 方法；框架固定执行顺序。七个内部引擎：Frontier、Resource、Index、Execution、Asset、Incremental、Cluster。Trigger、Delivery 是运行时专项模块，不另创造同义引擎。依赖方向：SDK → Runtime 契约；Hosting 组合 Runtime/引擎和 providers；组件通过 Abstractions 端口协作。

```mermaid
flowchart TD
  API[API / CLI / Plan] --> R[Runtime / Registry / Run]
  R --> F[Durable Frontier]
  F --> W[Worker / Execution Engine]
  W --> S[Spider operation or handler]
  S -->|controlled send| E[RequestExecutor / Resource admission]
  E --> D[Downloader / Transport]
  D -->|response| S
  S -->|effects: child tasks, results, assets, events| C[Commit coordinator / Pipeline]
  C -->|durable child tasks| F
  C --> DB[Result / object references / Outbox]
```

完整架构及资源图见 [架构图](ARCHITECTURE-DIAGRAMS.md)。控制面管理版本、Run、调度、权限；执行面 Worker 完成业务代码和网络传输；数据面记录权威事实。已取得的业务数据直接进入 Pipeline，不必再通过 Downloader。远程文件才需网络传输。每条 Task 可包含零到多次 HTTP 请求；派生 Task 与结果可共存。声明式派生和命令式受控请求共用 RequestExecutor；后者不能绕过配额或伪装成可逐请求恢复。详见 [01 SDK](../design/01-SPIDER-SDK.md)、[02 Downloader](../design/02-DOWNLOADER.md)、[03 Execution](../design/03-EXECUTION-AND-STATE.md)。

### 4.2 SDK 公共契约

| 契约 | 必须支持 |
|---|---|
| ISpider/SpiderDefinition | 初始化、异步 Seed、Operation/Handler 注册、运行钩子、版本及配置；有限/持续输入，非静态总数 |
| ISpiderClient | 受控 SendAsync、JSON/stream 便捷方法；支持单次显式请求构造回调，仅在当前 Attempt 内存中使用；不得持久化委托 |
| IPluginLoader / IPluginRegistry | 装载、版本注册、路由、排空、卸载；实际实现位于 Hosting/Plugins，经端口供 Runtime 使用 |
| SpiderRequest/RequestSpec | method、URI、headers/body（typed/stream ref）、handler/operation ID/version（必要时持久化业务输入而非临时签名）、context ref、timeout、retry policy、scope、priority、due/deadline、affinity、dedup policy；不可变快照 |
| TransportResponse | status、headers、媒体类型、协议、timings、body ownership；按实际内容路由，不强行字符串 |
| SpiderContext | Task/Attempt/Run、取消、类型化小上下文、受控依赖、EmitRequest/Result/Asset/Event、分页检查点；无数据库实体/全局 mutable Items 作为默认路径 |
| IFrontierStore | Submit/Claim/Renew/Commit/Release/Recover/Query；批量、幂等、逐项确认、事务语义一致 |
| IResourceGovernor | 请求/源/字节/CPU/disk/browser credits；多资源原子预留、释放、计量 |
| ITransport/IContentProcessor | 协议能力、流式、取消、超时与错误分类；无隐式数据复制 |
| IResultSink/IObjectStore/ISegmentStore | 类型化结果、对象能力、暂存/发布/恢复；同库事务与跨库可靠交付分开 |
| ITriggerEngine/IClusterCoordinator/IEventPublisher | 计划、节点分区和事件；可换 provider；不泄露实现 |
| IRunController/IRuntimeClient | 运行中提交、暂停/恢复/取消、进度、查询、订阅、权限、幂等键 |

拟议示例（实际方法名可细化但语义不得改变）：

```csharp
public sealed class ProductSpider : Spider
{
    public override async IAsyncEnumerable<SpiderRequest> SeedAsync(SpiderSeedContext context)
    {
        await foreach (var id in context.ReadInputAsync<long>())
            yield return Request.Get($"/product/{id}", handler: nameof(ParseProductAsync));
    }

    public async ValueTask ParseProductAsync(SpiderResponse response, SpiderContext context)
    {
        var p = await response.ReadJsonAsync<ProductDto>(context.CancellationToken);
        await context.EmitResultAsync(p);
        await context.EmitRequestAsync(Request.Post("/resources",
            new ResourceQuery(p.Id, p.ResourceToken), handler: nameof(ParseResourcesAsync)));
    }

    public async ValueTask ParseResourcesAsync(SpiderResponse response, SpiderContext context)
    {
        await foreach (var r in response.ReadJsonItemsAsync<ResourceDto>(context.CancellationToken))
            await context.EmitAssetAsync(new DownloadRequest(r.Url));
    }
}
```

上述 API 不要求任务数量、不需要调用者管理 Slab/模板/Redis/MQ。稳定 handler ID 由显式注册或生成器确定，不能靠重命名后仍能恢复的假设；持久化 Handler 名称/版本和数据 schema，禁止保存 CLR delegate、闭包、任意类型名称反射实例化或未授权凭据。数据源会话亲和（例如必须在同一授权会话内完成 A→B）作为调度属性；敏感上下文加密并引用，不盲目复制父请求所有 header/cookie。普通回调允许发现任意层次请求；一般不需要预先构建整个 DAG。需要 fan-in 的业务用显式依赖计数及 seal，环依赖拒绝或由 Spider 用游标循环表达；不能将重复访问永久去重误伤合法循环刷新。

### 4.3 固定执行器、轻量 Middleware、业务方法与 Pipeline（核心裁决）

MUST NOT：通用 Middleware Chain、全局业务签名 Middleware、`PrepareWith("sign-id")`、强制 IRequestPreparer 注册、任意排序的拦截器。框架统一资源准入、授权、网络、观测、重试与提交；Spider 使用普通 C# 方法显式构造、签名、解密、解析；短时签名在实际发送许可获得后构造。延迟任务持久化业务输入与 Operation/Handler ID，在领取时重建请求；不得持久化闭包、临时 HttpClient 或短期签名。固定方法调用即可完成公共功能，不建设为扩展而扩展的总线。保留 Runtime/Observability 的轻量全局执行观测：Run 生命周期、Task Attempt、物理 Request 三类固定边界；开始/完成通知仅含脱敏不可变快照，不持有插件实例/响应/委托，不提供 next 或业务流转。普通诊断可降级，核心状态与资源准入不可禁用。详见 [04](../design/04-MIDDLEWARE-DECISION.md) 与 [11](../design/11-OBSERVABILITY.md)。

Pipeline 是独立结果处理分支而非所有请求的必经传输阶段；仅在有数据/资产/事件/子任务需要提交时处理对应 effects，并通过提交协调器保证原子派生。任务无输出也必须提交终态。共享实例明确线程安全，禁止每请求反射构造、重复初始化、无界 Task.Run。独立执行池使用 bounded Channel、数量/字节预算及取消协议；类型化 effects 保留强类型，不使用万能字典。详见 [04 Middleware 裁决](../design/04-MIDDLEWARE-DECISION.md)。

### 4.4 现实示例与完成判定

100 个 SKU → 商品详情 → 动态资源列表 → 多个签名下载地址；同时游标分页从当前响应得到下一 cursor，另一个 Spider 一直发现链接。8 小时大文件只占自己的执行状态、受控缓冲与必要带宽，不阻塞短请求。每次回调可产生零到多条结果、请求、资产和事件；结果不应该被 Union 错误建模成互斥的几个对象。有限 Run 只有外部生产者及 Seed 已 seal、无待领取/活跃/可重试/未展开任务、无未完成派生及跨分片传递、依赖达到终态时才能结束。持续 Run 不自动完成。进度显示 discovered/admitted/duplicate/ready/leased/active/retry/succeeded/dead/cancelled/unexpanded/transfer pending、吞吐和最老等待；未知总数时 progress denominator=已发现或已接收，不是总完成百分比。

## 5. 生命周期、任务状态机及原子派生

### 5.1 身份和状态约定

| 实体 | 定义 |
|---|---|
| Solution / Spider / SpiderVersion | 业务代码包、能力、授权数据源与版本；Run 固定内容哈希、配置及 schema 快照；并发等明确允许运行时变更的资源策略按 revision 独立管理 |
| Plan / Run | 定时/事件计划与一次运行实例；一 Run 可无限输入但有生产者 seal 契约 |
| Task | 一个可重试、可恢复、可围栏提交的逻辑步骤，不等于一个 HTTP 请求 |
| Attempt | Task 一次领取/执行，独立 lease epoch、错误、指标 |
| Asset | 独立二进制任务和对象引用，关联多业务结果；下载进度与 Run 结果分离 |
| Event | 已发生事实，投递是独立过程；重复传输不重复业务生效 |

Run: Created→Running→Pausing→Paused→Running；Running/Paused→Cancelling→Cancelled；Succeeded/CompletedWithErrors/Failed 为终态，按终态失败策略判断。Task: Blocked→Ready→Leased→Running→Succeeded/RetryWait/Dead/Cancelled；RetryWait 到期→Ready；过期 lease 可重领（epoch++）；外部输入和动态派生皆受 Run 状态校验。Worker: Joining→Active→Draining→Offline/Expired；不可将 Worker 状态和 Task 状态混用。

- Pause 默认 Drain：durable command revision 更新后停止新 claim，允许此前有效 lease 按旧策略完成及提交其子任务（子任务进入暂停待执行状态）；HardPause 显式取消/释放，拒绝旧 epoch 的提交。Paused 表示已完成所选暂停屏障，而不是命令发出瞬间。Resume 新 generation；Cancel 硬围栏新执行和未授权提交，已提交副作用不反向删除。命令幂等并有审计及可查询 operation ID。
- 单库 claim/命令采用同一 Run control 行锁或可证明等价的协议；多库 command 启动后每 shard 应用 revision 和 claim gate，API 返回 Accepted/Pausing，所有目标分区确认屏障后才宣布生效。失联 shard 不能继续无限发放旧 grant；规定 TTL 和 fence，超时状态为未完成。不能假设跨库同时更新或全局即时暂停。
- 任务续租与网络请求分离；长文件可持续续租，租约 60s/续租 20s 为起始配置，不等于执行 deadline。Worker 失去权威租约停止领取、按安全策略取消或等待，不能过期提交。
- 失败分类：传输暂时故障/429/5xx/超时（符合幂等及授权可重试）、解析或 schema 错误（有版本和死信）、永久 4xx/未授权（终态或业务规则）、资源限制（延迟/退回而非忙循环）。重试指数退避+抖动、最大次数/总时间、遵守 Retry-After、非幂等操作不盲重发。重试保持 TaskId，增加 Attempt；人工重放定义新 attempt 或新 Run 策略，保留审计。

### 5.2 原子派生（Atomic Fan-out）和未知总量

同库一次事务验证父 task lease 与 run 政策，写结果/资产引用、子任务（稳定 child key、精确去重）、父任务终态、outbox 与计数增量。若子任务归另分片，在父事务保存 durable dispatch/outbox，消费端 Inbox/幂等登记成功后才完成转移确认。禁止先成功标父任务再丢子任务，禁止跨库假原子。一个父响应产生 100 万后续请求时：流式 Emit 分批持久化，记录 parent handler version、稳定分页游标/ordinal、派生批次 ID；每批原子提交和幂等去重；最终 seal 后父 task 才成功。若父响应不可重放（临时 URL、动态数据），先保存授权范围内可恢复响应/生成上下文或明确重新采集策略；不能假定重请求一定返回同一数据。前批已交付的结果用稳定幂等键；外部不可逆副作用只通过具备幂等契约的 delivery。

完成检测：所有 ingress producer 的租约/封口状态、L3 未展开计数、每分区 pending/active/blocked/retry 及在途转移 outbox/inbox 均纳入。禁止仅看队列空或瞬时 sum=0；在 Run 最终化屏障中拒绝新 ingress，等待各 shard 确认最新 revision 及 transfer 水位，再提交终态。无限 producer 未 seal 不可自动完成。动态上下文、游标、父子关系不能放在纯内存 dict 中成为唯一事实。

## 6. 身份、索引与去重

### 6.1 ID 与寻址

#### 6.1.1 分离身份、业务去重键和内存位置

- GlobalTaskId：跨进程稳定、64-bit 正整数、用于数据库 FK 和 API。JSON 返回十进制字符串，避免 JavaScript 超过 2^53 的精度损失。
- DedupKey：语义身份，由 scope + source + normalized request/业务实体 + 操作类型 + 必要版本组成；不同轮次可重新执行。不是随机 ID。
- LocalOrdinal：不可变 L3 段内稠密位置；L1 SlotHandle 为独立的可复用槽位加 generation。均由框架分配，与业务 ID、URL、BFS 和完成顺序无关；不直接对全局雪花 ID 分配数组。L1 默认不用固定任务 Slab；只有短期缓存句柄的可选复用实现才使用 generation，见第 7 章。
- AttemptEpoch：任务领取代次，单调增长，防旧执行者覆盖。不能用时间戳替代原子代次。
- EventId/AssetId：事件独立幂等键；资产用 SHA-256 内容标识（必要时验证字节长度/内容与租户权限）。

#### 6.1.2 候选方案

| 方案 | 生成路径 | 优点 | 缺陷 |
|---|---|---|---|
| PG BIGINT sequence CACHE | PG 序列分配 | 8B、简单、索引局部性较好 | 连接/数据库依赖、空洞、多会话并非严格递增 |
| 号段 Hi/Lo（推荐 GlobalTaskId） | PG 原子分配号段，节点本地计数；双缓冲预取 | 每 ID 无网络、无时钟回拨、可批量预留 | 空洞、跨节点非全局顺序；PG 故障时用完号段停止 |
| Yitter 雪花漂移 | 时间位+Worker+序列，逻辑时间漂移 | 8B、节点自主生成、适合跨独立库 ID | WorkerId 租赁/复用、回拨、漂移、位预算；不可假定全局严格有序 |
| UUIDv7 | 时间排序前缀+随机/计数部分 | 跨组织无需统一分配中心 | 16B 索引及传输、概率唯一、同毫秒顺序不保证 |
| Dense ordinal / range identity | 段内连续位置 | O(1) 直接寻址，极低内存 | 必须限定作用域；跨段或业务实体映射需索引 |

**裁决：默认 Hi/Lo + 段内 ordinal + L1 slot/generation；可替换 Snowflake/UUIDv7 provider。** 不使用 ID 生成速度推断数据库查询速度。B-tree 页密度、并发插入热点、索引大小、WAL 和任务键真实分布都必须单测。全局 ID 不是权限凭证，也不代表执行时间。若有多独立 PG 分片，须从同一分配权威取得互不重叠号段，或显式编码 shard namespace。

号段 SQL（示意）：
```sql
UPDATE runtime.id_allocator
SET next_id = next_id + @block_size
WHERE namespace = @namespace
RETURNING next_id - @block_size AS start_id, next_id AS end_exclusive;
```
事务持久确认后方可使用；进程内批量发号和 thread-local range 减少共享原子热点；预取失败不可重用历史号段。数据库恢复至旧时间点或灾备切换必须保证 allocator 高水位不倒退（同步持久化或新 namespace/epoch）。建议测试 1K、16K、64K、1M 号段大小，按发号速率、空洞和故障窗口选择。

Snowflake 适配器测试 worker ID 分配唯一性、时钟回拨、逻辑漂移上界、时钟位耗尽、节点重启复用、旧主写入等。禁止承诺生成的 ID 无间断或可直接作为大数组下标。用户提及的 Mars 没有定位到唯一可信的 ID 库，本规范不杜撰实现；只有获得确切仓库及批准才加入对照。

参考：[Yitter](https://github.com/yitter/IdGenerator)、[IdGen](https://github.com/RobThree/IdGen)、[Leaf 号段](https://github.com/Meituan-Dianping/Leaf)、[PG sequence](https://www.postgresql.org/docs/current/sql-createsequence.html)。

### 6.2 精确索引与过滤器

#### 6.2.1 不使用每 Spider 一个百万级 HashSet 的默认结构

去重层按 scope 分区，而不是按 Worker 重复构建；同一工作集由一个逻辑分区 owner 维护热索引，其他节点通过批量操作访问或使用可重建只读快照。数据库唯一约束/精确索引是最终并发判定者；内存缓存不可直接承担全局正确性。独立业务作用域有必要隔离；避免不同授权用户共享敏感数据。

业务键的规范化规则由 Spider 声明：HTTP method、原始或语义 URL、必要请求体、版本、数据源、授权范围和业务 task kind。不得盲目删 query 参数/重排参数，尤其签名、重复参数、分页和非幂等请求。哈希相同不等于语义相同；使用完整规范键精确比较，或持久化 fingerprint+collision bucket。若仅以 128 位摘要为键必须明确概率语义，不宣称绝对零碰撞。外部不可信输入使用抗碰撞/抗哈希洪泛机制与长度上限。

#### 6.2.2 结构选择矩阵

| 数据形态 | 结构 | 精确性 / 复杂度 | 适用场景 |
|---|---|---|---|
| 稠密 ordinal | 分段 bitmap / bit-packed state array | 精确，O(1) 访问 | 已领取/完成/失败标记、段内索引 |
| 稀疏整数 ID、区间较多 | Roaring Bitmap（含 64 位候选） | 精确，容器自适应，支持批量集合运算 | 任务集合、差集、批量恢复 |
| 动态任意键 | 分片 Swiss-style / Robin Hood 开放寻址 | 精确（验证完整键），平均 O(1) | 活跃去重索引 |
| 普通通用对象 | BCL HashSet / Dictionary | 精确，基线 | 小规模/非热路径 |
| 大量可变 key 的磁盘查询前置筛选 | Blocked Bloom、Cuckoo/Counting、Quotient filter 候选 | 概率性；可变/删除语义各异 | 热冷过渡期间负查询加速 |
| 不变封存段 | XOR / Binary Fuse / Ribbon 候选 | 概率性、较紧凑；构建后不更新 | 冷段查询避免无意义磁盘 I/O |
| 不变且已知全量 key | 排序数组 + 二分/批量归并；MPHF + 完整键验证 | 精确验证后成立 | 完成任务冷索引、只读字典 |
| 跨节点/超内存 | PG 唯一索引，或分区持久 KV (Tsavorite/RocksDB) 候选 | 依赖一致性契约 | 权威去重/冷索引 |

Swiss table 用少量控制字节保存 hash tag，SIMD 同时检查一组槽位，减少随机内存访问与完整键比较；Robin Hood 控制探测长度；两者都要测试负查询、删除、扩容、热点并发、劣化输入和键长度。Celerity/Faster.Map 是直接 .NET 候选，不仅仅是理论算法；当前仅核对项目说明，不承诺其线程安全或速度优于 BCL。通过分片单写者、批量消息或明确同步，不能把非线程安全容器直接共享。

Roaring 对低密度块用数组、高密度块用位图、连续段可用 run 容器；native wrapper CRoaring 的 P/Invoke 成本需要按批量操作测量。对单个稠密位测试，自研纯托管位图可能更便宜，不默认跨 native 边界。

#### 6.2.3 极端规模内存预算（理论，不是实测）

| 元素数 | 1 bit/稠密 ID | 4 bits/状态 | 仅 8B/ID | 仅 16B/指纹 | Bloom 0.1% 最优位数 |
|---:|---:|---:|---:|---:|---:|
| 100 万 | 0.119 MiB | 0.477 MiB | 7.63 MiB | 15.26 MiB | 1.71 MiB |
| 1,000 万 | 1.19 MiB | 4.77 MiB | 76.3 MiB | 152.6 MiB | 17.14 MiB |
| 1 亿 | 11.92 MiB | 47.68 MiB | 762.9 MiB | 1,525.9 MiB | 171.4 MiB |
| 10 亿 | 119.21 MiB | 476.84 MiB | 7.45 GiB | 14.90 GiB | 1.67 GiB |

哈希表还有槽位、装载因子、元数据、对象头、扩容峰值；Bitmap 取决于 ID 值域而非仅元素数。因此不能给任意 64 位雪花 ID 直接申请 bitmap。若 100 个 Worker 各持有一亿个 8B ID 的副本，理论裸数据就约 74.5 GiB，真实可能更大。应使用共享分区、局部缓存、快照和批量操作。

Bloom 理论 m=-n ln(p)/(ln2)^2，p=0.001 时约 14.38 bits/key。Binary Fuse/XOR 可实现更紧凑的只读过滤，但不支持任意在线新增；过滤器正命中必须查询精确索引。过滤器负命中只允许优化查询，最终 insert/upsert 仍需唯一约束（防并发竞态和陈旧快照）。没有精确记录不得跳过任务。

#### 6.2.4 热索引、过滤器与持久索引的组合

```
canonical key → hash/fingerprint → partition
   → active exact map (small mutable)
   → immutable segment filters (Binary Fuse)
   → exact durable key lookup (only relevant segments)
   → authoritative INSERT ON CONFLICT / exact lookup
```

冷段封存时构建过滤器并将版本、checksum、key count 与 segment manifest 一起持久化。构建失败时保留旧索引或直接走精确查询。可变 delta 与封存段必须一起查询；压缩合并后原子切换 manifest；没有经过版本校验的负结果不得当作事实。Cuckoo/Counting 支持删除不代表安全随意删：必须跟踪真实插入、容量失败和计数溢出。任务删改用 tombstone/保留策略。

#### 6.2.5 哈希选择

- 运行时非安全 hash：System.IO.Hashing.XxHash3 / XxHash128 为基线，对比 [RapidHashSharp](https://www.nuget.org/packages/RapidHashSharp)、WyHash 等；不通过替换哈希掩盖真正的 I/O 瓶颈。
- 内容寻址、完整性：SHA-256 默认；可评估 BLAKE3（需要 .NET 实现/native、许可证与验证），安全场景不能使用非加密 hash。
- 业务变化：规范字段编码（固定字段顺序、类型、null/空、Decimal、时区、编码）+ 版本化摘要。避免每个字段拼接 string 后再转 UTF-8。

源码/项目入口：[Celerity](https://github.com/marius-bughiu/Celerity)、[Faster.Map](https://github.com/Wsm2110/Faster.Map)、[CRoaring](https://github.com/RoaringBitmap/CRoaring)、[Roaring.Net](https://github.com/k-wojcik/Roaring.Net)、[Genbox/FastFilter](https://github.com/Genbox/FastFilter)、[FastFilter Go](https://github.com/FastFilter/xorfilter)。候选以本地压测和正确性验收决定，不保证全部采用。

### 6.3 精确去重数据库细则与验收

全局任务 ID、执行尝试、请求指纹、业务实体键、内容摘要独立。默认去重作用域 `(tenant, spider/run or declared cross-run scope, source, authorization scope, task kind)`，由版本化规范化器定义业务键；原始 URL 不一律 canonicalize，POST body/表示/授权上下文均可能改变结果。去重插入是任务接收协议的一部分，不先查询缓存再无约束插入。对可控长度 canonical key 直接 UNIQUE；任意长键禁止强行把整个 URL 塞进受 B-tree index tuple 大小限制的索引：使用 `(scope, fingerprint)` bucket 行短锁 + 完整 key 比较 + collision ordinal，保存 key bytes/ref，事务内判定；同摘要路由同一 shard，明确 hash/version。正常摘要冲突与人工构造碰撞必须正确。重试不是新 dedup key；跨 Run 周期刷新由业务规则允许。

默认 BCL 精确 map 用于有限局部缓存，绝不全量复制；Bitmap 仅用于已分配的稠密段内状态，非真实请求去重。必须实现 `IExactKeyIndex`、`IReadOnlySegmentFilter`、`IMutableKeyCache`，分段封存支持 Binary Fuse 或 XOR 候选通过验收后启用；否则使用精确查询。高级过滤器和 SIMD 索引必须在同样错误语义、真实 URL 长度/随机度、重复比例、动态增删及多线程场景下对照，至少获得 15% CPU/op 或总内存收益且 p99 无超过 10% 恶化才替换默认路径。密集位图、Roaring、Swiss/Robin Hood、Blocked Bloom、Binary Fuse 是不同使用条件下的策略，不要求全部算法自研或同时使用。所有去重验收以真正输出集合与基准完全一致为准。


## 7. 三级 Frontier、持久化与冷段

三级的本质是数据温度及职责不同，不能是三个可独立修改的任务真相。保留统一状态机、分层存储、版本和恢复协议。

| 层 | 物理形态 | 保存什么 | 持久性 |
|---|---|---|---|
| L1 Hot | 进程内有限内存：紧凑描述符、ready Channel/rings、byte credits、时间轮、有限缓存 | 短期等待队列、独立执行状态、有限索引、执行中的受控字节 | 可丢弃，重启从 L2 重建 |
| L2 Warm | PG/SQLite 权威元数据与可调度索引 | Run、Task 状态、租约、优先级、due time、去重、结果引用、计划、Outbox、L3 manifest | 事务提交后才确认 |
| L3 Cold | 本地 NVMe 段/共享持久化对象存储、可校验 append-only segment、归档及可选本地 spool | 大型不可变请求定义、待展开任务块、历史任务、原始数据、文件检查点/暂存结果 | manifest 绑定内容版本与可用性；不能将单机未复制 spool 当作集群确认 |

### 7.1 具体数据布局

L1 短生命周期队列拟议描述符（目标 32–48B，经 Unsafe.SizeOf 验证；不限制实际任务上下文大小）：TaskId(8), LeaseEpoch(8), BodyRef/Ordinal(8), RouteKey(4), Flags(2), PriorityClass(2)，附加必要 Deadline/预算或通过 sidecar 索引查询。不要保存 CLR HttpRequestMessage、整条 URL、字典和 DTO 对象。默认有界 Channel<TaskDescriptor> 或单所有者 ring；描述符出队后立即释放队列位置，执行上下文独立持有最小必要状态。SoA/紧凑 Slab 仅用于短生命周期队列、独立缓存或固定不可变段；若采用可复用句柄则验证 generation，禁止长任务钉住整块内存。每分区有限 hot window，按 Worker credits 领取，不因总 backlog 增长而扩大。

L2 schema：runtime.run、runtime.task、runtime.attempt、runtime.plan、cluster.worker、runtime.checkpoint、frontier.key_index、frontier.segment_manifest、frontier.block、assets.object、assets.reference、events.outbox、events.delivery、events.inbox。Task 热列为 id/run/source/type/state/due/priority/owner/epoch/lease_until/request_ref/attempt_count，长请求和错误详情不放热列。索引设计：ready partial index（分区、优先级桶、due、id）、租约过期 index、run/id 状态查询、精确去重唯一索引。动态优先级不能导致全量重写；配额与公平在内存调度层计算。PG 分区的 unique 约束必须包含分区键；跨分区唯一性使用单独 key registry 或按同一 dedup scope 路由。只选择必要列，不使用 RETURNING *。

L3 segment：header(magic, format version, partition id, segment id, schema hash, creation epoch) → records(length + checksum + payload) → sparse offset index / optional filter → footer(record count, total length, digest)。采用 append-only 与 immutable sealed segments；长度、checksum、版本、压缩 codec 明确。禁止把 CLR struct 原始内存布局当长期格式。单段初始目标 64–256 MiB（上限与页容量配置），按写入吞吐、seek 代价、压缩与恢复测量。小记录批量写；压缩可选 Zstd/Brotli，以 CPU 成本换取 I/O，索引与随机访问块单独处理。

候选：FASTER Log 用于日志与恢复；Garnet/Tsavorite 用于 hybrid log/内存 SSD 多层 KV；自有 immutable segment 格式用作便携冷存储，评估 [RocksDB](https://github.com/facebook/rocksdb) 作为磁盘精确索引对照。不得同时引入多个权威 KV。Tsavorite 现有 API、包边界、license、checkpoint 格式及并发语义需实际验证，暂不声称可直接嵌入或替代 PG。

### 7.2 三级数据流（冷热移动与任务块展开）

1. 小批任务：TaskPlanner 批量生成并在 L2 插入；大型请求体先写 L3，持久化后在 PG 同一事务引用内容。
2. 极端批量种子：L3 封存任务块，PG 记录 block manifest、generation、ordinal range、cursor、预期数量与完整性摘要；块自身是持久任务定义，L2 中未展开工作由块表示。入队成功定义为块和 manifest 均确认。禁止声称所有十亿任务均已有逐条 PG 行。
3. 调度优先选择已经物化的 ready tasks；按低水位展开 L3 block 一批 ordinal，事务中 insert task（唯一 block_id+ordinal）、精确去重、推进 durable cursor、维护计数。崩溃前未提交的展开可重复。
4. L2 批量租约 → L1；未领取任务不从 PG 删除。L1 运行完成后提交结果/状态/Outbox。
5. 已结束任务在超过保留期、无未投递依赖且无需在线修改时，生成不可变归档段；校验并持久化后原子切换 manifest/归档引用；完成验证再删除或 detach 旧分区。任务唯一身份、必要审计与去重索引仍可查询。活跃租约不能搬迁到冷段。
6. 当 L2 暂不可写，Worker 允许已有租约范围内暂停/有限处理，将未提交结果写 local spool（配额、checksum、fsync）；**spool 不是成功确认**。恢复后按 lease/fence 校验，失效结果不得直接提交，只能按安全可复用策略交由当前 owner 重用，否则重采。L1/L3 磁盘都满时停止领取，不丢已确认任务。

L3 块任务不支持无索引的任意全局优先级：块记录 source、priority class、due range；需要单个任务即时调整时先物化该 ordinal 并记录覆盖状态，避免重复展开。若需要所有任务实时随机修改，选择全量 L2 rows 模式。用户可在启动 Run 时配置存储策略，但协议统一。

### 7.3 崩溃一致性和迁移顺序

- 创建段：临时文件 → flush/持久化（文件系统需保证目录元数据持久）→ rename/对象提交 → checksum 验证 → PG manifest commit → ACK。
- L3 已写、PG 未提交：孤儿段保留宽限期，GC 基于 durable manifest 对账，不误删上传中段。
- PG manifest 已提交：共享段必须在目标故障域内可读取；本地独占段只用于单机模式或具备明确复制/亲和性策略；禁止其他 Worker 假定能访问原节点磁盘。
- 迁移冷段：先写目标并验证，再原子替换 manifest generation，旧读者退出后回收源。采用 read epoch 或引用计数/宽限期，不在读取中删除。
- Worker 崩溃：L1 丢弃；L2 lease 过期重领；L3 block cursor 保留，spool 重新核对；结果和状态的事务已提交则不重采。
- 整机/数据库崩溃：PG WAL 与段 manifest 恢复，校验段与数据库 checkpoint 是否匹配。只有在存储硬件正确刷盘及复制契约成立时才能承诺已 ACK 不丢失。PG 主库永久损坏依赖同步副本或备份策略，不是 L3 自动解决。
- 历史记录回收：定义 dedup retention horizon；跨 Run 历史去重要求保留其精确键，不能仅删除冷段后靠概率过滤器。

参考：[Tsavorite](https://microsoft.github.io/garnet/docs/dev/tsavorite/intro)、[FASTER Log](https://microsoft.github.io/FASTER/)、[Garnet recovery](https://microsoft.github.io/garnet/docs/getting-started/configuration)。

### 7.4 真实任务编码：四种布局，不是四种 Spider API

| 表示 | 格式 | 适用条件 | 默认行为 |
|---|---|---|---|
| ExplicitTask | L2 独立行＋不可变 request spec/ref | 动态链路、复杂 POST、未知数量、单任务频繁修改 | **正常默认**；逐次发现并提交 |
| TemplateBlock | L3 共享模板、配置版本及参数列 | 已有一批相同 method/header/handler、不同 SKU/参数 | 仅对已知批次透明编码；允许随机 ID |
| RangeBlock | 有界 start/end/step、确定生成器及快照 | 已确认稳定有限页码/输入范围 | 仅明确给出范围，不能猜测网站编号或 cursor |
| PackedSpecBlock | 变长 URI/body 字节区、offset table、逐页压缩 | 大量无规律但已发现的请求、历史归档 | 编码可无压缩，随机访问不需解压整段 |

四种布局仅影响存储，不改变执行语义。对任意流式输入，使用 ExplicitTask；当可测批次共享内容且压缩收益成立才封存到 L3。未知的未来子任务不占存储、不算积压；已知输入也不强制一次性全量物化。模板绑定配置/Handler/参数 schema/授权上下文版本，不能盲目继承 cookie 或修改签名 URL。例 100 万个任意 64 位 SKU，假设独立编码 240B、模板参数 8B，**仅请求定义**理论从 240MB 到 8MB 加模板；不包含所有必要索引/状态/租约/数据库开销。真实压缩率必须按同一数据、同恢复语义、完整物理空间测量；高熵数据走 raw。

每页 64KiB–1MiB，段 64–256MiB 初始配置；页 header 记录 magic、format version、codec、record count、长度、checksum，footer 为页偏移与段 digest。变长字段 offset 32bit 仅在页范围保证不溢出时使用；段内 ordinal 是稳定身份，不随 compaction 改变；可变状态/override/tombstone 在 L2。展开前读取校验页，再锁 manifest/cursor/generation，`UNIQUE(block_id,ordinal)` + canonical key 精确插入，cursor/计数/重复状态同事务。单任务取消/改优先级先登记覆盖项，展开时检查；需要任意实时随机修改的任务选择 ExplicitTask。取消 Run 不同步更新全部行。冷段回收必须考虑读者、任务引用、审计与去重保留期。禁止未复制本地 spool 作为集群已确认任务的唯一副本。

> **格式演进与兼容硬规则（设计补充）**：不仅段级 Header，凡页内/子编码布局（如 `PackedSpecPage`）发生字节变更，必须显式递增版本或引入不可歧义的魔数标记（如负值魔数区分 V1/V2），保留存量合法不可变段金样本的读取回归；不能可靠识别的历史格式须 fail-closed 停止升级并输出诊断，严禁试错解码。

### 7.5 L1 队列、执行状态、长任务的所有权

- ReadyQueue 只负责等待；出队即归还槽位或引用。没有 Slab 整批完成屏障；普通 HTTP、CPU、Asset、Browser 各有执行窗口，长文件只占自身状态/实际缓冲/额度。
- MPMC 默认 bounded Channel；单所有者调度器内部允许 Ring Buffer。不得用 List.RemoveRange(0,n) 作为 FIFO，禁止每次出队深 Clone。自研 SPSC/MPSC 路径必须证明并发正确和收益；回退到 Channel 不改变契约。跨 async 不借用已释放槽位；确有重用缓存句柄才加 generation，绝不强制所有任务跨生命周期持有 slot。
- 所有 active/prefetch/ready 的数量预算与在途字节预算独立。持久 backlog 增长不扩大 L1。队列关闭、取消、租约过期、进程退出都释放本地资源；L2 保留事实。单个长任务允许持有有限状态数小时，缓冲按需租借，不能占据其他任务所在批次。
- 磁盘满、数据库慢、对象存储不可达时停止新增领取，已有 lease 按策略完成/安全释放；不得在队列满时丢弃已确认任务。动态 fan-out 的 producer 与 consumer 互相限速，禁止所有处理器阻塞等待同一已满队列的写入；批量 durable emit 与后续调度分离，保留提交专用容量，避免循环背压死锁。


## 8. 调度、时间轮、触发与资源治理

### 8.1 任务领取与提交

Run、Task、Worker 的状态及暂停屏障以第 5 章定义为准。

PG 领取伪 SQL：
```sql
BEGIN;
-- claim 和 pause 通过同一 Run 行锁/分区调度所有权协调；禁止无锁读状态后发任务
SELECT state, generation FROM runtime.run WHERE id=@run FOR SHARE;
-- 应用验证 state=Running
WITH picked AS (
  SELECT id FROM runtime.task
  WHERE run_id=@run AND state=0 AND available_at<=clock_timestamp()
  ORDER BY priority_bucket DESC, available_at, id
  LIMIT @n FOR UPDATE SKIP LOCKED
)
UPDATE runtime.task t SET state=1, lease_owner=@worker,
  lease_epoch=t.lease_epoch+1, lease_until=clock_timestamp()+@lease
FROM picked WHERE t.id=picked.id
RETURNING t.id,t.lease_epoch,t.request_ref,t.source_id,t.lease_until;
COMMIT;
```
实际按分区批量领取；PG 使用数据库时钟，Worker 本地耗时用单调时钟。控制行共享锁会增加热 Run 压力，必须 Benchmark；可比较独立分区 owner、epoch/CAS 批量协议，保证 pause 与 claim 的线性化语义。不要在 HTTP 下载期间持有数据库事务。

续租按 Worker/分区批量执行；租约例 60s，20s 心跳，配置适配大文件任务；必须验证 lease epoch。完成时先锁定并验证状态/owner/epoch/到期及 Run 政策；写业务结果（同库参与事务或 durable generic result）、任务终态、子任务、Outbox 一次提交。批量 COPY 到 staging，按唯一 ID JOIN 并验证有效集合，只提交被接受任务；不能先写外部不可逆副作用再检查围栏。精确结果幂等键为 TaskId/业务版本；第三方副作用必须有幂等契约。超时、断连、429、5xx 等分类并有限退避；终态 Dead 支持审核重放。

### 8.2 全局多维资源调度

中央 Coordinator 不传输所有响应体。每 Worker 报告可用 credits（请求、字节、CPU slots、disk queue、browser slots、bandwidth）；Coordinator/partition owner 分配站点授权配额与 solution quota。请求按 origin+授权策略组织连接组，每个来源及授权作用域的所有节点必须共享同一约束。默认 PG 权威事务配额；Redis/Garnet 原子授权仅作为同一配额域的互斥候选（通过 D08 后 ADR）；网络分区时保守停止或按已授予配额运行，不允许重复授予。

按层次 Tenant→Solution→Spider→Run→TaskClass 组织公平队列，Source/Domain/IP 是横切硬约束而非只能位于一条树分支；详见 [08 Concurrency](../design/08-CONCURRENCY-OPTIONS.md)。按成本组织 active queues；DRR 根据估计成本（字节/CPU/请求许可）发放 quantum，结合优先级 ageing；不一次领取超出 credits 的任务，不让长文件堵塞 JSON。实际实现可分离多资源 admission：统一顺序原子预留/失败归还，避免资源死锁；CPU slots 仅在处理阶段持有，不因等待网络而占用。未知长度用动态 byte credits，逐块获取，不预留无限数据。通过端到端下游拥塞调节请求发放，不能简单按 CPU 自动无限增长。

本地队列以有界 Channels 为通用基线，同时定义 IReadyQueue；BFS 仅作为可选遍历策略，不决定地址连续性。默认以分层资源调度、源内 FIFO、依赖关系为准。针对 SPSC/MPSC、有固定消费者的场景测试 cache-line padded ring buffer、分片单写者、工作窃取。不要盲目 lock-free；每次比较需测试 ABA、内存序、取消、队列关闭、false sharing、NUMA 与多架构。重试队列不挤占新任务；必须有预算、截止时间和公平性。

### 8.3 定时任务：不使用 Quartz，也不使用 Hangfire

直接构建通用 **Trigger Engine**，使用 [Cronos](https://github.com/HangfireIO/Cronos) 只解析 Cron/计算下一次发生时刻（仓库属于 HangfireIO 组织，但不依赖 Hangfire 任务系统）。支持 Cron、固定间隔/固定时点、一次触发、外部事件、依赖触发、日历排除、时区 DST、misfire(跳过/合并/补跑有限次数)、overlap(允许/排队/禁止/替换)。计划 schedule revision 和 trigger occurrence 唯一键，Run 创建与 next_fire 更新同事务；多 Coordinator 通过 PG 事务租约。计划状态放框架，业务平台负责配置何时采集什么。

Delay Engine：L2 due-time B-tree/分区索引，近端 L1 hierarchical timing wheel（候选 10–100ms tick，级数覆盖秒/分钟/小时），远端事件不全部驻内存；精确 deadline 使用小根堆 PriorityQueue。轮槽存紧凑 TaskRef，基于单调时钟，执行前再检查 durable wall-clock due time；漏 tick/时钟跳跃需 catch-up bounded。定时器重启从 due index 恢复；避免一百万 Task.Delay/Timer 对象。事件通知（PG LISTEN/NOTIFY、Redis pubsub、MQ）仅加快唤醒；低频兜底查询防漏。时间轮插入/删除可 O(1) 期望，槽内突发/级联仍有成本，基准必须覆盖同时到期。

[TickerQ](https://github.com/Arcenox-co/TickerQ) 的源生成、调度可视化可研究，但其完整 Job 模型与内核重叠；[现有许可变更记录](https://tickerq.net/docs/changelog) 还须审核。仅使用 Cronos + 自研触发器，不把 TickerQ 列为强制运行时。参考时间轮 [HashedWheelTimer](https://github.com/wangjia184/HashedWheelTimer)，算法参考而非照搬旧代码。

### 8.4 调度算法落地约束

调度循环先处理 due 与依赖就绪，再以 priority bucket + ageing 防饥饿，按 Tenant/Solution/Spider/Run/TaskClass 层级 DRR（Source 为横切约束） 决定候选；以估计成本归一化 quantum，最后 ResourceGovernor 原子 reserve，失败归还并延迟重试。并发计数不代表字节预算；CPU 执行许可只在计算时持有，长文件的请求 slot、每块内存、磁盘及网络分别记账。未知长度逐块获取额度；连接组和 idle handler 数量有上限。分布式 grant 不在每次请求访问 Redis/PG，窗口必须满足源限额；本地单调时钟计时与权威窗口协调，配额用完不能擅自补发。优先级修改不扫描 backlog；BFS/DFS 作为业务图遍历策略，默认不是严格层级 barrier。必须测试慢站点、大文件、重试风暴、源热点、同权重公平和低优先级最终执行。

Trigger Engine 与普通 task retry 分离：计划是 durable occurrence，retry 是同 task 新 attempt；计划 Cronos 计算不代替事务调度。层级时间轮明确 tick、跨度、bucket 容量、级联、取消、重启 catch-up；只加载近端有限窗口，远期由 L2 索引；PriorityQueue 负责精确 deadline；时间轮不是权威存储。触发器不得依赖 Quartz/Hangfire/TickerQ 运行时。


## 9. HTTP、文件和资产执行

### 9.1 原生协议栈与自研执行层的边界

HttpClient → SocketsHttpHandler → .NET 网络/TLS/QUIC → OS。SocketsHttpHandler 是 HttpClient 的底层 handler，不是自行实现协议。自研内容包括 connection group manager、request admission、流式响应消费、超时与取消、重试策略、站点限额、指标、下载策略；不重写 TLS、HTTP/2/3、DNS 库或压缩算法。只有 .NET 原生基准与 profiler 证明协议栈本身是限制时，才对比 libcurl 等替代 transport adapter，不改变公共 SDK。

- handler 按来源及安全/凭据/代理策略分组，复用连接、设置连接寿命与 idle timeout；不得每请求 new HttpClient/handler。限制连接池数量、空闲来源回收；不能跨授权作用域误用 Cookie/凭据。HTTP/2/3 多路复用需按服务器能力与流限制选择，不能强制升级。
- header-first SendAsync(ResponseHeadersRead)，响应头/读空闲/整体 deadline 单独控制，Dispose 和取消传播；确保连接正常释放。小 body 可在明确上限内一次池化读取，避免流式处理的小数据额外开销；大 body 使用流/PipeReader。
- SSRF：协议/域名/端口授权、DNS 解析及实际连接地址约束、重定向逐跳验证、内网/metadata 保护、证书校验、响应大小与解压比上限。日志不得泄露 URL 中令牌、cookie、身份信息。
- 全局和站点令牌桶、并发许可、Retry-After、重试预算；遵守来源授权额度，不通过扩大节点/代理绕过。只对安全可重试操作自动重试。

### 9.2 下载能力矩阵

| 类型 | 路径 | 状态与边界 |
|---|---|---|
| 小文件/图片 | 普通 GET→pool/stream→hash→object/local | 单请求，独立资产并发预算，避免 Range 多次探测 |
| 大文件无 Range | 单连接 StreamingDownloader | 中断重头下载；不可将 200 完整体追加旧文件；可保留合法已完成对象 |
| 有 Range 且稳定版本 | Resume/Multipart | 验证 206、Content-Range、总长、强 ETag/If-Range；防版本混合 |
| 动态文件/未知长度 | Streaming + 硬上限 | 不承诺可续传，使用每次请求的文件版本 |
| 可选 Downloader | Adapter | 仅按策略使用，受同一 request/byte/bandwidth 预算；不能隐藏嵌套并发 |
| Browser/其他传输 | 独立 adapter | 进程隔离、独立 slots，输出统一 Body/AssetRef |

Range 是可选服务端能力；Accept-Ranges 只是线索，实际响应决定。206 的 Content-Range 不一致、416、ETag 变化、返回 200 时按状态重新验证或回退，不能盲拼接。对字节范围要保持表示一致（注意压缩与 identity encoding）；不得将解压后的偏移混为传输偏移。大文件按 offset 写 RandomAccess，完整性校验后原子发布。持久检查点包含 asset_id、source、validator、总长、已落盘区间、hash/chunk checksum、版本；必须先 flush 已写数据，再确认断点。对象存储 multipart 上传记录 upload id/part ETag，恢复对账并清理 orphan。

Downloader 已观察到 ArrayPool、动态 chunk scheduler、缓冲所有权移交，也有每 read 创建 linked CTS、live streaming copy、packetSize*Count 估算等待验证热点（前次已读源码）。保留适配器；只有在可配置分片配额、取消、byte-budget 以及一致性测试通过时才启用；否则采用自有 streaming/resume。参考：https://github.com/bezzad/Downloader/blob/master/src/Downloader/ChunkDownloader.cs 与 DynamicChunkScheduler.cs、ConcurrentPacketBuffer.cs；[RFC 9110](https://www.rfc-editor.org/rfc/rfc9110.html#name-range-requests)。

## 10. 内容解析、内存与 .NET 11

### 10.1 数据所有权与快慢路径

TransportMetadata（状态码、header、编码、长度、timing）与 Body 分离；Body 是表示形态，不按 MIME 类型建立几十个互斥对象；processor 根据 schema/media type 选择。C# 15 union（公开 API）表达 Empty/OwnedBuffer/OwnedStream/StoredRef/ExternalRef；结果可同时产生 records、child tasks、assets、events，因此用 Batch/Effects aggregate，内部的每一项 effect 再用 Union 表达，不错误地让可共存结果互斥。接口如下为设计草案：
```csharp
public union Body(EmptyBody, BufferedBody, StreamingBody, StoredBody);
public union Effect<T>(Record<T>, SpawnTask, AssetRequest, EmitEvent);
// 结果包含多个 effect；失败/未变化与成功批次另用 Outcome 类型。
```
C# Union 默认实现可能对值类型装箱，公开易用 API 与内部热路径分离；自定义非装箱访问或紧凑 tagged struct 必须 Benchmark，不假定 Union 更快。跨进程采用 Protobuf/版本化 JSON 等，不传递 CLR object 或裸内存。

所有权规则：每个 buffer 单一 owner；借用 ReadOnlySpan 仅同步有效；跨 await 使用 Memory/owner；所有权 transfer 成功后原 owner 不再 Dispose；错误/取消/队列关闭必须归还。池化不等于免费：记实际 rent capacity，不能用 payload.Length 低估；byte credits 在租用前获得、归还后释放；同一 task 多阶段不可双重记账；敏感数据归还前清理。TLS、内核 socket buffer、浏览器 RSS、native heap 另测，GC pool 释放不保证 RSS 立即下降。大对象流式、限制解压炸弹和 record 最大值。尽量避免 per-record LINQ、反射、字典、字符串编码转换、装箱；对热点使用 source gen/静态委托/泛型，不能为省调用而代码爆炸。

### 10.2 格式处理路线

| 格式 | 默认/专项路径 | 验证重点 |
|---|---|---|
| JSON / NDJSON | STJ source gen、Utf8JsonReader、ReadOnlySequence | 分块边界、跳过未知字段、数字语义、深度/长度 |
| HTML | AngleSharp 标准 DOM；快速只读索引 FastHtmlParser（语义/性能门禁通过后启用）；Lexbor native 对照 | 非法 HTML、实体、编码、CSS/XPath 语义、输出相等；快路径遇不支持立即回退 |
| XML | XmlReader forward-only | 禁止危险外部实体、深度上限、编码 |
| CSV | CsvHelper（专项跨度读取仅经验证替换） | 引号、换行、分隔符、编码、文化区域 |
| 二进制/Protobuf | 指定 codec、限长解析 | 版本兼容、校验 |
| 图片/媒体/文件 | stream+hash，按需解码/缩略图 | 内容识别、尺寸上限、隔离处理 |
| PDF/Office/压缩包 | 专项处理插件/隔离进程 | 文件格式、资源上限、恶意内容与嵌套 |

FastHtmlParser 与 AngleSharp 等必须用相同页面、字段和 selectors 对照；轻量索引不完整支持 HTML5 DOM 时不能宣称通用替代。原生 parser P/Invoke 批量调用与 marshalling 成本需计入。

### 10.3 .NET 11 特性应用与实验

仅 net11.0/C# 15；测试 Runtime Async（官方说明应用自身采用该编译方式是独立选择）、Tiered PGO、Server GC/Workstation GC、JIT/AOT、source-generated JSON/logging/registry、Span/SearchValues、SIMD Vector128/256/512、CollectionsMarshal、System.IO.Pipelines、ValueTask、RandomAccess。并非每处都使用 ValueTask、unsafe、手写 SIMD 或 NativeAOT：测试同步完成比例、状态机大小、AOT 动态加载限制、指令缓存及 JIT 稳态。长期 Worker 优先 JIT/PGO 作为默认对照，静态注册的专项执行器同时提供 AOT 评测构建；可信动态插件使用 JIT 或进程隔离。自研 arena/slab、SIMD hash、parser 允许成为专项实现，必须提供安全 fallback、arm64 路径及 fuzz/property tests。

参考：[.NET 11 runtime](https://learn.microsoft.com/en-us/dotnet/core/whats-new/dotnet-11/runtime)、[.NET 11 性能改进](https://devblogs.microsoft.com/dotnet/performance-improvements-in-net-11/)、[C# Union](https://learn.microsoft.com/en-us/dotnet/csharp/language-reference/builtin-types/union)、[AngleSharp](https://github.com/AngleSharp/AngleSharp)、[Lexbor](https://github.com/lexbor/lexbor)、[FastHtmlParser](https://www.nuget.org/packages/z3l.FastHtmlParser)。

### 10.4 解析、格式与扩展安全门禁

HTTP header 仅是类型线索，按 Spider handler 声明、媒体类型、长度及可信 sniffing 路由，不能只靠 `<html` 前缀猜格式。HTML FastHtmlParser 的明确目标是只读字段提取，不需要 DOM 修改/完整 HTML5 语义时才启用；未验证 selector 或出现解析差异时选 AngleSharp 通用路径。对已知 selector 在注册阶段编译/验证，必要时缓存；要求 malformed HTML、编码、实体、table/implicit tag、relative URL、CSS/XPath 特性兼容测试。XPath 如果 AngleSharp 默认不提供所需语义，则经批准使用经过验证的适配或 HAP 兼容路径，不承诺所有 HTML 引擎天然等价。禁止吞掉解析错误然后当成功空结果。Lexbor native、FastHtmlParser 和 HAP 同口径 golden output；原生跨平台 ABI、释放、许可证、marshalling 成本均计入。HTML 轻量解析器达到至少 1.3× CPU 吞吐或减少 30% 分配，且正确性等价/P99 不退化超过 10%，才能成为适用场景的快速默认。

C#15 Union 是类型建模，不是天然零装箱；先核对 SDK 实际语法与生成布局，在高频内核用 typed descriptor/struct + union case 验证。流/内存所有权不得因 union 复制而双重 Dispose。只对热点优化 runtime async、JIT/PGO、Vector128/256/512、ARM NEON、source generation；默认 JIT，AOT 仅静态注册执行器评测，不影响可信动态插件场景。所有性能候选有可执行回退和基线，不在未验证的情况下宣称使用新技术就领先。


## 11. 增量、结果、事件和基础设施

### 11.1 四层增量机制

1. 计划：业务定义 refresh groups（价格、库存、属性、图片），按新鲜度、变化率及硬 SLA 动态调整 NextCheckAt，不能因为长时间没变化而无限降低频率；数据库索引按 due time 领取。支持全量重扫与增量 cursor。
2. 请求：ETag、Last-Modified、304、API version/cursor。validator cache key 含 representation、授权 scope、Vary 相关字段；304 复用已确认缓存，缺失缓存或 parser version 改变需重取/重解析。游标与本批数据同事务提交，重启从已提交 cursor 继续；不稳定分页使用重叠窗口+精确去重。删除记录只能由明确删除事件或完整对账判定，不把暂时未出现当删除。
3. 内容：stream hash，原始字节相同可跳过重复存储；若在解析前检查 hash，需要先保存/缓冲再解析，必须权衡额外 I/O，或者单趟同时 hash+parse，之后跳过业务写入。记录 parser/schema version；规范化 fingerprint 只比较定义好的字段。
4. 业务：实体唯一键、BusinessHash、version、last_checked/last_changed，条件 upsert；只在真实变化时创建历史或事件；字段规范（decimal、null、排序、单位）由业务插件定义，框架不能自行决定价格更新规则。

示例：四万商品每次刷新价格与库存；商品描述/图片独立任务计划。价格结果事务写新版本（有变化才写）、生成图片任务（只对必要资源）、推进任务状态、插入 outbox。图片慢不能阻塞价格交付，若业务要求完整商品资产则由 DAG 依赖控制 Ready 事件。

### 11.2 资产 CAS

URL 索引（按授权/表示 scope）与内容索引分离。HTTP 条件请求可以省网络；SHA-256 内容匹配只能省重复存储/计算，不能自动省掉首次下载。对象键按租户权限域 + digest，物理共享须受授权与保留策略控制。临时文件/对象→完整校验→提交不可变对象→PG asset ref+任务状态→Outbox。删除用引用/保留策略与 mark-sweep，处理孤儿文件及竞态。文件路径必须经过安全解析，不接受未受约束的外部任意绝对路径。

> **本地双文件原子发布契约（设计补充）**：本地对象存储若采用“数据文件 + sidecar 元数据”，严禁在覆盖写时先改最终数据路径再动元数据；必须写入唯一版本化不可变 `.blob` 文件并通过单次原子元数据指针替换（`File.Move(..., overwrite: true)`）发布，容量预留须覆盖流式写入至发布/清理的全生命周期，且仅在指针提交成功后清理旧版本对象。

### 11.3 PG、Redis/Garnet、MQ 的明确职责

PG 是权威状态机，L3 是 manifest 管理的权威不可变 payload；Redis/Garnet 缓存、限额、唤醒、可重建索引；RabbitMQ/Kafka 传输事件、可选任务唤醒；禁止在三处平行维护任务成功真相。外部消息优先小 metadata + 对象引用，不转发整块响应体。所有 Event 持久化 Outbox 与状态同事务；Publisher Confirm 后标发送，ACK 丢失可能重发，消费者 Inbox 唯一 EventId 与业务事务同提交。RabbitMQ 持久/复制队列、发布确认、路由失败处理、手工消费确认、prefetch 与 DLQ；Kafka 保留和 offset 重放、按业务键分区，依然需要外部幂等。数据库断开时不把 Redis 临时状态冒充成功。Redis 配额恢复采取保守模式。Webhook 提供签名、超时、重试、投递审计、速率限制、死信；避免目标地址 SSRF。

> **Outbox 扇出、租约围栏、权威归属与 MQ 毒消息语义（设计补充）**：
> - **多订阅独立扇出**：每条 Outbox 事件须按订阅维度独立持久化投递状态（如 `events.outbox_target(event_id, subscription_id)`），单订阅失败不得阻塞或覆盖其他订阅状态。
> - **投递租约代次围栏（`claim_epoch`）**：每次领取须原子递增 `claim_epoch` 并分配 lease 到期时刻；全部状态写回（成功/重试/失败/DLQ/汇总）必须在事务内核验 `claim_epoch` 与 `InFlight` 状态，迟到的旧投递者严禁将已 `Succeeded` 目标或事件回退。
> - **权威租户路由与订阅首写原子性**：存在关联 Run 时，Outbox `tenant_id` 唯一权威源为 `runtime.run.tenant_id`（显式入参冲突即拒绝），**严禁从不可信 JSON 载荷推导路由租户**；订阅注册采用单语句原子 `INSERT ... ON CONFLICT (subscription_id) DO UPDATE ... WHERE tenant_id = EXCLUDED.tenant_id`。
> - **MQ 缺失/非法 EventId 毒消息原则**：消费端遇到缺失或非正整数业务 `EventId`（Kafka `x-maguire-event-id` / RabbitMQ `MessageId`）时，**严禁合成兜底 ID（如 `EventId(1)` 或 `DeliveryTag + 1`）**，必须绕过 `IInboxStore` 直接转入 DLQ（仅在 DLQ 持久化确认后提交 offset 或 `BasicNack(requeue: false)`）。

PG 持久策略：fsync=on、核心事务 synchronous_commit=on（或按明确同步复制级别）；批量结果以条数/字节/最长时间触发，例 200–1000 行或 100ms；ACK 以 commit 为准。Npgsql COPY staging + merge，批量 state update；HOT update、fillfactor、autovacuum、索引数量、WAL 写放大和 checkpoint 需要实测，禁止单条先 SELECT 再 INSERT。任务尝试历史、日志和进度聚合分表；低频对账修正计数。SQLite 用 WAL + 单写者，断电保障按同步配置；不能暴露与 PG 不同却不说明的承诺。

## 12. 集群、分片、负载均衡及对象存储

### 12.1 独立扩容与 Means/OpenSandbox 的边界

参考用户提供 tokengo 2026-12-10《全栈 C# 扛住上万用户的云主机体系：OpenSandbox 与 Means 深度解剖》([原文](https://mp.weixin.qq.com/s/WQ6nFHWEUwGEpYTPg61hxw))。其 Filter/Score、实时物理余量、WarmPool、Generation Fencing、单遍流式管道、WAL、对象放置与纠删码是相关技术启发。公开 [Means](https://github.com/AIDotNet/Means) 及文章说明当前 MeansLogDb 为本地 WAL/snapshot 命名空间，`metadata.sharedNamespace=false`，不能对独立命名空间节点做无状态 active-active 写负载均衡；跨集群异步复制不等于共享元数据共识或零 RPO。Means 的存储容量扩容、计算节点扩容、元数据写吞吐扩容是三个问题。公开 OpenSandbox 仓库与文章生产控制面能力存在差异，不能声称全部源码已公开或验证。Zero-byte read 只在适用流契约/真实 Profile 证明时采用，不照搬到 HttpClient；不自行实现纠删码/分布式通用 S3。


### 12.2 分布式角色与部署

```mermaid
flowchart TB
  UI[外部系统 / Platform / CLI] --> API[Runtime API replicas]
  API --> PG[(PG 权威控制与任务元数据)]
  C[Coordinator replicas / partition owners] <--> PG
  C <--> W[Worker Pools: HTTP / CPU / Asset / Browser]
  W --> PG
  W --> Source[授权数据源]
  W --> S3[(S3 / SeaweedFS / Means candidates)]
  W --> NV[Local NVMe staging / hot segments]
  PG --> O[Outbox Publisher]
  O --> MQ[RabbitMQ / Kafka / Webhook]
  C <--> R[Redis/Garnet optional quota/cache]
  C --> A[Autoscaler / Kubernetes / static nodes]
```

- Runtime API 无状态多副本；REST/gRPC 控制，SSE 进度带 revision/event cursor，断线后以快照+事件续订；不通过 API 中转下载字节。
- Coordinator 负责放置、分区所有权、计划触发、配额、恢复和再平衡；多个实例并存，但同一分区同一时刻只有一个有效调度 owner。不是一个 leader 串行调度所有任务。
- Worker 主动 pull，声明 CPU、HTTP、文件、浏览器等能力与插件版本；持有任务租约、独立资源计数器、L1 hot window。可信插件共享池；隔离或不可信插件独立进程/容器，网络与凭据限制。
- PG 默认单逻辑数据库多 schema，允许独立高可用实例、按虚拟分区映射物理 shard；逻辑控制权统一，不要求统一进程或同一物理服务器。单 PG 故障不靠增加 Worker 解决。
- S3/冷段、Redis、MQ、PG 独立扩容。按业务 SLA 决定同步副本与恢复策略，不把异步复制当零 RPO。配置全部适配器不等于所有部署必须开启。

### 12.3 分区、所有权与放置

#### 12.3.1 分区键与热点拆分

使用稳定虚拟分区，例 1024/4096 个逻辑桶（按压测调整，建集群时记录版本），路由键由 `tenant/source/scope` 与 `hash(canonical task key)` 派生。源的任务可拆成多个桶，避免单个大站成为单分区瓶颈；但所有桶共享同一源/账户/授权配额。业务 cookie/session、游标依赖、同一文件的分片归并使用显式 affinity，而非简单按域名 hash。全局去重键必须路由到同一精确索引 owner；跨 Run 去重由业务 scope 决定，不按 Worker 分裂。PG 分区与虚拟分区不必一一对应，避免数千物理表及规划成本。

分配采用 weighted rendezvous hashing 或一致性哈希作为候选节点集合，结合实时余量二次评分，而不是每次 task 扫描所有节点。虚拟桶映射持久化；扩容改变 owner 映射而不是重算所有任务 ID。高热点可增加子分区，通过版本化 routing manifest 进行迁移，迁移期间旧新路由双查/幂等登记，不能因 hash 变化漏判或重复登记。跨 PG shard 的精确唯一性通过确定性键归属实现；不要宣称各 shard 的 UNIQUE 自然等价于全局 UNIQUE。

#### 12.3.2 控制面数据契约

| 表 | 关键字段 |
|---|---|
| cluster.worker | worker_id, incarnation, zone, capabilities, plugin_versions, capacity, state, last_seen, telemetry_seq |
| cluster.partition | partition_id, route_version, shard_id, owner_id, owner_epoch, lease_until, status |
| cluster.quota_grant | resource_kind, scope_vector_ref, window_id, grant_id, worker_id, worker_incarnation, policy_revision, quota_epoch, granted, consumed_or_returned, expires_at, safe_reclaim_state |
| cluster.rebalance | operation_id, partition, old_owner, new_owner, old_epoch, new_epoch, phase, checkpoint |
| cluster.placement | pool_id, node_labels, policy_revision, capacity_reservation |

Coordinator 通过短事务领取分区所有权，条件为租约到期或明确移交，代次单调增长：

```sql
UPDATE cluster.partition
SET owner_id=@owner, owner_epoch=owner_epoch+1,
    lease_until=clock_timestamp()+@ttl, status='active'
WHERE partition_id=@p AND lease_until<=clock_timestamp()
RETURNING owner_epoch;
```

续租必须检查 owner、epoch 和有效期。PG 时钟用于租约，Worker monotonic clock 用于本地超时。任务领取必须在同一权威事务检查分区代次、Run 状态、任务可领取条件，不能只依赖内存 owner 缓存。热路径可用短分区批量许可代替每条远程查询，但提交检查仍不可跳过。对已领取任务采用明确策略：正常迁移允许原 task lease drain；强制迁移使旧代次的未提交任务失效并重新领取；结果提交检查任务及约定的分区/Run fence，不混用代次。所有权失去后停止发新许可。

> **权威围栏四元不变量、ABA 防护与锁后时钟重验（设计补充）**：
> - 所有普通存储端口与围栏存储端口在领取、续租、释放与批量提交时须统一校验完整权威身份：**`worker.state == Active && worker.incarnation == req.Incarnation && partition.owner_incarnation == req.Incarnation && task.lease_partition_epoch == partition.owner_epoch`**；`runtime.task` 持久化 `lease_partition_epoch` 以封堵分区 `A → B → A` 回切 ABA 漏洞。
> - **取锁后二次时钟重验**：在获取全部 `FOR SHARE`/`FOR UPDATE` 行锁**之后**，必须再次读取数据库权威 `clock_timestamp()` 并重验任务与分区 `lease_until > nowAfterLocks`，杜绝等锁跨租期后凭过期预检继续写入。
> - **再平衡切主唯一原子步与恢复表**：严格区分切主前（`Draining` / `Checkpointed` / `Expired`，禁止提前传切主参数）与切主后（唯一发生于 `OwnerTransferred` / `Fenced`）；禁止未注册目标接管（不得写入 `owner_incarnation = 0`），旧代次进程重启或换代须中止或精确回滚/收敛陈旧交接记录。

#### 12.3.3 Filter → Score → Reserve → Bind

Filter：节点在线且心跳未过期、插件与协议兼容、权限/网络可达、对应 executor 存在、资源预留后满足物理内存/磁盘/带宽余量、数据本地性和故障域政策。未知资源或 stale telemetry 按保守规则拒绝新分配。对长下载必须预留临时盘或流式上传窗口。

Score：候选节点按负载/剩余 credits、预计完成时间、源/对象存储区域、数据本地性、网络成本、近期失败率、故障域分散评分。计算放置和存储放置独立。候选集采用 power-of-two choices 或 rendezvous top-K；比较全扫描成本。Reserve 用有 TTL 的资源预留和幂等 Bind 防止多个调度器根据同一空闲快照超分。任务执行由 Worker pull 领取，中央不逐请求做同步节点选择。

本地 admission 使用分层 DRR + 多资源 credits，JSON 与大文件各有池和保底额度。长下载按实时 bytes/s 和剩余量调节，CPU slot 仅处理时占用。工作窃取只转移未领取工作或通过权威释放/重新领取，不从活跃节点私下搬走执行中任务；本地 L1 中未开始的任务仍有 lease。任何抢占不能越过源授权额度、依赖顺序或会话隔离。

#### 12.3.4 共享限流

每源配额以 `(source, authorization scope, window/epoch)` 为单位（并发授权另有占用生命周期，不按速率窗口自动释放），跨 Worker 汇总。层级全局/Tenant/Solution/Spider/Run 与横切来源/IP/Worker 同时生效。并发许可（可归还）与速率 token（消费后不可因响应失败归还）分开；grant 绑定 scope/revision/owner/incarnation，禁止以 TTL 到期直接回收仍可能在途的并发；必须确认结束或保守等待可证明的停止边界，否则保持占用并停止发新授权。单次多 scope 授权须原子或有证明的预留协议。详见 [08](../design/08-CONCURRENCY-OPTIONS.md)。默认 PG 事务配额 grant；Redis/Garnet 原子脚本仅为互斥候选（Redis Cluster 同 hash slot）；批量发 token 而非每请求 RPC。grant 不能重复花费，按唯一 grant ID 记账；未用配额只有确认退回或按各资源的安全回收协议才能重发，过期本身不证明在途请求已经终止。故障时 fail-closed 或在已发合法预算内继续，Redis 重启后保守等待窗口过期或从权威 grant 恢复。涉及严格跨节点时间窗口时明确时钟误差与 token 归还语义。配额按实际请求计数，Range 分片和重试同样消耗。

### 12.4 节点协议、故障及扩缩容

| RPC / API | 请求字段与行为 |
|---|---|
| RegisterWorker | worker_id, incarnation, capabilities, protocol_versions, artifact hashes; 返回配置版本 |
| Heartbeat | monotonic seq, observed capacity, active leases, progress; 拒绝旧 incarnation |
| PullTasks | partition, owner_epoch, worker_id, credits, max_batch, supported task types; 返回 task lease/refs |
| RenewLeases | 批量 task_id + lease_epoch；部分成功须逐项返回 |
| CommitBatch | task fence, run epoch, result refs, children, idempotency keys；事务验证后逐项 ack |
| Release/Drain | 停止新领取，保存 checkpoint，释放未开始/安全中止任务 |
| WatchRun | run_id, cursor；快照+增量状态，丢失 cursor 后重新同步 |
| Register/FetchPlugin | 内容哈希、签名、版本、能力；Run 固定版本 |

gRPC 双向流适合批量心跳与控制，但断流不等于任务死亡；最终权威是租约与代次。网络分区时 Worker 不领取新任务，不能无限续本地执行。HTTP 外部请求可能已经发生，重试应当幂等/授权；旧 Worker 可能继续发请求，但不能提交过期结果，配额应保守。禁止将 gRPC 连接存在视为锁。

再平衡状态机：`Active → Draining → Checkpointed → OwnerTransferred → Active`；可强制路径 `Expired → Fenced → Recovering → Active`。先停止旧 owner grant，保存 cursor/ready refs（非必需则从 L2 重建），事务更新 epoch 和 owner，重新领取到期任务。冷段不随 Worker 移动，只有本地临时文件可能需要读取共享 checkpoint 或重下。分区迁移 journal 可重放；故障注入覆盖 transfer 各阶段。优雅缩容只删无有效 lease、无唯一未上传 checkpoint 的节点；强制缩容由租约恢复。

弹性扩容按资源池独立计算：`needed = ceil((ready_cost / target_clear_seconds + arrival_cost_per_sec) / sustainable_cost_per_worker_sec)`，再以可用源额度、PG 持续提交能力、对象存储带宽、全局最大资源做上限。文件成本用剩余 bytes，API 用预计请求数，浏览器用 slot-seconds；不能只数消息。增加节点前确认瓶颈是 Worker 而非源/存储，设 hysteresis、cooldown 和最大扩容速度。Kubernetes HPA/KEDA 可接 Prometheus/队列指标，但不为每张图片启动一个 Pod。静态裸机同样支持注册和排空。计算 scale-out、PG 分片、对象存储池扩展是三条独立操作。

### 12.5 大规模下载与对象存储

#### 12.5.1 数据路径与三类写入

- 小图片/文件：单 HTTP 流，按内容哈希与授权范围去重；选择独立 S3 对象或按访问模式写不可变 pack。Pack 示例 64–256 MiB，记录 `(pack_id, offset, length, checksum, codec, key_id)`，按 Range GET 读取；不得让随机读取必须解压整包。可变/高频删除对象不盲目打包；需 tombstone、compaction 和权限分区。SeaweedFS 内部 volume 聚合可作为独立对象后端对照，避免双重打包。
- 大文件：支持 Range 时分片、校验 Content-Range/强 ETag、If-Range、源配额，选择 Downloader 或原生实现；不支持 Range 时单流，断流只能重下或使用源提供的合法分段协议。目标 S3 支持 Range 不改变源站能力。
- HTTP→池化块→incremental SHA-256→可选内容处理→S3 multipart（未知长度支持）或 NVMe 暂存。使用有界 byte credits，同时考虑源下载、内部上传、纠删码网络放大；S3 multipart 与源 HTTP Range 是独立能力。S3 分片提交失败保留 upload ID/part ETag，在对象版本和提供方协议允许时续传，否则 abort。

#### 12.5.2 可插拔能力与提交原子性

`IObjectStore` 提供 Put/GetRange/Head/Delete/BeginMultipart/UploadPart/Complete/Abort，暴露 Capability flags（conditional create、checksum、versioning、range、multipart、durability class）。`ISegmentStore` 提供 append/seal/readRange/publish manifest/recover，逻辑上独立于 S3。统一 Maguire.Storage.S3 adapter，提供 Means/MinIO/SeaweedFS/AWS S3 配置档及能力测试；MinIO 仅既有部署/隔离对照，新生产部署须所有者许可和维护审查，S3 兼容程度通过 contract tests，不强依赖厂商特有 API。所有对象 key 带 tenant namespace、随机 staging ID 或内容哈希；不得跨租户泄露资产存在性。

提交：上传唯一 staging 对象并验证 size/hash → 确认可恢复的 durability class → PG 事务检查 task/epoch，登记 asset 或冷段 manifest、业务引用及 outbox → 对外可见。失败对象不可被业务读取，由 orphan GC 按 grace period 清理。没有跨 PG/S3 原子事务，禁止先标记任务成功再上传文件。对象存储若返回成功但读不到，重试 Head/GET 验证；持久化保障根据 provider 声明与故障测试界定。对象迁移复制、校验、CAS 切换 manifest、旧对象延迟删除；不能先删后迁。

Means 具体部署：按独立 namespace/storage pool 显式路由，manifest 记录 store_id、bucket、key、version、hash，不对多个独立 namespace 做无状态 round-robin 写；增加 pool 后新对象可分配到新 pool，旧对象位置不改变。跨 pool 迁移通过上述协议；元数据入口单写瓶颈、异步复制 RPO 及故障转移须实测。未通过多节点一致性及恢复验收前，不作为生产唯一权威对象存储。Means 的纠删码和自研 WAL 是有价值的候选，不是必须重造存储系统的理由。

#### 12.5.3 容量与资源计算

100万张 500 KiB 图片原始体积约 512GB（十进制），一小时完成需约 278 张/s、1.138 Gbps 的有效下载带宽；若再经同一网卡上传，另有约 1.138 Gbps 发送（全双工分别计算；共享上行/交换机另计）。若 4+2 纠删码，理论数据+校验空间为 1.5×，约 768GB，未计元数据、临时对象、副本及重试。实际吞吐受源配额、WAN、存储请求/s、内部网络和 PG 共同限制。10GbE 不是保证；测速需分下载与上传、P99、磁盘、CPU/GB、修复期间吞吐和故障域。更多 Worker 不会突破源站授权额度或单写元数据瓶颈。

### 12.6 集群路由、数据一致性与伸缩强制验收

集群默认一个 PG 实例的逻辑分区，物理分片契约从一开始就必须定义并实现。`ShardRouter` 为稳定虚拟桶→物理 shard 的版本化映射；分片配置与控制面持久化，唯一去重键归属可证明，跨 shard 通过 Outbox/Inbox 而非分布式假事务。迁移先 freeze 旧路由新授予、drain 或 fence、复制及校验可恢复记录和去重索引、提交新 mapping、接管后释放旧记录；读路由带 revision，过期写拒绝，不把 rendezvous hash 变化直接等于任务迁移。暂停/取消和终止检测遵循第 5 章分片屏障。所有 Worker 可以直连所属 shard（可信部署）或经 shard-affine gRPC 服务；这两种方式是同一权威 claim 协议，不能重复分配。单逻辑数据库内可横向分区，真正物理写扩容须独立实例/分片，不把 PG table partition 等同跨主机写扩容。

静态节点和 Kubernetes 均要支持：多 Coordinator 分区 owner、节点注册及 incarnation、实时 telemetry、Filter/Score/Reserve/Bind、任务能力匹配、任务迁移、工作窃取、全局限流、故障接管、滚动发布、独立存储池扩容。`Rebalance` 需要持久化状态及操作 ID；节点/分片/Run/task/storage 的 epoch 用途不同，不用一个时间戳代替。至少 3 Coordinator 副本可运行，2/4/8 Worker 扩展，单 PG 与双物理 shard 的多层动态请求必须在真实测试中覆盖。存储 provider 必须在故障域及一致性测试通过后才宣传 HA；Means 默认按 namespace 显式单写路由，可作为 L3/资产候选，不承诺无限写扩容。


## 13. Host API、安全、部署与平台

### 13.1 开放控制协议

所有接口在 `/v1` 版本命名空间；业务 ID 使用十进制字符串，时间 UTC ISO8601，分页 keyset cursor，统一 ProblemDetails 错误；写请求支持 idempotency key（同 key 不同 body 拒绝），控制指令带 revision/operation ID；OpenAPI 与 gRPC proto 固定在 Hosting 项目内，发布 SDK 不泄露数据库结构。SSE 支持 Last-Event-ID/游标、快照+增量、心跳、鉴权、断线续订；事件过期返回重同步要求。进度采样/批量聚合避免每个请求推 UI；结果大对象使用授权引用及分页/流式，不经过 Coordinator。

| 路径 / 方法 | 必须实现 |
|---|---|
| POST /v1/spiders；GET /v1/spiders | 注册已验证 Spider artifact、查询版本与能力；实际执行包部署独立于上传 |
| POST /v1/spiders/{id}/versions/{version}/activate /drain /unload | 版本装载、激活、排空、冻结、卸载及异步 operation 查询 |
| POST /v1/spiders/{id}/operations/{operation}/invoke | 标准输入输出、同一 Runtime 执行；同步等待上限后 202 和持久调用 ID |
| GET /v1/invocations/{id}；GET /v1/tasks/{id}/attempts | 业务关联、结果、尝试明细与权限检查 |
| GET/PATCH /v1/resource-policies/{scope}/{id} | 配额和并发 revision；查询实际占用与等待原因，降额按 drain 语义 |
| POST /v1/runs | 固定 Spider version、配置、预算、输入来源、幂等键；返回 Run ID |
| POST /v1/runs/{id}/tasks | 动态新增任务、批量及流式导入；按接收事务确认，支持生产者 seal |
| POST /v1/runs/{id}/pause /resume /cancel | mode、expected revision、operation ID；查询屏障状态，不混淆 accepted 与 completed |
| GET /v1/runs/{id} /progress /tasks /results /events | 元数据、真实进度、状态/任务/结果查询、SSE；无总数不宣称完整百分比 |
| POST /v1/tasks/{id}/replay | 失败重放、权限、审计、策略；不修改历史事实 |
| POST /v1/plans；GET/PATCH /v1/plans/{id} | 定时/事件计划、时区、启停、misfire/overlap |
| GET /v1/workers；POST /v1/workers/{id}/drain | 节点状态及资源、排空、迁移操作 |
| GET /v1/partitions；GET /v1/operations/{id} | 分片、配置 revision、迁移与异步控制状态（敏感信息脱敏） |
| POST /v1/subscriptions；GET /v1/subscriptions/{id}/deliveries | Webhook/MQ/Kafka 订阅、重试、失败审计、重放 |
| GET /v1/capabilities；/health/live；/health/ready；/metrics | provider/协议版本与可用能力、健康及指标；内部端点隔离 |

API 的真正价值：不使用 Platform 也能用第三方语言通过 HTTP/gRPC 启动、提交、暂停、查询和取结果。必须用独立测试进程通过网络完成全部操作，不许在测试中用内部数据库实现绕过 API。CLI 使用 `Maguire.Host` 的 `run`、`status`、`pause`、`resume`、`cancel`、`worker drain`、`migrate`、`doctor` 子命令或等价命令；不新增 CLI csproj。命令返回明确 exit code 及 machine-readable JSON，凭据从配置/secret 读取。SDK 支持 embedded host 与 remote client 两条路径。生产 Host 的 API、coordinator、worker/all 模式共享构建产物但可独立部署、扩缩容。

### 13.2 数据库 Schema 和权限所有权

常规部署默认 **一个 PostgreSQL 数据库，多 Schema**。框架使用 `runtime`（run/task/attempt/plan/checkpoint/id_allocator）、`frontier`（spec、key index、block、manifest、override、producer）、`cluster`（worker/partition/lease/grant/rebalance）、`assets`（object/reference/upload/checkpoint）、`events`（outbox/inbox/delivery/subscription）；平台使用 `platform` 和业务 schema（例如 `ecommerce`）。框架迁移和平台迁移独立；各角色仅有必要权限，Platform 通过 Runtime API/授权读模型查询，不能直接写内部任务表。数据库命名 `snake_case`，状态使用明确枚举/约束，不用万能 payload 隐藏业务字段。大型不可变请求体才放版本化 binary/JSON spec 或 L3 ref。默认任务、结果、子任务及事件同库事务；若用户需要独立业务数据库，通过 Outbox/Inbox 消费，并在业务事务写幂等键。物理分片时每 shard schema 一致，由控制面映射；跨库不依赖 FK、join、全局 UNIQUE 或单库事务。

核心关系（非完整 DDL；Agent 应在 WP01 生成实际 migration 并验证）：

| 表 | PK/关键关系 | 约束/索引 |
|---|---|---|
| runtime.run | run_id, spider_version_id, revision, state | immutable config snapshot；run 状态/更新时间索引；单库控制行锁 |
| runtime.task | task_id, partition_id, run_id, spec_ref | ready partial `(partition, priority_bucket, available_at, id)`；lease expiry partial；run/task 查询；任务身份可追踪 |
| runtime.attempt | task_id, lease_epoch | unique attempt；worker incarnation、error、timings |
| frontier.key_index | scope, fingerprint, collision ordinal | canonical key 精确确认；同 fingerprint 同 shard |
| frontier.block / manifest | block_id, generation, cursor；segment ref | unique ordinal identity；校验与 durable commit |
| frontier.producer | run_id, producer_id, generation | seal/lease，避免未知数量时误完成 |
| runtime.checkpoint | task_id/producer_id, checkpoint_kind, version | 与可恢复数据/游标一致 |
| runtime.result | task_id/result_key/version, schema_ref | 结果幂等；业务 sink 可通过事务端口接入 |
| assets.object / reference | object_id, digest, tenant scope, store_id；ref_id | checksum/size/version；权限范围与保留策略 |
| events.outbox/inbox | event_id, consumer/target_id | 唯一幂等、due index、重试、投递状态 |
| cluster.partition/worker | partition_id, route version/owner epoch；worker_id/incarnation | 租约、心跳、状态；禁止旧 owner 写入 |

数据库 migration 要有版本、锁、升级/恢复测试；全量任务表按容量 partition、保留期、批量维护、vacuum；无必要不为每个 Spider 建独立物理表。框架 DB 访问 Npgsql 参数化 SQL + Batch/COPY，SQLite 专项 SQL；禁止用 ORM 代替关键队列、租约和批量状态更新。SqlSugar 仅在 Platform 常规 CRUD 允许。生产开启 fsync、适当同步提交/备份；不可为了 benchmark 关闭核心 durability。单一物理 PG 的限制必须在扩容指标中报告。

### 13.3 安全、隔离、可观测与运维

- 所有数据源需授权、明确配额/协议；拒绝未经授权的目标扫描、超额访问或压测。数据源权限、租户隔离、凭据范围、操作审计、外部 API scope 分离；访问令牌、Cookie、签名 URL 不进入日志、指标、错误详情或不必要的 L3 文件。秘密由部署 Secret/密钥服务管理，存储敏感上下文需加密和轮换。
- URL 输入仅允许配置协议/域名/端口/网络范围，DNS/重定向逐跳验证实际连接地址，防 SSRF、DNS rebinding、内网 metadata；校验证书。限制 body/压缩比、解析深度、文件数量、磁盘、CPU、浏览器内存、超时、日志大小；拒绝越权文件路径。业务插件进程内仅可信；AssemblyLoadContext 不是沙箱。开发 Worker 与正式任务隔离；不得直接泄露生产凭据。详见 [05 Package](../design/05-SPIDER-PACKAGE.md)、[06 Plugin Runtime](../design/06-PLUGIN-RUNTIME.md)、[07 Development](../design/07-DEVELOPMENT.md)。未知插件独立受限进程/容器，最小网络/凭据/文件权限，Artifact hash/签名/审核；禁止任意远程代码执行式注册。
- 可观测 Meter/ActivitySource/ILogger，trace 跨控制/任务/交付但采样；Prometheus 低基数 labels（pool/source class/state，不用 task_id、全 URL）；详细按 TaskId 查日志/事件，统一错误分类。记录 Ready backlog/age、lease expire、发现/成功/失败/取消/未展开、吞吐、各阶段队列等待、P95/P99、GC/alloc/RSS、pool byte credits、HTTP connections、PG latency/WAL、S3 latency/bytes、MQ lag、资源 grant 及分区 epoch。实时进度通过分区计数+周期对账，不每请求执行 COUNT(*)。Run 墙钟耗时与 Task Attempt、请求传输、资源等待分列；日志高基数身份用于受权限约束的查询，指标不得按客户/任务无限展开。日志 provider 默认基线 ILogger/LoggerMessage，ZLogger 通过 D11 才采用；禁止无界缓存、观察者异常改变业务结果、重复采集同一日志。详见 [11](../design/11-OBSERVABILITY.md)。
- 生产健康探针区分 liveness 与 readiness，数据库故障停止接收新任务、保持控制可见性；优雅 shutdown/Drain，明确最大排空时限；长下载可持续至期限或保存合法断点安全重领。日志和历史设保留期；敏感数据可删除及审计；备份与恢复演练、checksum/孤儿回收、时钟同步、限额和告警。配置类型化、启动校验、版本化；动态配置按 revision 更新，不让 Run 版本无声变化。

### 13.4 部署形态、硬件和必需/可选中间件

| 档位 | 组成 | 容量起点（规划，不是最低实测） |
|---|---|---|
| Embedded | SQLite WAL + Local 段/对象存储 + 同进程 Runtime；不依赖网络中间件 | 4–8 核、8–16GiB、SSD；Windows/Linux/macOS 开发 |
| Central | Host(all) 或独立 api/coordinator/worker；PG、NVMe，Redis/RabbitMQ/S3 可按需启动 | 8–16 核、32GiB、1TB NVMe、1–2.5GbE |
| Cluster | API 副本、Coordinator 副本、多 Worker 池；PG HA、共享 S3、Redis/Garnet、RabbitMQ；Kafka 用于事件流 | Worker 16 核、32–64GiB、1–2TB NVMe、2.5/10GbE；PG 16 核/64GiB/企业级 NVMe |
| Extreme | 多物理 PG shard、独立存储池/网络、Kubernetes 弹性、Kafka 按吞吐与回放需求 | 32+核、64–128GiB、10/25GbE；根据负载/故障域规划 |

Redis、RabbitMQ、Kafka、S3 适配均属于交付能力；不得因嵌入式不启动它们而不实现。在集群部署采用它们适用的职责；Kafka 与 RabbitMQ 不是两套同样的任务状态，Flink 仅下游可接入。GPU 不需要（AI/OCR 业务插件可独立配置）；百万任务≠百万连接，HTTP/2 连接复用，单节点连接受 FD、内核 buffer、端口/NAT、目标配额和内存约束。测试目标为有效结果，不人为保持无意义长连接。Linux 生产优先，x64 与 arm64 验证；Compose 使用固定 image digest/tag、持久卷、健康检查、秘密配置；Kubernetes 角色独立 Deployment、资源 requests/limits、anti-affinity、PDB、排空 preStop，PG/对象存储依其 HA 方案部署，不用无状态 Deployment 假装持久 HA。无硬件时按可用环境执行子集并标注 NOT_RUN，不能伪造极限容量测试。

> **宿主配置优先级与远程 Worker 数据面口径（设计补充）**：`Maguire.Host` 统一绑定 `appsettings.json` `"Maguire"` 节（支持 `${ENV_VAR}` 占位符）并覆盖全部可选适配器开关（`ObjectStorage:S3`、`Redis`、`Messaging:RabbitMq`、`Messaging:Kafka`、`CoordinatorGrpcUrl`、`Observability`），优先级严格为：**显式 CLI 参数 > `MAGUIRE_*` 环境变量 > `appsettings.json` > 默认值**。集群 Worker 除直连 DB 分片模式外，须通过 gRPC 数据面（`PullTasks`、`RenewLeases`、`ReleaseTask`、`CommitBatch`）支持无直连数据库的远程 Worker 部署。

### 13.5 Platform 业务功能与验收

平台只在独立仓库实现：业务用户、角色、数据源及授权配置、Spider artifact/版本配置、Run/计划管理、实时进度、Worker/分区/存储观测、任务失败与重放、业务结果查询/导出、事件订阅与告警规则、操作日志；至少一个模拟电商 Solution 与多层动态请求案例。平台无需知道 L1/L3 编码和内部租约；同一数据库不同 Schema 可减少基础设施成本，但跨组件调用用公共 API。前端 UI 非 Framework 的完成前提，Framework Host+SDK+CLI 应先独立通过验收。平台不得借界面功能倒逼内核存储形态或引入第二套任务执行器。所有权限、分页、导出、状态变化、并发命令及审计测试通过；平台断开不影响采集 Runtime。

> **Platform 应用侧数据一致性、迁移与安全契约（设计补充）**：
> - **Webhook 接收端契约**：写 Inbox 前必须按事件版本严格校验必填字段（区分合法 `0` 与缺字段，禁止缺失回退 `0`）、强制 RFC 3339 带时区时间；快照更新须基于事件时间戳单调乱序归并（旧观测不得覆盖新价格或产生伪告警）；缺省或保留 `SecretRef` 仅限精确匹配平台配置的可信回调 Origin。
> - **Schema 共存迁移与 UTC 微秒精度**：PostgreSQL 由 `public.*` 迁入独立 Schema（如 `platform.*`/`ecommerce.*`）时，须先取 `pg_advisory_xact_lock` 并按确定性顺序对全部受影响表加 `ACCESS EXCLUSIVE` 锁；校验主键、完整 CLR↔PG 列类型映射、可空性及 **`datetime_precision >= 6`**（`TIMESTAMPTZ` 无损转规范 UTC `timestamp(6) without time zone`），杜绝精度舍入或会话时区（如 `Asia/Shanghai`）偏移吞没新事件，并以双向 `EXCEPT` 零差异核对后再清理旧表。
> - **并发首写与部署预留**：多租户共享主键表（告警规则、数据源、制品）首写竞争须由数据库唯一约束 + 带租户谓词的原子 `ON CONFLICT ... WHERE tenantid = EXCLUDED.tenantid` 保护；部署插件包须先在 Platform 本地冻结不可变 `.spider` 快照验证哈希并原子占位，再调用高权限 Host 安装接口（双端包限额与噪声过滤口径须对齐，见 `05-SPIDER-PACKAGE.md`）。
> - **严格信封与导出**：DTO 绑定前拒绝顶层及任意嵌套的大小写重复 JSON 键，超限统一 `413` `ProblemDetails`，CSV 导出转义公式注入前缀并明确 keyset 游标不承诺全表快照一致性（详见 `09-OPERATION-API.md`）。

## 14. DotnetSpider 源码对照及竞争目标

固定审核版本：`dotnetcore/DotnetSpider@414facf28e0823c49ddb273348c91cdec4c0975b`。以下为本会话已直接读取的源码事实（O），公开资料/作者报告（D），未核实（?），新框架目标（T）。禁止将未核实写成不存在，禁止将 T 写成已实测领先。

### 14.1 实际路径与优化点

| 审核对象 | DotnetSpider 实际实现（O） | 本项目必须实现（T）与预期价值 |
|---|---|---|
| [QueueBfsScheduler.cs](https://github.com/dotnetcore/DotnetSpider/blob/414facf28e0823c49ddb273348c91cdec4c0975b/src/DotnetSpider/Scheduler/QueueBfsScheduler.cs) | `List<Request>`，`Take(count).ToArray()`、头部 `RemoveRange`、出队 `Clone` | 有界 Channel/ring、无整表搬移及默认深拷贝；固定 backlog 批量出队成本随 batch 而非剩余长度增长 |
| [QueueDistinctBfsScheduler.cs](https://github.com/dotnetcore/DotnetSpider/blob/414facf28e0823c49ddb273348c91cdec4c0975b/src/DotnetSpider/Scheduler/QueueDistinctBfsScheduler.cs) | 同样有 RemoveRange/Clone 路径 | 保持精确去重，单独测索引与队列开销 |
| [SchedulerBase.cs](https://github.com/dotnetcore/DotnetSpider/blob/414facf28e0823c49ddb273348c91cdec4c0975b/src/DotnetSpider/Scheduler/SchedulerBase.cs) | SpinLock 包围 awaited dequeue；逐条 hash/duplicate/push | 单所有者/Channel 与异步同步原语；批量精确入库；禁止持有 SpinLock 跨 await |
| [FlowBuilder.cs](https://github.com/dotnetcore/DotnetSpider/blob/414facf28e0823c49ddb273348c91cdec4c0975b/src/DotnetSpider/DataFlow/FlowBuilder.cs) | delegate 洋葱链；每次执行 factory、SetLogger、InitializeAsync | 删除无需求的通用链；固定执行器、按作用域复用、生成器/typed context；减少分配初始化 |
| [DataFlowContext.cs](https://github.com/dotnetcore/DotnetSpider/blob/414facf28e0823c49ddb273348c91cdec4c0975b/src/DotnetSpider/DataFlow/DataFlowContext.cs) | object dictionaries、dynamic、FollowRequests List；CreateNewRequest Clone | typed effects、增量批量 emit、显式上下文、原子 fan-out；动态发现本身不是创新 |
| [DataParser.cs](https://github.com/dotnetcore/DotnetSpider/blob/414facf28e0823c49ddb273348c91cdec4c0975b/src/DotnetSpider/DataFlow/Parser/DataParser.cs) / [HtmlSelectable.cs](https://github.com/dotnetcore/DotnetSpider/blob/414facf28e0823c49ddb273348c91cdec4c0975b/src/DotnetSpider/Selector/HtmlSelectable.cs) | ReadAsString→HtmlAgilityPack HtmlDocument.LoadHtml 或 Newtonsoft JObject | UTF-8 STJ reader/source gen；FastHtmlParser 评测快路径，AngleSharp 通用路径；不削减解析语义 |
| [Response.cs](https://github.com/dotnetcore/DotnetSpider/blob/414facf28e0823c49ddb273348c91cdec4c0975b/src/DotnetSpider/Http/Response.cs) / [HttpClientDownloader.cs](https://github.com/dotnetcore/DotnetSpider/blob/414facf28e0823c49ddb273348c91cdec4c0975b/src/DotnetSpider/Downloader/HttpClientDownloader.cs) | ByteArrayContent、UTF8.GetString、默认 SendAsync completion option | ResponseHeadersRead、按大小快慢路径、所有权、真实 byte credits；保留原生 HTTP 栈 |
| [Spider.cs](https://github.com/dotnetcore/DotnetSpider/blob/414facf28e0823c49ddb273348c91cdec4c0975b/src/DotnetSpider/Spider.cs) / [AgentHostService.cs](https://github.com/dotnetcore/DotnetSpider/blob/414facf28e0823c49ddb273348c91cdec4c0975b/src/DotnetSpider/Agent/AgentHostService.cs) | Spider 发布 Request→Agent 下载→Response 回 Spider；Spider 执行 DataFlow；Agent 心跳 CPU 字段为0的路径 | Worker 执行完整下载、解析、派生与结果提交，控制面仅元数据；真实资源 telemetry、分区所有权及多 Coordinator |
| [LocalMQ.cs](https://github.com/dotnetcore/DotnetSpider/blob/414facf28e0823c49ddb273348c91cdec4c0975b/src/DotnetSpider/MessageQueue/LocalMQ.cs) | bounded Channel<byte[]> 5000，consumer 内启动 Task.Run | 本地 typed descriptor 传递、有限执行池、无必经消息序列化；字节+数量背压 |
| [RabbitMQMessageQueue.cs](https://github.com/dotnetcore/DotnetSpider/blob/414facf28e0823c49ddb273348c91cdec4c0975b/src/DotnetSpider.RabbitMQ/RabbitMQMessageQueue.cs) | persistent message、autoDelete queue、Received finally Ack，Agent 另有请求跟踪 | Outbox confirm、正确 Ack/Nack、幂等 Inbox、DLQ、投递对账；避免大响应作为消息；不声称旧框架必然丢任务 |
| [MySqlQueueScheduler.cs](https://github.com/dotnetcore/DotnetSpider/blob/414facf28e0823c49ddb273348c91cdec4c0975b/src/DotnetSpider.MySql/Scheduler/MySqlQueueScheduler.cs) | 每 Spider _set/_queue，逐条两次 INSERT，批量 SELECT/DELETE/UPDATE，Reload P | Npgsql COPY/batch、统一分区任务表、租约 epoch、可恢复 L3 manifest、状态与子任务事务 |
| [HashSetDuplicateRemover.cs](https://github.com/dotnetcore/DotnetSpider/blob/414facf28e0823c49ddb273348c91cdec4c0975b/src/DotnetSpider/Scheduler/Component/HashSetDuplicateRemover.cs) | 实际使用 ConcurrentDictionary<string,object>；另有 Bloom 组件 | 有限共享分区热索引+精确 durable index、冷过滤器、按键形态选择 |
| [Portal SpiderController.cs](https://github.com/dotnetcore/DotnetSpider/blob/414facf28e0823c49ddb273348c91cdec4c0975b/src/DotnetSpider.Portal/Controllers/API/SpiderController.cs) | 创建/更新/查询/运行/启禁用 API，Quartz | 独立 Runtime Host/SDK，动态入队、持久 pause/resume/cancel、实时事件、节点排空、计划与版本；不依赖业务 UI |

DotnetSpider 是直接竞品而非玩具，动态后续请求、Middleware 风格委托链、Scheduler、Downloader、Agent、MQ、去重、存储、Portal 已存在。新增功能名不代表领先。当前源码路径可证明减少头部 List 搬移、Clone、无必要 middleware 初始化和跨节点响应搬运的机会；整体吞吐提升仍须基准验证。对照竞品的公开功能缺失项只能写“未核实”。

### 14.2 完整功能对照

| 能力 | DotnetSpider 证据 | 新框架 T：实现及验收关联 |
|---|---|---|
| Spider/Request/Callback/动态链接 | O 支持 FollowRequests/Supplier | typed SDK、动态 Emit、原子派生；W01/W12/R04/D03 |
| Middleware/Pipeline | O delegate chain + DataFlow | 固定执行器、轻量全局观测、显式业务方法、强类型、字节背压；W18/P10/D04/D11 |
| 多 Spider/Run | D 已有宿主/样例，隔离细节? | Run version、quota、共享 Runtime；W06 |
| HTTP/重试/限流 | O 原生 HttpClient/Spider limiter | 流式、自适应、全局 grant；P10/R12 |
| HTML/JSON | O HAP/Newtonsoft | FastHtmlParser 快路径、AngleSharp、STJ；W02/P10（HTTP 另测） |
| BFS/DFS/local MQ | O 支持 | Channel/ring、DRR、可选遍历；P01/P02 |
| 精确/概率去重 | O 支持 | 共享分区、精确碰撞、bitmap/filter；P06–08/R10 |
| 持久任务 | O MySQL scheduler | PG/SQLite＋三级 Frontier＋四种表示；W07/R11 |
| 计划 | O Quartz | Cronos+自研 Trigger/时间轮；W11/P17 |
| 分布式下载 | O Agent | 完整 Worker 数据面、本地解析；P12/W18 |
| 多 Coordinator/物理分片、迁移 | ? | partition epoch、router、drain、cross-shard；W15/R15 |
| Redis / Kafka | 本轮完整适配未核实 | 可选 Redis/Garnet、Kafka、RabbitMQ，明确职责；R08 |
| 资产、图片 | D 文件/图片示例 | 独立 Asset Engine/Range/单流/CAS/S3；W03/W04/R09 |
| 大文件长任务隔离 | ? | 独立执行池，队列立即释放；W04/W05/R09 |
| 增量采集 | ? | 四级增量、游标及字段版本；W08/P16 |
| Browser | ? | Playwright 独立进程及预算；W05（浏览器单列） |
| 外部 API/Portal | O 已有 Portal | Runtime 独立 API/SDK/SSE；R14/D09 |
| 任务恢复 | O 请求跟踪/Reload | 原子 fan-out、lease/fence、L3/checkpoint；R01–07/D03 |
| 性能及运维 | D SpeedSpider/统计 | 同口径公开基准、多节点故障、72h；第15章 |

### 14.3 竞争性研发目标，不是预言

| 负载 | 目标/假设 |
|---|---|
| 大 backlog 本地 BFS | 10×以上出队组件吞吐挑战（必须同去重、同对象语义）；不外推公网 |
| 固定执行器 | 对比原版及修复版 DotnetSpider、最简等价实现；P10/W18；含轻量观测开/关及有界日志输出对照；D11；不虚构 Middleware 优化收益 |
| JSON UTF-8 字段提取 | 2–5× 组件挑战，黄金输出一致 |
| HTML 只读字段提取 | 3–10× 适用页面挑战，通用 DOM/不支持选择器分列 |
| Request 完整成本 | 30–70% 分配或驻留下降挑战；完整 sidecar/indices 算入 |
| 高重复模板请求定义 | 80–95% 存储下降挑战，按完整可恢复布局分列 |
| 数据库入库 | 2–5× 挑战；相同 durability、相同记录/索引语义 |
| 分布式 Response 回传 | 默认本地解析消除该专门的完整响应 MQ 路径；不等于消除网络/结果写入 |
| CPU 受限完整流程 | 2–3× 挑战；必须按真正正确持久结果数比较 |
| 文件/公网 | 接近实际带宽/授权配额上限，不保证倍数；记录 CPU/GiB、RSS 和有效结果 |

整体加速取决于优化部分占比：固定工作量 Amdahl 模型 `S=1/((1-f)+f/k)`，例如 40% 开销提高 5×，整体理论仅约 1.47×。不把队列微基准当整机结果。正式竞争报告必须至少给出 CPU 受限、小 JSON、HTML、混合资产、动态 fan-out、分布式等价负载的结果和置信区间；在未实测之前不宣称击败 DotnetSpider。

## 15. 性能、正确性及故障验收

### 15.1 验收原则

- 主指标：每秒正确且已持久交付的有效业务结果（Effective Results/s），不是 HTTP 200 数、任务领取数、队列空转数。
- 次指标：每有效结果 CPU 时间、allocated bytes、峰值/稳态 RSS、网络收发字节、磁盘读写字节、数据库事务及 WAL、p50/p95/p99 延迟、成本、结果时效。
- 微基准、组件、端到端、集群、故障注入分别测量；不把内存队列 100 万 ops/s 当真实网络采集速度。
- 同口径比较：相同请求/响应、HTTP 版本、连接复用、解析与结果、授权限额、并发资源预算、去重与存储保障。竞品缺少某项功能时单独测公共能力与增强能力，不将不等价任务做排名。
- 本地模拟数据源、私有测试环境或明确授权负载环境。严禁对公开第三方站点做未经授权的压测。Benchmark 工具不进入生产爬虫数据面，不把压力测试作为产品业务。
- 记录所有失败、重试、漏数、重复结果。任何数据损坏/遗漏/重复业务副作用都使该轮性能结果无效。

### 15.2 固定硬件、运行环境与测试规程

| 环境 | 规格（目标测试机，不代表已经拥有或测试） | 用途 |
|---|---|---|
| H1 开发对照 | i5-12400 或等效 6 核/12线程、32GiB、NVMe | 算法、解析器、单机运行 |
| H2 单节点标准 | 16 vCPU、32GiB、Linux x64、1TB NVMe、2.5GbE | HTTP/混合负载、框架单节点验收 |
| H3 集群标准 | 4×H2 Worker + 独立 PG（16vCPU/64GiB/NVMe） + 独立数据源生成机/对象存储，10GbE | 集群吞吐、扩容、故障 |
| H4 极端容量 | 32+ 核、128GiB、10/25GbE、独立存储集群 | 1亿/10亿任务块、冷热迁移与资源极限 |
| H5 ARM | 独立 arm64 环境，记录 CPU/NEON/内存 | 跨架构正确性与 SIMD fallback |

H2/H3 网络必须记录实测 TCP 吞吐、磁盘 fsync 延迟、CPU 型号/核数、NUMA、内存频率、虚拟化限制、CPU governor、操作系统/内核、容器资源限制、运行时版本、编译配置、GC 模式、数据库/中间件版本与配置。模拟源部署在独立进程或主机，确认其不是瓶颈；本地 loopback 测试单独标记，不得当作真实网络表现。关闭与测试无关的干扰，不能禁用安全验证或核心持久化来取得好看数据。

微基准：BenchmarkDotNet Release，预热和实际分布；至少多个独立进程 launch，报告中位数/离散程度、allocated bytes、可用时硬件计数器（cache miss、branch miss、instructions）。宏基准：固定随机种子与输入，预热到稳态，至少 5 次独立重复；报告中位数、范围和适当置信区间；CPU 时间与 RSS 统计完整进程树（浏览器子进程、外部 Worker、数据库单列），冷启动与稳态分别测量。保存原始 JSON/CSV、命令、commit SHA、配置、测试 fixture hash、失败日志和火焰图。

### 15.3 业务负载模型与容量公式

逻辑任务可产生多个 HTTP 请求和多个结果。设 N 个任务，平均 r 次请求、额外重试比例 e、平均响应 s 字节、完成窗口 T 秒：

- 所需有效任务吞吐：N/T；请求吞吐估算：N*r*(1+e)/T。
- 稳态在途量估算：请求吞吐 × 平均请求占用秒数（Little's Law），实际受来源额度、队列与尾延迟约束。
- 仅响应体带宽：请求吞吐 × s × 8 bit/s。实际还包含请求头、TLS、重传、压缩及对象存储上传。
- 存储量：结构化行大小×行数×保留期 + 文件总大小 + 索引/WAL/副本；不能把数据库可用磁盘等于业务净数据容量。

示例：100 万任务，1.5 请求/任务，10% 额外重试，1 小时内完成，需约 278 Task/s、458 Request/s。平均 100KiB 时仅响应带宽约 375 Mbps；500KiB 时约 1.88 Gbps。1GbE 不可能在后者负载下达成 1 小时目标（不考虑压缩），先消除无效网络或增加授权可用带宽。实际采集速度不得超过每来源授权额度。

### 15.4 标准负载矩阵

| ID | 负载 | 数据规模/条件 | 验证内容 |
|---|---|---|---|
| W01 | 小 JSON | 100万任务、1请求、10KiB、20个授权模拟来源、RTT 10/50/200ms | 调度、网络、JSON、PG 提交 |
| W02 | 中 HTML | 100万页面、100KiB，包含合法/非法 HTML、固定 selector golden output | 通用与快路径解析 |
| W03 | 图片 | 10万×500KiB，重复内容比例 0/30/90%，单 URL 与多 URL 重复 | CAS、带宽、存储、去重 |
| W04 | 大文件 | 1MiB/100MiB/1GiB 混合；支持/不支持 Range、未知长度、ETag 变化 | 单流、分片、重启、内容正确性 |
| W05 | 混合 | 70% JSON、15% HTML、10% 图片、5% 文件；浏览器另测 | 多资源调度、队头阻塞、公平性 |
| W06 | 多业务 | 100/1000 Spider，跨 20/100 来源，优先级与配额不同 | 独立状态、配额与隔离 |
| W07 | 极端 backlog | 100万/1000万/1亿 task，10亿逻辑 task block | 三级容量、展开、迁移、内存上限 |
| W08 | 增量 | 数据变化比例 0/1/10/100%；304、版本不变、解析器升级 | 节省网络/解析/写入并保正确 |
| W09 | 拥塞 | DB 持续降速至 1/10，S3 慢、磁盘近满、MQ 关闭 | 背压、限额、恢复与无丢失 |
| W10 | 长跑 | 72h steady + 峰谷 + 多次发版 | RSS、GC、句柄、连接、WAL、磁盘增长 |
| W11 | 定时触发 | 1万/10万计划、百万近端重试、同时到期、DST | Trigger Engine 正确性、延迟 |
| W12 | 故障 | kill -9、网络分区、重启、真实断电等授权实验 | lease、fence、WAL、manifest、outbox |

W07 的 10 亿任务必须明确是逐条物化任务还是 L3 逻辑块；本规范以块模式为 10 亿逻辑容量目标，不把未物化任务当作一亿/十亿 PG 行吞吐。对于动态单条随机修改负载，单独验证 materialization 成本与冷索引读取延迟。

### 15.5 组件基准与竞品对照

| Benchmark | 基线 | 研究/竞品候选 | 必测维度 |
|---|---|---|---|
| IDs | PG sequence CACHE、Interlocked counter | Hi/Lo、Yitter、IdGen、UUIDv7 | ops/s、alloc、跨节点唯一、clock rollback、PG insert WAL、索引体积 |
| Exact membership | HashSet<long/string>、Dictionary | dense bitmap、Roaring、Celerity、Faster.Map、自研分片 map | 正负命中 0/50/95%、insert/delete、resize 峰值、真实键、cache miss |
| Approximate filter | 传统 Bloom | Blocked Bloom、Binary Fuse、XOR、Cuckoo/Counting、Ribbon 候选 | bits/key、假阳性、构建时间/峰值、查询、动态增删限制、无业务遗漏 |
| Task queue | Channel bounded | SPSC/MPSC ring、分片单写者 | 1/2/4/16 producer/consumer、批次、关闭取消、P99 |
| Delay | PriorityQueue、PG due index | hierarchical timing wheel | 1K~1M、同时到期、移除/续期、误差、重启 |
| Cold storage | PG table/index、普通 append file | FASTER Log、Tsavorite、RocksDB、immutable segment | 吞吐、seek、write amp、fsync、checkpoint、恢复 |
| HTTP | 最简 HttpClient pooled handler | DotnetSpider、Abot、Colly、Spider.rs、Crawlee-rs、Scrapy | 连接 reuse、协议、吞吐、CPU、RSS、响应一致 |
| JSON/HTML | STJ sourcegen / AngleSharp | Utf8JsonReader、HAP、FastHtmlParser、Lexbor | 真实数据和复杂格式，输出一致、alloc/CPU |
| File | HttpClient stream | Downloader、native RandomAccess、multipart | 网络利用、CPU/GiB、RSS、重试、Range fallback |
| DB | 参数化单行 insert/upsert | Npgsql Batch、COPY staging/merge | rows/s、事务数、WAL/row、锁等待、幂等 |
| Runtime | .NET 10 JIT（对照构建） | .NET 11 JIT/PGO、Runtime Async on/off、NativeAOT | 正确性、冷/热、CPU/alloc、动态扩展限制 |
| End-to-end | 最简等价 pipeline、DotnetSpider | 新框架；其他语言的等价 adapter | 正确持久结果吞吐、成本、故障语义、可扩展性 |

对于不能实现相同持久化或业务结果的竞品，只比较共同具备的能力，不刻意给竞品增加不必要工作。Crawlee-rs/mocra/kumo 等新项目须锁定 commit/tag；构建失败、授权限制、功能缺失如实报告。独立比较各项目许可证、维护、测试覆盖及实际可用性；不以 Star 数淘汰。

### 15.6 技术指标（研发挑战目标及硬性门槛）

表中数值属于立项设定，需在第 15.2 节指定环境及第 15.4 节负载验证，不是对公网网站的性能保证。相对目标优先用于证明领先；绝对指标用于容量验收。若基线或硬件本身达不到目标，公布证据并评估架构，而不是修改结果含义。性能指标允许明确的资源/语义取舍，但 correctness gate 不允许降低。

#### 15.6.1 核心性能与容量

| ID | 指标 | 测试条件 | 目标/门槛 |
|---|---|---|---|
| P01 | L1 内存队列吞吐 | H2，32–48B 紧凑描述符，1P/1C及 MPMC 分列，纯 enqueue/dequeue | ≥100万 completed enqueue-dequeue pairs/s（挑战）；同时比较 BCL Channel |
| P02 | L1 调度开销 | H2，100个活跃源，DRR+credits，纯内存 | ≥10万有效 admission/s（挑战），p99 ≤1ms（不含配额等待） |
| P03 | 任务容量 | H2/H3，W07 | 100万/1000万/1亿逐条持久化容量，10亿逻辑块容量；检查计数及抽样/全量 digest |
| P04 | L1 内存控制 | W07，同一 hot window 与活跃 source 数 | backlog 从100万增至1亿时，运行 Worker RSS 增幅 ≤20%；索引/数据库分开统计 |
| P05 | 短生命周期队列描述符 | x64/arm64 | 目标 ≤48B（含主描述符，不掩盖 sidecar/引用实际开销）；不持有大 body |
| P06 | 精确稠密索引 | 1亿 ordinal | 位数据理论约11.92MiB；单 bit 实现实际常驻 ≤16MiB（不含业务键映射） |
| P07 | 低分配动态索引 | 100万长整型及真实 string 键，稳定容量 | 预分配后查询路径 0B/op（可实现路径），整体内存/速度优于或不劣于基线；扩容单测 |
| P08 | 冷段负查询过滤 | W07 封存段、0.1%目标假阳性 | 实际误判置信区间报告、无 false-negative（完整已建集合）；绝不误跳任务；构建成本入账 |
| P09 | PG 批量 claim+commit | H3独立PG，预建任务，模拟空处理且真实 fsync/commit | ≥10,000 完成任务/s（挑战）；批量 64/256/1024，对照 WAL/锁/CPU |
| P10 | HTTP 原生开销 | H2，本地小 body、固定并发、相同输出、无DB | 执行层吞吐 ≥原生最简 HttpClient 的90%，CPU/有效请求额外开销 ≤15%（挑战）；完整框架端到端另测 |
| P11 | 单节点业务吞吐 | H2+独立 PG/源，W01，源允许至少1000 RPS | ≥1,000 持久正确 Task/s（挑战）；先满足 NIC/DB 容量条件 |
| P12 | 集群业务吞吐 | H3，W01，多来源，固定资源约束 | 4节点相对单节点扩容效率 ≥80%（共享设施与源未饱和）；报告实际瓶颈 |
| P13 | 资产流吞吐 | W03/W04，独立存储与源，2.5/10GbE | 有效带宽 ≥min(源、网络、存储可持续吞吐)的80%（挑战）；文件校验全部通过 |
| P14 | 混合公平性 | W05/W06，持续大文件且 JSON 有配额 | JSON P99 ≤其单类基线的2倍（相同配额、容量可行）；同权重持续 backlog 的每源份额与目标偏差 ≤15%（按成本单位） |
| P15 | 内存上限 | H2 W05，配置 256/512/1024MiB pooled byte credits | 实际受管池在途容量不越配置（明确固定元数据开销）；另报告 RSS/GC/native；无无界缓冲 |
| P16 | 增量收益 | W08，0%变化 | 业务历史版本与 changed events 新增为0；条件请求支持时不下载 body；检查状态写入量明确 |
| P17 | 定时调度 | W11 10万计划、百万延迟任务 | 近端调度 P99 ≤100ms（100ms tick 需实测调小；不含下游资源排队）；持久计划重复触发=0 |
| P18 | 稳定性 | 72h W05/W06 | 预热后可回收资源无持续单调增长，RSS 最后24h均值相对中间24h ≤10%（相同负载）；无连接/句柄/owner 泄漏 |

P09 与 P11 是挑战值，不能由单项网络/内存数据推断已达到。P04 不意味着一亿精确去重数据无需内存；要求 Worker 本地执行窗口独立于 backlog，而权威索引、冷段缓存单独预算。

#### 15.6.2 可靠性与一致性（硬门槛）

| ID | 验收项目 | 门槛 |
|---|---|---|
| R01 | 已确认任务定义 | 可恢复存储故障域内丢失=0；任务块 manifest+段完整性验证通过 |
| R02 | 结果一致性 | 金样本输出正确率100%；重复业务副作用=0；失败、取消、重试均可追踪 |
| R03 | 旧 Worker 提交 | 注入过期 epoch/owner/lease 结果，所有非法提交拒绝；外部副作用按幂等契约 |
| R04 | 数据库原子性 | result/state/child task/outbox 在事务边界全成功或全失败；无成功但结果缺失 |
| R05 | 暂停 | 持久命令 P95 ≤1s（健康 H3）；按第5章暂停屏障生效后无新 lease；在途任务策略明确；不得百万行更新 |
| R06 | Worker 恢复 | 健康 PG 下 lease 60s 配置、恢复检查 ≤5s；故障任务在 lease 到期后 ≤5s 重新变为 eligible（不保证资源充足立即完成） |
| R07 | 发版 | Drain 不领新任务、正常在途提交、超时后安全释放；Run 固定插件版本；重启后无已确认任务丢失 |
| R08 | MQ | 确认丢失可能重发；Inbox 幂等；不可达路由不标成功；未投递事件保留并重试；健康系统 P95 投递≤5s（不含业务消费） |
| R09 | Range | 无 Range 服务器回200不追加；版本改变不拼接；文件 digest/长度正确；持久断点不超已落盘数据 |
| R10 | 去重 | 不以概率过滤器直接跳过；相同 scope/key 并发创建只产生一个逻辑任务；不同轮次按策略正确刷新 |
| R11 | 三层一致性 | 段写入、manifest切换、block展开、spool提交各故障点恢复；无孤儿引用/不可达已确认段 |
| R12 | 授权与资源安全 | 全局授权限额遵守，租户数据不串，SSRF/重定向检查，文件大小/解压比/磁盘满保护，无凭据泄漏 |
| R13 | HA | 采用同步持久副本配置时，在定义的单节点失效域内目标 RPO=0；RTO 目标≤120s（故障转移测试）。异步备份明确实际 RPO/RTO |
| R14 | 可观测 | 任务状态总数对账一致；实时进度支持断线恢复与可解释的最终一致性，健康 H3 新鲜度 P95≤2s |

断电与主机永久丢失不同：单机磁盘仍可恢复时由 WAL/segment 恢复；磁盘毁坏不能从 RAM 或未复制本地 spool 恢复。RPO=0 只能针对实际同步提交的故障域承诺，灾难恢复不虚构无条件零丢失。

### 15.7 故障注入清单

| 故障点 | 期望结果 |
|---|---|
| 任务块写一半、未封存 | 未确认；恢复清理或继续写；不能出现已接收数量虚增 |
| L3 段持久化后、PG manifest commit前 | 段孤儿可回收；用户未收到成功，幂等重试 |
| 块展开 insert 前/后、cursor 更新前 | 事务保证任务与 cursor 一致；按 block ordinal 去重 |
| claim commit 后、Worker 接收前 | 等待 lease 失效后重领 |
| HTTP 请求中/下载一半 | 安全重试；有 Range 的按校验断点恢复，无 Range 重头下载 |
| 业务结果 commit 前后 | 未 commit 重试；已 commit 查状态，不重复副作用 |
| Worker 网络分区，租约过期 | 旧 epoch 拒绝写入；授权配额不可双授予 |
| PG 主节点切换/Redis 重启 | 权威状态恢复；缓存/配额保守重建；业务事件不丢 |
| MQ 已接收但 Publisher Confirm 丢失 | Outbox 重发；消费者 Inbox 去重 |
| L3 段迁移/压缩期间崩溃 | 保留旧 manifest 或使用完整新 manifest；禁止引用半段 |
| 文件/数据库磁盘满 | 背压、停止领取、报警；已确认状态不损坏 |
| Hash 碰撞/过滤器 stale、容量超限 | 精确验证；不误删任务；回退路径生效 |
| 时钟回拨/跨 DST、同一计划并发触发 | ID 不重复；计划 occurrence 唯一；补跑符合策略 |
| 批量取消、进程卸载、池化 owner 泄漏 | 不重复释放/泄漏；任务状态清晰；资源许可最终归还 |

使用 Testcontainers 及可控故障代理；kill -9 只模拟进程崩溃，不能替代真正的存储断电/硬件持久性验证。硬件故障测试必须在隔离测试环境执行。对关键并发状态机进行 property-based testing、随机调度与历史线性化检查；结果与参考实现比较。

### 15.8 自动化基准工程和发布门禁

```text
benchmarks/
  Maguire.Benchmarks.Micro/         # Ids, Maps, Bitmaps, Filters, Queues, Timers, Parsing, Allocation
  Maguire.Benchmarks.EndToEnd/      # Component, EndToEnd, Cluster, Scale, Fault, Soak scenarios
  Maguire.Benchmarks.WorkloadServer/ # authorized synthetic HTTP fixtures and golden outputs
  baselines/                       # pinned external competitor config/scripts, outside solution
  results/{commit}/{machine}/{scenario}/
```

- PR：单元、属性、契约测试；关键微基准记录，不在共享 CI 噪声环境硬判微小变化。
- 定期专用机器：端到端及稳定 benchmark，固定 baseline；超过 5% 吞吐下降、10% 分配增加或 10% P99 恶化时触发复测和审核（建议阈值，统计显著性与负载波动优先）。
- Release：核心可靠性、兼容协议、数据库迁移、故障注入、72h soak、容量及安全门禁，公开可复现结果。
- 每个技术候选有 ADR：问题、基线、候选、代码证据、测试配置、结果、反例、决策与替换条件。若候选失败保留统一协议并切换实现；不是删减架构能力。
- 公共对比报告必须附完整原始结果、版本与硬件、相等工作说明、未测试项。不做不同机器、不同 durability、不同响应大小的倍数横评。

### 15.9 真实随机任务、集群、存储附加验收（全部为目标）

| ID | 标准工作负载 | 指标与验收 |
|---|---|---|
| W13 | 100万真实形态随机 SKU、随机 URL、变长 body；1/10/100/1000 source；0/30/90% 重复 | 比较完整任务 bytes、index bytes、PG WAL、冷段压缩率、decode P99、CPU/结果；不得以稠密位图冒充任意键索引 |
| W14 | 同模板 100万 SKU、固定区间、动态 cursor、乱序 discovery 各独立测试 | 验证四种布局、暂停取消、随机改单条、块展开/重复提交；逐项输出金样本一致 |
| W15 | 4/8/16 Worker、异构池、热点 source 90%、单源共享额度、分区迁移 | 共享设施未饱和时扩容效率挑战 ≥80%；零越权、零陈旧提交；独立报告分区倾斜和 tail latency |
| W16 | coordinator kill/失联、worker 重启、Redis 清空、PG failover、MQ 断开 | 零已确认任务丢失（在配置的故障域内），零未授权配额超发；恢复时间与租约 TTL、HA RTO 分开统计 |
| W17 | 100万 500KiB 小对象、大小混合文件、S3 throttling、存储池增减/磁盘故障 | 对比 Means/MinIO/SeaweedFS（仅支持的拓扑），对象/s、MB/s、metadata p99、CPU/GB、写放大、修复期间吞吐、恢复 RPO/RTO；全部 hash 校验通过 |
| W18 | 原生 HttpClient、DotnetSpider、新框架相同输入与 durability；纯 HTTP、持久化、混合、集群分列 | 有效结果/s、CPU/结果、allocated bytes、全系统 RSS、成本、P99；没有同等功能的项目标 N/A，不做不公平排名 |
| R15 | 分区 epoch 转移每一步故障注入 | 不出现双有效 owner、旧代次写入或重复 durable side effect |
| R16 | pack/segment/object 迁移中断及随机读取 | 不读取未提交对象，manifest 原子切换；checksum 全部一致；旧对象延迟回收 |
| R17 | L1 slot 回收后旧异步句柄尝试写入 | 全部拒绝；无 ABA/资源泄漏 |
| R18 | 块 cursor 展开与随机 override/cancel 并发 | 计数、唯一键、结果均与逐条精确基线一致；断电后继续 |

Means 多节点元数据尚有公开边界，不能通过在独立 namespace 前挂 LB 伪造扩容测试。位图 P06 只针对段内已分配 ordinal，不属于真实任意键去重基准。压缩比报告分母必须为相同输入/语义的完整可恢复布局（包含所有索引、sidecar、manifest 和必要持久化开销）。


## 16. 工程执行顺序与发布门禁

WP00 后先在既定 30 工程中完成 [设计原型 D01–D11](../design/10-IMPLEMENTATION-AND-ACCEPTANCE.md) 的可运行纵向切片（SDK/Hosting/Runtime/HTTP/Samples），不另建五工程临时 Solution；此顺序不裁剪既定底层能力，也不允许未验证的优化提前进入默认路径。

每个 WP 是依赖顺序，不是裁剪版本。允许无依赖工作并行；每个提交必须可构建，不允许用 NotImplementedException、固定返回成功、内存假实现冒充生产适配器。尚未完成的工程不得被标记为可发布。状态记录必须逐项映射本规范 F/W/P/R 编号。

| 工作包 | 实施范围 | 退出门禁（必须留证） |
|---|---|---|
| WP00 | 锁定 SDK、包、许可、30 工程、CI、基线环境 | restore/build/test 成功；依赖图测试；包版本及许可清单；竞品 SHA、原始基线命令；不创建额外工程 |
| WP01 | Abstractions、SDK、Generator、状态机及身份 | 公共契约测试；Operation/Handler 注册、插件契约与版本恢复；非法状态转换、碰撞及序列化往返测试 |
| WP02 | SQLite/PG、L1/L2、精确去重、原子派生 | 100 种子多级发现、并发重复提交、父子提交断电、租约过期 fencing；R01–R04、R10 |
| WP03 | Scheduler、Resource、Trigger、生命周期 | 公平性、暂停恢复、取消、延迟、DST、动态配额；P02/P14/P17、D08；无 per-task Timer |
| WP04 | HTTP、解析、显式 RequestExecutor、Pipeline | 原生 HTTP 基线、JSON/HTML 黄金样本、字节预算、慢源与慢 sink 背压；P10/P15、D04/D11；不得传整响应至中央 |
| WP05 | Asset、Local/S3、Downloader/Playwright | 8h 下载与短请求混跑、Range/无 Range、断点、对象校验、磁盘满、浏览器隔离；R09/P13 |
| WP06 | L3、四种编码、冷索引、压缩迁移 | W13/W14、R11/R16–R18；与逐条基线完全等价；候选不合格保留安全实现 |
| WP07 | Incremental、Delivery、Redis、RabbitMQ、Kafka | 重复事件、确认丢失、回放、断线、增量零变化；R08/P16；PG 权威不变 |
| WP08 | Cluster、分片、节点协议、HA | W15/W16、R13/R15；旧节点提交拒绝、热点迁移、配额不双发、4 节点扩容 |
| WP09 | Hosting、Host、开放 API、CLI、样例、部署 | 外部客户端不依赖 Platform 完成安装、注册、临时调用、动态提交、暂停、恢复、取消、查询与事件；开发联调、权限与审计；D01–D11 |
| WP10 | 全量性能、故障、安全、容量与 72h soak | W01–W18、P01–P18、R01–R18 及 D01–D11 逐项报告；硬门槛全部通过，挑战未达单独记录和裁决 |
| WP11 | 独立 Platform 6 工程及前端 | 独立构建；只通过 SDK/API 接入；真实 Host 联调；无跨仓库 ProjectReference |

### 16.1 每个工作包的证据格式

在 `docs/implementation-status.md` 维护：编号、需求引用、代码路径、测试路径、运行命令、环境、commit、原始输出路径、PASS/FAIL/NOT_RUN/BLOCKED、遗留问题及下一步。PASS 仅代表实际执行且满足标准。性能报告必须保存原始结果及环境，不能只保存截图或平均值。测试失败先定位原因，不能删除断言、调低门槛或吞异常。外部服务不可用、SDK 不存在、许可不明均标 BLOCKED；继续独立工作，不虚构通过。

### 16.2 发布判定

硬性正确性、安全、依赖边界和持久化门禁任何一项失败不得发布正式版本。性能挑战未达不自动等于功能失败，但不得宣称达标或领先；须提交瓶颈证据、可复现结果及所有者裁决。发布包含 SDK 包、Host、迁移脚本、部署配置、协议文档、SBOM、许可证清单、恢复手册及完整验收矩阵。不得把 Platform 完成作为 Framework 可独立运行的前置条件。

## 17. 参考证据、未验证事项和裁决流程

本规范是设计基线，不是已经运行的系统。DotnetSpider 对照固定提交 `414facf28e0823c49ddb273348c91cdec4c0975b`；源码路径见第14章。Downloader 参考 https://github.com/bezzad/Downloader；Scrapy 参考 https://github.com/scrapy/scrapy；BUbiNG 参考 https://arxiv.org/abs/1601.06919；HTML 候选 https://github.com/romanti3172/z3l.FastHtmlParser；Rust 对照 https://github.com/spider-rs/spider；运行时参考 https://github.com/dotnet/runtime 。所有外部代码复用必须核查许可证、固定 SHA、保留归属，不默认复制源码。外部项目作者跑分不得替代本项目基准。

尚未验证：具体 .NET 11 SDK 和包版本组合、Generator 加载、FastHtmlParser 语义与许可、所有高级索引候选、Means 实际拓扑能力、NativeAOT 收益、Serilog/D11 实际兼容、缓冲及开销、真实集群与全部性能指标。WP00 锁定版本；后续各 WP 实测。Maguire 保留固定 30+6 工程；插件加载为 Hosting/Plugins 逻辑模块，不新增 csproj。原 DotnetSpider 源码审计为历史证据，本轮未重新验证所有固定 SHA；工作包顺序属于本次设计裁决，并非已存在的工程。若发现规范冲突，优先遵循第0章及正确性/安全硬门槛，记录冲突，提交 ADR，由所有者批准修改本文；不得私自维护第二套规范。
