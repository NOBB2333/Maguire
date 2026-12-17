# Maguire（马奎尔）· 第一性原理全栈架构复审

2026-12-17 · 设计审查记录，不是已实现代码审计或性能报告。本文件的实施约束已落实至总纲及对应详细设计；不得从审查候选直接引入依赖。依据 [第一性原理 Skill](first-principles-SKILL.md)，先确认需求、消除无效工作、证明语义，再选择技术、测量收益。Skill 的引用附件未完整恢复；正文可用。上游证据分为 O（本轮直接核对公开文档/源码页面，未固定源码构建）、H（历史固定 SHA 审计，未本轮复核）、R（项目自述）、I（设计推论）、U（未验证）。所有本项目运行测试均 NOT_RUN。

## 1. 业务目标与架构选择

业务系统通过稳定 API/SDK 使用同一份 C# Spider 代码，支持临时查询和批量采集、动态多层任务、数百万 backlog、长文件、暂停/恢复/重放、中心化多租户、多版本插件及本地/云端开发。40,000 商品仅为代表场景；若每商品每天一个授权请求，均匀全天平均 0.463 请求/s；若要求 1 小时完成则至少 11.11 请求/s，若每商品 3 次物理请求则约 33.33 请求/s（均未含重试与其他业务）。因此不能由任务数量直接推出集群、MQ 或 SIMD 的必要性。容量模型 `有效结果速率 ≤ min(源允许物理请求/s ÷ 每有效结果请求数, Worker 能力, PG 持久提交能力, 存储与网络能力)`；数据规模不等于同时连接。业务 SLA、峰值、单次响应大小、授权限额、失败率、重试窗口仍需实际测量，不编造数值。

| 路线 | 收益 | 不足与结论 |
|---|---|---|
| A. Scrapy + Scrapyd/Crawlee 等 + 外部 API/DB | 成熟采集生态、快速交付单站点 | 外部补齐任务级查询、持久生命周期、统一跨运行配额、C# 集成、热插件和可靠提交。作为对照而非否定可用性。 |
| B. DotnetSpider 最小修复 + API | 可消除 List 队头搬移、Clone、无效响应回传等历史审核发现，复用生态 | 如果只为吞吐，先做修复基线更划算；若要求跨租户原生控制面、完整 Worker、动态版本、原子派生和统一开发体验，改造涉及核心模型。必须测修复版，不得只打旧版本。 |
| C. Maguire 自有运行时 + 成熟 BCL/中间件 | 自有关键业务语义、框架与平台独立、稳定公共 SDK、无需中央响应搬运 | 成本最高，正确性复杂；先做纵向原型，证实业务接入和可恢复执行，再扩展容量。选择 C，理由是功能/语义差异而非语言跑分。 |

Scrapy [架构](https://github.com/scrapy/scrapy/blob/master/docs/topics/architecture.rst)（O）显示 Engine、Scheduler、Downloader、Spider、Pipeline 分工，Middleware 为拦截点；Crawlee [源码入口](https://github.com/apify/crawlee)（R/O）提供动态请求队列与多种 crawler；DotnetSpider [仓库](https://github.com/dotnetcore/DotnetSpider)（O），其详细固定 SHA 观察见总纲§14（H）。不能声称 Maguire 比它们更快或首次发明这些能力。

## 2. 全链路与主要风险

入口只接受业务输入和身份；durable admission → claim → Worker 执行 → 可能零/多次网络请求 → effects → 事务提交 → outbox → 外部系统；派生任务回 Frontier。最昂贵的无效工作通常是重复采集、跨进程搬运大 body、全量任务驻内存、重复解析及逐条事务。先去除这些，再看局部 hash/queue 优化。数据所有权与提交必须可追踪：PG/SQLite 是任务权威，L3 immutable payload 以 manifest 发布，MQ 是通知和交付而非第二任务真相；Redis 默认缓存，不与 PG 双发配额。

| ID / 严重度 | 发现及因果链 | Maguire 裁决、验证、回退 |
|---|---|---|
| A01 P0 | 多层配额若分别读写，两个协调器同时判断剩余会超发；TTL 到期不表示旧 HTTP 已结束（I） | PG 单权威原子 grant；所有适用 scope 一起扣除；未确认结束的并发额度冻结；D08/R12/R15，故障时停发而非放宽。 |
| A02 P0 | POST、签名过期、断线后外部副作用不确定（I） | 实际准入后构造；无安全重放协议的操作不自动重试；D02/D04/R04/R09，失败保留 Attempt/审核。 |
| A03 P0 | 插件上下文泄漏、跨租户 Cookie、签名/异常日志泄密（O/I） | Session 隔离、ALC 非沙箱、日志仅宿主快照、可信插件限定，D06/D11/R12；卸载失败排空回收 Worker。 |
| A04 P0 | 浏览器或 multipart 库内部请求不经过统一计量（I） | 通过每次物理请求计量及授权契约才能启用严格配额场景；不合格 provider 禁用；原生流式回退。 |
| A05 P1 | PG 权威全局根配额行热点；每物理请求一次远端锁会限制扩容（I） | 先测按条基线与批量 grant；记录锁等待/WAL/闲置额度；若成为限制才考虑 Redis/Garnet 或证明正确的分层授权，不双写。P02/P09/D08。 |
| A06 P1 | L3 段/索引、物理分片、跨 shard fan-out 提高恢复与查询复杂度（I） | 能力不删，但先 PG-only 纵向基线；分块、封存、过滤器、分片按 W13–W18 分别验收；精确查询、全量 L2 作为安全回退。 |
| A07 P1 | Async 日志条数有界并不等于内存有界；插件对象被 log queue 保留（O/I） | Serilog 统一，限制字段/大小、队列、脱敏宿主快照、丢弃计数；D11；不使用日志当审计或业务状态。 |
| A08 P1 | 全局配额正确性与高可用存在不可消除的网络分区取舍（I） | 安全优先；控制面报告 Draining/Degraded；不能保证失联时无限可用或源服务端请求已停；D08。 |
| A09 P1 | 自研 cron 的 DST/misfire/overlap 与持久触发易重复（O/I） | Cronos 只算时间，触发 occurrence 唯一键与 Run 同事务；与 Quartz/TickerQ 基线比较，P17；不引入第二任务执行器。 |
| A10 P2 | 过多中间件和工程壳层让开发路径变长（I） | 仅固定三边界 Observer；30+6 工程维持用户指定；插件与日志不增 csproj；D01/D04/D07。 |
| A11 P2 | AOT、Union、SIMD、Pool 可能增加构建/生命周期风险，微基准不能说明公网吞吐（O/I） | JIT 默认，BCL 默认；实测后局部替换；使用相同输出和资源预算，失败直接回退。 |
| A12 P1 | 对象存储上游维护、许可证及 S3 兼容性差异会影响长期部署（O/R） | Local 与 S3 通用契约，优先评估在维护的 SeaweedFS/云 S3；MinIO 上游归档，仅既有部署/对照；Means 证据不足，未验证不作默认。 |
| A13 P1 | 同源跨客户请求合并可能改变授权、价格口径与时效（I） | 本版不默认跨租户合并。精确去重按作用域；未来只有明确授权、等价表示与时效、独立交付证明后 ADR。 |

## 3. 全技术栈逐项复审与淘汰条件

此表与总纲§3 白名单一一对应，并审查特定高级组件。选择等级：固定=所有者确认或基础标准；默认=首选实现，需验收；适配=交付能力必须有，部署按需启用；候选=只在隔离环境比较，未过门禁不进生产；不做=禁止。本表不声称任何候选性能已胜出。

| 领域 | 选择及为什么 | 备选 / 不做 / 验证 |
|---|---|---|
| 运行时 .NET 11 / C#15 | 固定用户要求，现代 BCL 与 SDK；JIT/PGO | .NET 旧版不支持；SDK 稳定版、编译器 C#15、Analyzer TFM、真实依赖恢复先 WP00 验证。无可用稳定组合则 BLOCKED，不能悄悄用预览或降级。 |
| Hosting、DI、Options、ASP.NET | 默认；宿主、配置、取消及生命周期已有成熟实现 | 不自建 DI，不把 ABP/Furion 装进内核；热路径不做 service locator，每次任务不重新初始化组件。 |
| HTTP Client | HttpClient/SocketsHttpHandler 默认；流式 body、池复用，见 [官方指南](https://learn.microsoft.com/dotnet/fundamentals/networking/http/httpclient-guidelines)（O） | 不自研协议、不默认 RestSharp/HttpRemote；测试不同代理、证书、Cookie、HTTP/2、重定向、POST、连接泄漏。 |
| Transport | 标准实现 + 必要插件自定义；统一 RequestExecutor | 不为 GET/POST/JSON/文件创建组合爆炸类，不传裸全局 HttpClient 给所有插件；D02/D04。 |
| JSON/XML/CSV | STJ source gen/Utf8JsonReader、XmlReader、CsvHelper 默认；低内存读流 | Newtonsoft/HAP 为历史对照；不是所有业务一定流式；金样本覆盖动态 JSON、编码、错误及插件卸载。 |
| HTML | AngleSharp 默认，完整 HTML DOM/selector；[上游](https://github.com/AngleSharp/AngleSharp)（O/R） | FastHtmlParser 必须评测但不强制替换；HAP、Lexbor 对照，输入完全相同；错误恢复、HTML5/selector/编码不等价则拒绝；P15/W18。 |
| 文件 | Stream/FileStream/RandomAccess，单流默认；AssetEngine 负责恢复、checksum、提交 | [Downloader](https://github.com/bezzad/Downloader)（O/R）为 multipart 适配，不是每请求默认路径；并发与 Range/ETag/取消验证，不合格禁用。 |
| 浏览器 | Playwright 独立进程适配，浏览器只用于确需 JS 的场景 | 直接 HTTP 优先；若网络子请求无法满足约束则禁用该场景，不做 stealth/绕过授权；限制内存、page/slot、超时。 |
| 本地队列/背压 | bounded Channel 默认；Pipeline/Memory/ArrayPool 按真实热点及所有权使用 | 自研 SPSC/MPSC/ring/SIMD 仅微基准与端到端同时胜出；不无限 Task.Run/Task.WhenAll；P01/P15。 |
| 本地限流 | System.Threading.RateLimiting/ConcurrencyLimiter/TokenBucket，明确 rate/concurrency/window | 固定/滑动窗口取决于源协议；SemaphoreSlim 仅局部，不能作为集群权威。实测队列、取消、重复归还。 |
| 公平调度 | DRR + ageing，成本估计与资源准入分开 | FIFO/优先级队列为最小基线；不自建复杂通用 DAG 引擎；若 DRR 无收益不能删公平语义，换简单等价实现，P14。 |
| 全局配额 | PG 权威事务 + 小批量 grant 默认；多 scope 原子记账 | Redis/Garnet 互斥候选；不每 Worker 全配额、不以 TTL/心跳判断在途结束；D08；见 A01/A05/A08。 |
| 触发/延迟 | Cronos + PG occurrence/Run 同事务；近端 PriorityQueue，时间轮按 W11/W14 证据 | [Cronos](https://github.com/HangfireIO/Cronos)（O）只负责 cron；Quartz/Hangfire/TickerQ 研究基线不作为生产依赖；不得以自研为目标，P17。 |
| 权威任务存储 | PG + Npgsql SQL/COPY；SQLite WAL 单机；PG 允许逻辑分区 | PG [SKIP LOCKED](https://www.postgresql.org/docs/current/sql-select.html)（O）适用 queue-like 表，不适用一致全表查询；[Npgsql COPY](https://www.npgsql.org/doc/copy.html)（O）支持批量但不是事务完整性保证。无 ORM 热路径；测试 MVCC/WAL/锁、VACUUM、索引写放大、结果与子任务原子。 |
| L1/L2/L3 Frontier | bounded L1 + PG/SQLite L2 + 版本化不可变 L3；容量及恢复语义明确 | 不把冷段当第二状态机；[FASTER](https://github.com/microsoft/FASTER)（O/R）、Tsavorite、RocksDB 为段/索引对照；先建立 L2-only baseline，再测真实随机/模板/区间/动态数据；L3 不胜出先不默认部署，能力验收仍保留。 |
| 精确去重、ID | 唯一约束/完整键比较、Hi/Lo 默认；BCL map 基准；XxHash3/128 路由及过滤候选，不能作唯一正确性证明 | Yitter、UUIDv7 评测分布；Celerity/Faster.Map、Roaring/CRoaring、FastFilter 按工作集选。概率结构不得直接丢任务；对构造冲突、长键、TTL、负查正确性验收。 |
| 热冷索引 | 稠密局部 ordinal 才用 bitmap，精确索引权威；不可变段才用 XOR/Binary Fuse | [FastFilter](https://github.com/Genbox/FastFilter)（O/R）、[Faster.Map](https://github.com/Wsm2110/Faster.Map)（O/R）能力自述不是实测。可变/删除语义、内存峰值、完整 key、线程安全均需对照；未通过保留 BCL/精确数据库。 |
| Redis/Garnet | StackExchange.Redis 适配，缓存、唤醒、可选配额；默认 PG | [Garnet](https://github.com/microsoft/Garnet)（O/R）支持 RESP 客户端，不等于 Lua/事务/故障语义全部相同；固定命令集合、断电、cluster hash slot、恢复测试后才宣称兼容。 |
| MQ/交付 | RabbitMQ.Client 和 Confluent.Kafka 适配 + transactional outbox/inbox；PG Notify 加速唤醒 | [RabbitMQ 确认](https://www.rabbitmq.com/docs/confirms)（O）发送确认与消费确认是不同协议；MQ 不代替事务；Kafka 用重放/事件流，不默认要求两套 broker；通知非真相，消费者幂等。 |
| 对象存储 | Local NVMe/标准 AWSSDK.S3，接口显式 capabilities；生产评估云 S3/SeaweedFS | [SeaweedFS](https://github.com/seaweedfs/seaweedfs)（R/O）小对象设计与 S3 网关值得测；[MinIO](https://github.com/minio/minio)（O）仓库标为 archive、AGPLv3；不是新部署默认，许可及维护经批准才可用。Means 本轮未定位可靠固定源码，不作为默认或 HA 证明；W17 测 multipart、校验、条件写、恢复与小对象。 |
| 插件 | collectible ALC + AssemblyDependencyResolver 原生基线；MSBuild 工程开发；JIT | [Natasha](https://github.com/dotnetcore/Natasha)（R/O）优先评测，[McMaster](https://github.com/natemcmaster/DotNetCorePlugins)（R/O）对照；只选一套正式 loader，不能靠封装保证卸载。官方 [卸载](https://learn.microsoft.com/dotnet/standard/assembly/unloadability)（O）为协作式；D06。 |
| NativeAOT | 动态 DLL Worker 不启用；接口预留其他进程 executor | [官方限制](https://learn.microsoft.com/dotnet/core/deploying/native-aot/)（O）不支持任意运行时动态装载；未来能力不提前承诺。CLI/独立固定插件可选实验，不强制 Native ABI。 |
| 开发联调 | 标准 csproj、MSBuild、PDB、IDE SSH 云端专用 DevWorker；本地最小可运行 | 不自研 debugger，不在生产 Worker 暂停断点，不强制本地搭集群；RemoteTransport 仅真实需要，D07。 |
| 外部协议 | REST/OpenAPI、gRPC/Protobuf、SSE，SDK 自动 Operation dispatch | REST 供业务系统；gRPC 供批量/节点；SSE 游标恢复。不自研 RPC、不每业务写 Controller、不默认 GraphQL 或额外 gateway 产品；D09。 |
| 日志 | Serilog + Serilog.Extensions.Hosting，ILogger/LoggerMessage，必要 Console/File/Async sink；固定用户选择 | [Serilog](https://github.com/serilog/serilog)、[Hosting](https://github.com/serilog/serilog-extensions-hosting)、[Async sink](https://github.com/serilog/serilog-sinks-async)（O）：结构化日志及有界条数/丢弃计数。不是证明最快；ZLogger/ZeroLog/NLog 仅对照；不要默认双 provider、无界日志、直接日志入库。D11。 |
| 观测 | BCL Meter/ActivitySource + OTel、Prometheus/Grafana 兼容 | 不另做通用日志搜索平台；采样不影响业务事实。高基数 ID 用日志/trace/读模型，不能直接作为指标标签。 |
| 安全 | TLS、标准认证授权/JWT、秘密引用、租户隔离；可信插件 ALC，其他受限进程/容器 | 不自研密码、公开任意 URL 代理、绕过源授权；安全与正确性不是可推迟优化。R12。 |
| 部署 | Embedded SQLite/Local；Central PG；Cluster 按需 Redis/MQ/S3；静态节点/K8s | 不强制全套中间件每次运行；KEDA/HPA 仅真实指标证明有效，避免过度扩容；源/PG/带宽上限明确。 |
| 测试 | xUnit/FsCheck/Testcontainers/BenchmarkDotNet，标准诊断工具 | 不能只做 mock、只比微基准，需固定输入、实际存储/fsync、完整输出、故障、72h soak；版本/硬件/原始数据均记录。 |
| Platform | 独立 ASP.NET Core + SqlSugarCore + PG + Vue3/Vben/vxe-table（既定栈） | 不把业务管理前端耦合 Runtime；ORM 适合业务 CRUD 不作为框架 hot path；不再选第二套管理框架。版本、许可、安全、依赖需单独锁定。 |

## 4. 优先级、实施与回滚

先验证 D01/D02/D03/D04/D05/D06/D07/D09 的真实纵向路径，以及 PG 权威提交与 D08；用既定 30 个工程中的必要工程做切片，不另起产品。第二阶段可靠分布式与资源控制、D11；随后 L3/专用索引、真实文件规模、分片和扩展组件，全部目标与原 WP 不裁剪。每项基准必须以最简单正确实现为对照，再与修复竞品比较。性能挑战未达须提交瓶颈、原始报告、替代方案、回滚触发；功能硬门槛未过不能发布。

主要淘汰规则：未证明正确性、兼容性、许可或恢复即拒绝；功能相同而增加运维或开发复杂度且没有实际收益则拒绝；单纯作者跑分、Star、更新日期、宣传不算证据；有真实收益但维护风险过高则通过明确隔离 adapter 限制用途。按 [GitHub 独立审核计划](GITHUB-REVIEW-PLAN.md) 补齐所有固定 SHA/许可证/发行/依赖 API 路径和真实测试，不能跳过尚未核实的候选。

## 5. 未完成证据

本轮核对了上述链接对应公开页面及部分源码/文档，未 clone 并固定构建所有仓库，未核验所有最新 NuGet 版本、许可证、供应链状态，未进行任何运行时/硬件测试。FastHtmlParser、Means、特殊索引、平台栈及其依赖的完整源码审核为待办。未确认所有 .NET 11 稳定包组合、Serilog 实际内存/延迟、插件卸载、严格全局配额、PG 容量、S3 故障恢复。具体取舍均标注为设计裁决或候选，不能包装成已经证明最优。WP00 不允许以网络失败填假 SHA 或版本号。
