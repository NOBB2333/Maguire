# Maguire（马奎尔）Framework / Platform 设计包

**2026-12-17 | 设计基线 | .NET 11 / C# 15**

本项目命名为 **Maguire（马奎尔）**（灵感源自蜘蛛侠托比·马奎尔）。这是用于交给本地 Coding Agent 的规范包，不是代码仓库或已通过验收的产品。将内容置于新的 Framework 仓库根目录；Platform 按总体规范独立创建，不加入 Framework Solution。先读 AGENTS.md。本设计基线保留全部底层目标、WP 及 F/W/P/R 门槛，主要修整业务 SDK、下载器、插件、开发联调、调用及资源控制，并由 D01–D11 补齐代码设计验收。本轮重点：轻量全局 Middleware（执行观测）、Serilog 日志、层级配额及阶段资源控制。全局架构规范与详细设计组成一套基线。

## 阅读顺序

| 文件 | 用途 |
|---|---|
| [AGENTS.md](AGENTS.md) | Agent 短约束 |
| [TECHNICAL-SPEC.md](docs/architecture/TECHNICAL-SPEC.md) | 总体架构、固定30+6工程、技术白名单、内核、分布式、指标与WP |
| [01-SPIDER-SDK](docs/design/01-SPIDER-SDK.md) | Spider、Operation、Task、双模式业务编码 |
| [02-DOWNLOADER](docs/design/02-DOWNLOADER.md) | HttpClient、状态化 GET/POST、签名时机与 Transport |
| [03-EXECUTION-AND-STATE](docs/design/03-EXECUTION-AND-STATE.md) | 分支循环、原子派生、会话、状态 |
| [04-MIDDLEWARE-DECISION](docs/design/04-MIDDLEWARE-DECISION.md) | 轻量全局观测、保留/删除边界，不做业务 Middleware |
| [05-SPIDER-PACKAGE](docs/design/05-SPIDER-PACKAGE.md) | C# 工程、DLL、目录/ZIP、Manifest |
| [06-PLUGIN-RUNTIME](docs/design/06-PLUGIN-RUNTIME.md) | Natasha/ALC/McMaster、热装载与排空 |
| [07-DEVELOPMENT](docs/design/07-DEVELOPMENT.md) | F5、云端开发 Worker、SSH、Watch、测试 |
| [08-CONCURRENCY-OPTIONS](docs/design/08-CONCURRENCY-OPTIONS.md) | 真正集群全局并发、限速、动态配置 |
| [09-OPERATION-API](docs/design/09-OPERATION-API.md) | 临时查询、批量、业务关联、开放接口 |
| [10-IMPLEMENTATION-AND-ACCEPTANCE](docs/design/10-IMPLEMENTATION-AND-ACCEPTANCE.md) | D01–D11 验收及实施顺序 |
| [11-OBSERVABILITY](docs/design/11-OBSERVABILITY.md) | 日志、耗时、Trace、Metrics、故障与选型门禁 |
| [ARCHITECTURE-DIAGRAMS](docs/architecture/ARCHITECTURE-DIAGRAMS.md) | 总体架构、全局配额、分阶段资源三张图 |
| [CHANGELOG](docs/architecture/CHANGELOG.md) | 架构变更、保留范围、证据缺口 |
| [first-principles-SKILL](docs/evidence/first-principles-SKILL.md) | 找回的第一性原理 Skill 原文（参考子文件未恢复，不是独立完整 Skill 安装包） |
| [TECH-STACK-AUDIT](docs/evidence/TECH-STACK-AUDIT.md) | 第一性原理逐项复审、风险与选型门禁 |
| [GITHUB-REVIEW-PLAN](docs/evidence/GITHUB-REVIEW-PLAN.md) | 可并行交给本地 Agent 的上游源码验证任务 |
| [implementation-status](docs/implementation-status.md) | 实施证据记录起点 |

## 核心裁决

Spider 是业务能力，Package 是独立可装载单元，Operation 是可调用业务方法，Task 是可恢复最小工作。Downloader 为共享传输模块；数据不必经过下载分支。固定执行器负责业务流转；轻量全局 Observer 只观测，不做业务拦截；Serilog 作为唯一正式日志 provider（标准 ILogger 接口）；业务显式签名、解密；需要临时签名则实际准入后构造，持久任务保存业务输入。标准 C# 工程开发，正式部署 DLL 包，JSON 仅描述；动态插件默认 JIT，预留执行器边界。云端专用开发 Worker 为核心联调模式，复用现有调试工具。保留固定30+6工程，避免新增空壳模块。未运行所有测试，禁止宣布达标。

## 执行范围速查（与总体 F/W/P/R/D 一致）

| MUST（做） | MUST NOT（不做） | 条件建设/启用 |
|---|---|---|
| 动态 C# Package、版本、Operation/Handler、任务生命周期、业务 API、完整 Worker | 无代码 Spider、每业务手写 Controller、历史兼容、插件市场 | 动态加载器原生基线，Natasha/McMaster 对照后仅一个正式实现 |
| 标准 Downloader、状态/会话、显式签名、多级动态任务、结果/资产分支 | 自研 HTTP/TLS、裸共享 Cookie、强制 Middleware 签名绑定、默认中央 MQ 搬响应 | 特殊 Transport、浏览器和 multipart 适配必交付但按授权及能力启用 |
| 集群分层并发/速率、横切配额、资源背压、固定三边界 Observer、Serilog、OTel | 全局通用 Middleware Chain、Order/热加载中间件、无界日志、双配额权威 | Redis/Garnet 权威替代仅通过证明后 ADR；日志 sink 按 D11 |
| PG/SQLite 事务、精确去重、L1/L2/L3、恢复、Outbox/Inbox、可选 MQ 与 S3 适配 | 全量 RAM、概率跳过、每 Task 一个 Timer、所有部署强制启动所有中间件 | L3 专用索引、SIMD、AOT、分片部署按负载与门禁；不删既定交付能力 |
| 标准 csproj/F5、云端 DevWorker、原生 IDE/SSH、独立 Platform | 自研调试器、在生产 Worker 暂停断点、平台依赖或改内核表 | RemoteTransport 网关仅实际有需求且授权验证后建设 |

性能数字仅为挑战值。所有必做能力按工作包依赖顺序实现；不把选型候选、未运行测试、原型或部署选项当成已交付。
