# Maguire（马奎尔）Framework

**2026-12-18 | 已实现 & 持续验证 | .NET 11 / C# 15**

本项目命名为 **Maguire（马奎尔）**（灵感源自蜘蛛侠托比·马奎尔），是一个面向分布式数据采集运行时系统的 **.NET 11 / C# 15** 框架仓库（`Maguire.Framework.slnx`，固定 `30` 个工程）。Platform 为独立 6 工程业务管理仓，按总体规范不并入本仓库。

## 构建、测试与运行

> 本仓库全局锁定 `net11.0` + C# `15.0`、`TreatWarningsAsErrors=true` 与 `--locked-mode` 依赖锁。

```bash
# 全量锁定还原、Release 编译、单元/契约/故障/集成测试与端到端 Sample 验证
./scripts/verify-all.sh

# 单独编译与运行全部测试
dotnet restore --locked-mode Maguire.Framework.slnx
dotnet build Maguire.Framework.slnx -c Release --no-restore
dotnet test Maguire.Framework.slnx -c Release --no-build

# 运行内嵌多步签名 + 子任务 + CAS 资产端到端示例
dotnet run --project samples/Maguire.Samples/Maguire.Samples.csproj -c Release --no-build

# 启动独立宿主（支持 all / api / coordinator / worker 角色与 sqlite / postgres 存储）
dotnet run --project host/Maguire.Host/Maguire.Host.csproj -c Release -- doctor --storage sqlite --connection "Data Source=/tmp/maguire.db"
dotnet run --project host/Maguire.Host/Maguire.Host.csproj -c Release -- serve --role all --storage sqlite --connection "Data Source=/tmp/maguire.db" --api-keys "dev-key=tenant-a:true:spiders:write,policies:write,cluster:write"
```

> **当前已验范围与未验边界**：单机核心组件、SQLite WAL 与本地 PostgreSQL 16.14（含双库物理分片、3 进程拆分角色部署、`python3` 外部 API 客户端与 `Maguire.Samples`）已在本机实测通过；多节点 Linux 10GbE 集群规模（WP10 `W01–W18`）、72 小时连续稳定性（`P18`/`W10`）、外部 Docker 容器集群（Redis/RabbitMQ/Kafka/MinIO）、PG 同步备库切换（`R13`）、云端远程 SSH DevWorker（`D07` 云端部分）与独立 Platform 仓库（WP11）仍保持 `NOT_RUN` / `BLOCKED`，详见 [implementation-status](docs/implementation-status.md)。

## 架构与设计文档索引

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
| [first-principles-SKILL](docs/evidence/first-principles-SKILL.md) | 第一性原理工程实践指南 |
| [TECH-STACK-AUDIT](docs/evidence/TECH-STACK-AUDIT.md) | 第一性原理逐项复审、风险与选型门禁 |
| [GITHUB-REVIEW-PLAN](docs/evidence/GITHUB-REVIEW-PLAN.md) | 上游源码验证任务说明 |
| [implementation-status](docs/implementation-status.md) | 实施证据记录与真值台账 |

## 核心裁决

Spider 是业务能力，Package 是独立可装载单元，Operation 是可调用业务方法，Task 是可恢复最小工作。Downloader 为共享传输模块；数据不必经过下载分支。固定执行器负责业务流转；轻量全局 Observer 只观测，不做业务拦截；Serilog 作为唯一正式日志 provider（标准 ILogger 接口）；业务显式签名、解密；需要临时签名则实际准入后构造，持久任务保存业务输入。标准 C# 工程开发，正式部署 DLL 包，JSON 仅描述；动态插件默认 JIT，预留执行器边界。保留固定 30 工程，避免新增空壳模块。未运行对应测试与集群门槛，禁止宣布达标。

## 执行范围速查（与总体 F/W/P/R/D 一致）

| MUST（做） | MUST NOT（不做） | 条件建设/启用 |
|---|---|---|
| 动态 C# Package、版本、Operation/Handler、任务生命周期、业务 API、完整 Worker | 无代码 Spider、每业务手写 Controller、历史兼容、插件市场 | 动态加载器原生基线，Natasha/McMaster 对照后仅一个正式实现 |
| 标准 Downloader、状态/会话、显式签名、多级动态任务、结果/资产分支 | 自研 HTTP/TLS、裸共享 Cookie、强制 Middleware 签名绑定、默认中央 MQ 搬响应 | 特殊 Transport、浏览器和 multipart 适配必交付但按授权及能力启用 |
| 集群分层并发/速率、横切配额、资源背压、固定三边界 Observer、Serilog、OTel | 全局通用 Middleware Chain、Order/热加载中间件、无界日志、双配额权威 | Redis/Garnet 权威替代仅通过证明后 ADR；日志 sink 按 D11 |
| PG/SQLite 事务、精确去重、L1/L2/L3、恢复、Outbox/Inbox、可选 MQ 与 S3 适配 | 全量 RAM、概率跳过、每 Task 一个 Timer、所有部署强制启动所有中间件 | L3 专用索引、SIMD、AOT、分片部署按负载与门禁；不删既定交付能力 |
| 标准 csproj/F5、云端 DevWorker、原生 IDE/SSH、独立 Platform | 自研调试器、在生产 Worker 暂停断点、平台依赖或改内核表 | RemoteTransport 网关仅实际有需求且授权验证后建设 |
