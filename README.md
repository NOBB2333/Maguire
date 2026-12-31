# Maguire（马奎尔）Framework

**2027-01-01 | 已实现 & 持续验证 | .NET 11 / C# 15 | Schema V14**

本项目命名为 **Maguire（马奎尔）**（灵感源自蜘蛛侠托比·马奎尔），是一个面向企业级统一运行时与分布式数据采集的 **.NET 11 / C# 15** 框架仓库（`Maguire.Framework.slnx`，固定 `30` 个工程）。配套管控台与 B2B 数据交付平台见独立仓库 [Maguire.Platform](https://github.com/NOBB2333/Maguire.Platform)。

## 分布式多机执行实景（并行 vs 定向隔离）

> 以下均为真实双节点（`worker-local-01` `cn-east` 负责分片 `#0, #3` + 纯 gRPC `worker-local-02` `cn-west` 负责分片 `#1, #2`）联调实拍截图，零 mock 数据。

### 1. 两个节点一起跑（`AutoBalanced`） vs 分开跑（`PinnedWorkers`）

<table>
  <tr>
    <th width="50%">两个一起跑 · 全集群自动均衡（Run #1478）</th>
    <th width="50%">分开跑 · 指定节点定向隔离（Run #1479）</th>
  </tr>
  <tr>
    <td align="center"><a href="./DOC-Maguire/assets/cluster-dual-parallel.png"><img src="./DOC-Maguire/assets/cluster-dual-parallel.png" alt="双节点并行执行 cluster-dual-parallel" /></a><br/><sub>两台 Worker 同时并行执行（<code>8/3</code> 与 <code>8/5</code>），底部实时连线同时指向两节点</sub></td>
    <td align="center"><a href="./DOC-Maguire/assets/cluster-single-isolated.png"><img src="./DOC-Maguire/assets/cluster-single-isolated.png" alt="单节点定向隔离执行 cluster-single-isolated" /></a><br/><sub>仅 <code>worker-local-02</code>（<code>cn-west</code>）执行（<code>8/8</code>），<code>worker-local-01</code> 空闲待命（<code>0/0</code>）</sub></td>
  </tr>
  <tr>
    <td align="center"><a href="./DOC-Maguire/assets/quota-dual-parallel.png"><img src="./DOC-Maguire/assets/quota-dual-parallel.png" alt="02-quota 双节点并行全景图" /></a><br/><sub><code>02-quota</code> 6 层实时配额全景图：<code>Run #1478 [全集群均衡]</code> 授权至双节点</sub></td>
    <td align="center"><a href="./DOC-Maguire/assets/quota-single-isolated.png"><img src="./DOC-Maguire/assets/quota-single-isolated.png" alt="02-quota 单节点定向全景图" /></a><br/><sub><code>02-quota</code> 6 层实时配额全景图：<code>Run #1479 [指定 1 台]</code> 仅下发 <code>worker-local-02</code></sub></td>
  </tr>
</table>

### 2. 横向扩容接入与运行中热切节点路由（Schema V14）

<table>
  <tr>
    <th width="50%">纯 Worker 横向扩容向导（零 Platform 依赖）</th>
    <th width="50%">运行中热调整分配策略（原子迁移待跑任务）</th>
  </tr>
  <tr>
    <td align="center"><a href="./DOC-Maguire/assets/cluster-onboarding-wizard.png"><img src="./DOC-Maguire/assets/cluster-onboarding-wizard.png" alt="纯 Worker 横向扩容向导" /></a><br/><sub>填节点名/区域/并发/主控 gRPC 地址，一键复制 Linux/macOS 或 Docker 启动命令</sub></td>
    <td align="center"><a href="./DOC-Maguire/assets/runs-hot-routing-modal.png"><img src="./DOC-Maguire/assets/runs-hot-routing-modal.png" alt="运行中热调整分布式路由策略" /></a><br/><sub>调用 <code>PATCH /v1/runs/{id}/routing</code> 不中断在途任务，迁移 <code>Ready/RetryWait</code> 队列</sub></td>
  </tr>
</table>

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

# 单机模式（SQLite）
dotnet run --project host/Maguire.Host/Maguire.Host.csproj -c Release -- doctor --storage sqlite --connection "Data Source=/tmp/maguire.db"
dotnet run --project host/Maguire.Host/Maguire.Host.csproj -c Release -- serve --role all --storage sqlite --connection "Data Source=/tmp/maguire.db" --api-keys "dev-key=tenant-a:true:spiders:write,policies:write,cluster:write"

# 分布式双节点模式（PostgreSQL 16 + 有界 HRW 自动均衡 + gRPC ListPartitions 自动发现分片）
# 节点 1（主控 + 执行，cn-east，分片数 4）
dotnet host/Maguire.Host/bin/Release/net11.0/Maguire.Host.dll --role All --storage Postgres \
  --connection "Host=<PG>;Port=5432;Database=maguire_runtime;Username=postgres;Password=<PW>" \
  --port 5080 --grpc-port 5081 --partitions 4 --worker-id worker-01 --zone cn-east --concurrency 8

# 节点 2..N（远端纯 Worker，零 Platform 依赖，自动发现分片拓扑）
dotnet host/Maguire.Host/bin/Release/net11.0/Maguire.Host.dll --role Worker --storage Postgres \
  --connection "Host=<PG>;Port=5432;Database=maguire_runtime;Username=postgres;Password=<PW>" \
  --worker-id worker-02 --zone cn-west --coordinator-grpc http://<MAIN_HOST>:5081 --coordinator-token "<TOKEN>" --concurrency 8
```

## 实战文档与 AI Agent 手册（`DOC-Maguire/`）

- [DOC-Maguire 导航](DOC-Maguire/README.md)：中文快速上手、架构机制、SDK 开发、Host API 运维与 AI 手册
- [05-AI-AGENT-PLAYBOOK.md](DOC-Maguire/05-AI-AGENT-PLAYBOOK.md)：面向 AI Agent / 研发的 `.spider` 开发打包、HTTP API (`5080`) 调度排障与多机部署标准流程
- `.agents/skills/maguire-spider-dev/SKILL.md`：爬虫包开发与文档三件套（`schemas/config.json`、`schemas/datasets.json`、`docs/` 禁 SVG）Skill

> **当前已验范围与未验边界**：单机核心组件、SQLite WAL、本地 PostgreSQL 16.14（含 Schema V14 有界 HRW 自动分片均衡、`ListPartitions` 拓扑发现、运行级 `AutoBalanced / Zone / PinnedWorkers` 路由及运行中热迁移实测 6:6 并行 / 0:12 隔离 / 24 任务热切迁移 6 条零失败、`datasets.tbl_*`、`runtime.http_exchange` 180 天抓包、`python3` 外部客户端与 `Maguire.Samples`）已在本机实测通过；跨机房多节点 Linux 10GbE 集群规模（WP10 `W01–W18`）、72 小时连续稳定性（`P18`/`W10`）、外部 Docker 容器集群（Redis/RabbitMQ/Kafka/MinIO）、PG 同步备库切换（`R13`）与云端远程 SSH DevWorker（`D07` 云端部分）仍保持 `NOT_RUN` / `BLOCKED`，详见 [implementation-status](docs/implementation-status.md)。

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
