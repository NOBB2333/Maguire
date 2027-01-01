# Maguire.Framework 中文文档导航（DOC-Maguire）

> **适用版本**：`.NET 11`（`net11.0` / `C# 15.0`）｜**Schema 基线**：`V14`｜**SDK 版本**：`Maguire.Sdk 1.2.0`｜**工程规模**：`Maguire.Framework.slnx`（31 个工程，含 `Maguire.JsSandbox.Node`）  
> 本目录面向需要**快速上手运行、编写 `.spider` 爬虫包、二次开发框架内核、以及生产部署与排障**的工程师。原始规范与 ADR 档案仍保留在 `docs/` 下作为设计真值台账。

---

## 一、文档清单

| 文档 | 内容摘要 | 推荐对象 |
|---|---|---|
| [01-QUICKSTART.md](./01-QUICKSTART.md) | 5 分钟跑起 `Maguire.Host`（SQLite 与 PostgreSQL 16 两种模式）、核心环境变量、构建并安装示例 `.spider` 包（`weather-forecast`、`gold-quote`、`fx-rates`）、触发第一次运行与查看结果 | 所有人（首次接触必读） |
| [02-ARCHITECTURE-AND-RUNTIME.md](./02-ARCHITECTURE-AND-RUNTIME.md) | 统一式 Runtime 架构详解：Controller / Coordinator / Worker 角色、有界负载 HRW 一致性分片自动均衡与 Epoch 栅栏、`Zone` / `PinnedWorkers` 运行级热迁移路由、Frontier 漏斗与 XxHash128 精确去重、ALC 可回收热插拔与卸载诊断、九维非叠加配额与五阶段资源预算、CAS 安全资产、双阶段 Inbox 与 Outbox、Schema V14（物理数据集表 `datasets.tbl_*`、全量抓包 `runtime.http_exchange` 与 `routing_policy_json`） | 框架开发者 / 架构师 / SRE |
| [03-SPIDER-SDK-GUIDE.md](./03-SPIDER-SDK-GUIDE.md) | 基于真实示例工程（`weather-forecast`、`gold-quote`、`fx-rates`）及独立爬虫工程（`Maguire.Spiders.Gaokao/`）编写爬虫包：工程结构、`Maguire.Sdk 1.1.1` 与源生成器、`schemas/config.json` 与在线运行入参、`[SpiderOperation]`、`Http`/`Playwright`/`FileDownload` 传输、错误处理与重试、打包 `.spider`（`Maguire.Host.dll pack`）、安装/激活/排空/卸载、Fake-IP TUN 与 `--allow-loopback` 常见坑 | 爬虫作者 / 业务研发 |
| [04-HOST-API-AND-OPS.md](./04-HOST-API-AND-OPS.md) | `Maguire.Host` 完整 CLI 子命令与启动参数表（含 `HttpTrace` 抓包与空闲退避参数）、认证与 20 个 Scope（含 `results:read` 与 Schema V12 归属表保护）、控制面 REST/gRPC 路由速查表（含 `/v1/datasets`、物理数据字典导出、`/v1/runs/{runId}/requests`、包内 `docs/` 接口与 `WriteHttpExchanges`）、SSE 事件流与断点续传、Prometheus `_bucket` 指标、故障排查清单 | 运维 SRE / 平台接入方 |
| **[05-AI-AGENT-PLAYBOOK.md](./05-AI-AGENT-PLAYBOOK.md)** | **AI Agent 标准化操作手册**：关键路径索引表、从零开发/注释/`schemas/config.json` + `schemas/datasets.json` + `docs/`（禁 `.svg`）/打包/激活 `.spider`、HTTP API (`5080`) 发现与抓包排障、分布式多机部署命令模板（Coordinator vs 远端纯 Worker）、常见踩坑红线 | AI Agent / 研发 / 运维 |
| **[06-JS-SANDBOX-AND-NODE.md](./06-JS-SANDBOX-AND-NODE.md)** | **Node.js 24+ 补环境与 JS 沙箱实战指南**：当前落地进度与 V2 待办全景、为什么只用 Node 24 LTS+、零构建纯 JS 与 `js-src/` 打包单文件双模式示例、`Playwright` 统一能力标记方案、打包/调用/单测完整命令与安全边界 | 爬虫作者 / 架构师 / SRE |

### 调研与评审档案（`research/`）

| 文档 | 内容摘要 |
|---|---|
| [research/01-codex-opensandbox-means-review.md](./research/01-codex-opensandbox-means-review.md) | Codex（`gpt-6.2-sol`）架构独立评审与改造裁决：CPU/GC 热路径诊断、`Host → 分片 → Worker 舱片栈`、`OpenSandbox` / `Means` 三档技术取舍 |
| [research/02-codex-eval-round1-report.md](./research/02-codex-eval-round1-report.md) | Maguire V7 双仓库第一轮深度评审报告（历史基线档案） |
| [research/03-codex-eval-round2-plan.md](./research/03-codex-eval-round2-plan.md) | Maguire V7 三批改动施工单（契约适配层修复拍板稿） |
| [research/04-open-source-competitive-research.md](./research/04-open-source-competitive-research.md) | GitHub 开源爬虫平台对标与差异化调研报告（Crawlab / Apify / Scrapyd / URLFrontier / DotnetSpider 等） |
| [research/05-codex-scaling-hol-and-quota-storm-review.md](./research/05-codex-scaling-hol-and-quota-storm-review.md) | Codex（同一会话复核）横向扩展、队头阻塞、配额重试风暴（`50ms` 封顶 + 共享唤醒风暴）与 `Means`/`OpenSandbox` 对照改造拍板稿 |
| [research/06-codex-quota-and-fairness-diff-verification.md](./research/06-codex-quota-and-fairness-diff-verification.md) | Codex 对配额重试风暴与公平 Claim 改造 diff 的独立审查报告（已逐项修复其中 3 项 P1 竞态与 P2 边界问题） |
| [research/07-codex-final-signoff-review.md](./research/07-codex-final-signoff-review.md) | Codex 最终只读复签报告（数据库改造项全部通过；另查出 3 处收尾竞态已随即修复并通过全部 350 项测试） |

---

## 二、按角色的阅读路线

### 1. 爬虫作者（写爬虫包、做本地联调、发布 `.spider`）
1. [01-QUICKSTART.md](./01-QUICKSTART.md) — 用 SQLite 模式跑起本地 `Maguire.Host`，了解如何安装和触发示例包。
2. [03-SPIDER-SDK-GUIDE.md](./03-SPIDER-SDK-GUIDE.md) — 掌握 `[Spider]`、`[SpiderOperation]`、`SpiderContext`、`maguire dev/test/pack` 与 Fake-IP 代理排查。
3. [04-HOST-API-AND-OPS.md](./04-HOST-API-AND-OPS.md)（按需查阅）— 使用 `/v1/dev/sessions` 远程开发会话、`/v1/runs/{id}/events` SSE 观察实时日志与进度。

### 2. 框架开发者（改内核、扩展存储/传输适配器、集成控制面）
1. [02-ARCHITECTURE-AND-RUNTIME.md](./02-ARCHITECTURE-AND-RUNTIME.md) — 掌握权威状态、分片栅栏、九维非叠加配额、双阶段 Inbox 与 Schema V14 约束。
2. [03-SPIDER-SDK-GUIDE.md](./03-SPIDER-SDK-GUIDE.md) — 理解源生成器 `Maguire.Generators` 与 `CollectibleAlcPluginLoader` 对插件程序集的边界要求。
3. [04-HOST-API-AND-OPS.md](./04-HOST-API-AND-OPS.md) — 核对 REST/gRPC 契约、权限 Scope、归属表 fail-closed 逻辑。
4. 深入设计规范时再查阅上级目录的 [README.md](../README.md) 与 `docs/architecture/TECHNICAL-SPEC.md`。

### 3. 运维 SRE（部署集群、配置安全与监控、排障）
1. [01-QUICKSTART.md](./01-QUICKSTART.md) — 熟悉 PostgreSQL 16 生产存储启动流程与密钥配置。
2. [04-HOST-API-AND-OPS.md](./04-HOST-API-AND-OPS.md) — 配置最小权限 API Key、持久化主密钥、Redis/S3/MQ、`Prometheus /metrics` 抓数、常见故障处置。
3. [02-ARCHITECTURE-AND-RUNTIME.md](./02-ARCHITECTURE-AND-RUNTIME.md) — 理解集群拆分角色部署（`api` / `coordinator` / `worker`）、排空（Drain）与 Epoch 租约恢复机制。

---

## 三、与 `Maguire.Platform` 的关系

- **`Maguire.Framework`**（本仓库）：纯运行时底座，提供分布式调度、任务 Frontier、插件热插拔、传输引擎、CAS 资产、Outbox/Inbox、空闲自适应退避与 `/v1` 控制面（REST + SSE + gRPC + OpenAPI + Prometheus）。
  - **分布式生产部署只需按角色拆分**：控制调度主节点运行 `Maguire.Host --role Coordinator`（或 `--role All`），**远端采集 Worker 服务器仅需部署 `Maguire.Host --role Worker`（无需部署 `Maguire.Platform`）**，通过 `--coordinator-grpc` 接入主节点即可横向扩容。
- **`Maguire.Platform`**（独立平台仓库）：基于 `XiHan.BasicApp` 企业底座与 Tier-3 `XiHan.BasicApp.Maguire` 模块构建的可视化管控台与 B2B 数据商业交付平台，包含 **11 个精简页面**（顶层 `运行总览` + 数据采集 4 项 / 开放服务 3 项 / 系统运维 3 项），**全网只需集中部署 1 套**，通过 HTTP/SSE 联邦纳管 1 个或多个 `Maguire.Host` 集群。
- 内置 **8 个默认示例爬虫**位于 `Maguire.Platform/samples/`（`weather-forecast@1.1.3`、`gold-quote@1.1.3`、`fx-rates@1.1.3`、`global-pulse@1.0.2`、Node 24+ 示例 `js-pure-sign@1.0.3` / `js-dom-challenge@1.0.3`，以及 Playwright 示例 `browser-snapshot@1.0.0` / `browser-dynamic-probe@1.0.0`）；独立高考爬虫包位于仓库外同级目录 `Maguire.Spiders.Gaokao/`（当前 `v1.1.1`，140 详情字段 + 46 摘要字段全量审计入库）。
