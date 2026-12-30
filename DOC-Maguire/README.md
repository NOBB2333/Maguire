# Maguire.Framework 中文文档导航（DOC-Maguire）

> **适用版本**：`.NET 11`（`net11.0` / `C# 15.0`）｜**Schema 基线**：`V13`｜**SDK 版本**：`Maguire.Sdk 1.1.1`｜**工程规模**：`Maguire.Framework.slnx`（固定 30 个工程）  
> 本目录面向需要**快速上手运行、编写 `.spider` 爬虫包、二次开发框架内核、以及生产部署与排障**的工程师。原始规范与 ADR 档案仍保留在 `docs/` 下作为设计真值台账。

---

## 一、文档清单

| 文档 | 内容摘要 | 推荐对象 |
|---|---|---|
| [01-QUICKSTART.md](./01-QUICKSTART.md) | 5 分钟跑起 `Maguire.Host`（SQLite 与 PostgreSQL 16 两种模式）、核心环境变量、构建并安装示例 `.spider` 包（`weather-forecast`、`gold-quote`、`fx-rates`）、触发第一次运行与查看结果 | 所有人（首次接触必读） |
| [02-ARCHITECTURE-AND-RUNTIME.md](./02-ARCHITECTURE-AND-RUNTIME.md) | 统一式 Runtime 架构详解：Controller / Coordinator / Worker 角色、HRW 一致性分片与 Epoch 栅栏、Frontier 漏斗与 XxHash128 精确去重、ALC 可回收热插拔与卸载诊断、九维非叠加配额与五阶段资源预算、CAS 安全资产、双阶段 Inbox 与 Outbox、Schema V13（按 Schema 物理数据集表 `datasets.tbl_*` 与统一全量 HTTP/HTTPS 抓包 `runtime.http_exchange`） | 框架开发者 / 架构师 / SRE |
| [03-SPIDER-SDK-GUIDE.md](./03-SPIDER-SDK-GUIDE.md) | 基于真实示例工程（`weather-forecast`、`gold-quote`、`fx-rates`）及独立爬虫工程（`Maguire.Spiders.Gaokao/`）编写爬虫包：工程结构、`Maguire.Sdk 1.1.1` 与源生成器、`schemas/config.json` 与在线运行入参、`[SpiderOperation]`、`Http`/`Playwright`/`FileDownload` 传输、错误处理与重试、打包 `.spider`（`Maguire.Host.dll pack`）、安装/激活/排空/卸载、Fake-IP TUN 与 `--allow-loopback` 常见坑 | 爬虫作者 / 业务研发 |
| [04-HOST-API-AND-OPS.md](./04-HOST-API-AND-OPS.md) | `Maguire.Host` 完整 CLI 子命令与启动参数表（含 `HttpTrace` 抓包参数）、认证与 20 个 Scope（含 `results:read` 与 Schema V12 归属表保护）、控制面 REST/gRPC 路由速查表（含 `/v1/datasets`、物理数据字典导出、`/v1/runs/{runId}/requests` 与 `WriteHttpExchanges`）、SSE 事件流与断点续传、Prometheus `_bucket` 指标、故障排查清单 | 运维 SRE / 平台接入方 |

---

## 二、按角色的阅读路线

### 1. 爬虫作者（写爬虫包、做本地联调、发布 `.spider`）
1. [01-QUICKSTART.md](./01-QUICKSTART.md) — 用 SQLite 模式跑起本地 `Maguire.Host`，了解如何安装和触发示例包。
2. [03-SPIDER-SDK-GUIDE.md](./03-SPIDER-SDK-GUIDE.md) — 掌握 `[Spider]`、`[SpiderOperation]`、`SpiderContext`、`maguire dev/test/pack` 与 Fake-IP 代理排查。
3. [04-HOST-API-AND-OPS.md](./04-HOST-API-AND-OPS.md)（按需查阅）— 使用 `/v1/dev/sessions` 远程开发会话、`/v1/runs/{id}/events` SSE 观察实时日志与进度。

### 2. 框架开发者（改内核、扩展存储/传输适配器、集成控制面）
1. [02-ARCHITECTURE-AND-RUNTIME.md](./02-ARCHITECTURE-AND-RUNTIME.md) — 掌握权威状态、分片栅栏、九维非叠加配额、双阶段 Inbox 与 Schema V13 约束。
2. [03-SPIDER-SDK-GUIDE.md](./03-SPIDER-SDK-GUIDE.md) — 理解源生成器 `Maguire.Generators` 与 `CollectibleAlcPluginLoader` 对插件程序集的边界要求。
3. [04-HOST-API-AND-OPS.md](./04-HOST-API-AND-OPS.md) — 核对 REST/gRPC 契约、权限 Scope、归属表 fail-closed 逻辑。
4. 深入设计规范时再查阅上级目录的 [README.md](../README.md) 与 `docs/architecture/TECHNICAL-SPEC.md`。

### 3. 运维 SRE（部署集群、配置安全与监控、排障）
1. [01-QUICKSTART.md](./01-QUICKSTART.md) — 熟悉 PostgreSQL 16 生产存储启动流程与密钥配置。
2. [04-HOST-API-AND-OPS.md](./04-HOST-API-AND-OPS.md) — 配置最小权限 API Key、持久化主密钥、Redis/S3/MQ、`Prometheus /metrics` 抓数、常见故障处置。
3. [02-ARCHITECTURE-AND-RUNTIME.md](./02-ARCHITECTURE-AND-RUNTIME.md) — 理解集群拆分角色部署（`api` / `coordinator` / `worker`）、排空（Drain）与 Epoch 租约恢复机制。

---

## 三、与 `Maguire.Platform` 的关系

- **`Maguire.Framework`**（本仓库）：纯运行时底座，提供分布式调度、任务 Frontier、插件热插拔、传输引擎、CAS 资产、Outbox/Inbox 与 `/v1` 控制面（REST + SSE + gRPC + OpenAPI + Prometheus）。
- **`Maguire.Platform`**（独立平台仓库）：基于 `XiHan.BasicApp` 干净企业底座与 Tier-3 `XiHan.BasicApp.Maguire` 模块构建的可视化管控台与 B2B 数据商业交付平台，包含 **工作台 / 数据采集 / 开放服务 / 系统运维** 4 分组 16 个页面，通过 HTTP/JSON 联邦连接一个或多个 `Maguire.Host` 实例。
- 示例爬虫源码位于 `Maguire.Platform/samples/`，本文档的 SDK 指南与快速开始直接引用这些真实源码和构建出的 `.spider` 包。
