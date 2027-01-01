---
name: maguire-host-ops
description: 部署、启动、扩容、排查或运维 Maguire.Host 分布式采集节点（Coordinator / Worker / All）时使用。覆盖 PG16/SQLite/Redis 选型、Kiri 轻量容器联调、/v1/capabilities 能力探针、Node/Playwright 环境检查、Fake-IP 198.18.0.0/15 排错、HRW 分片均衡与 Safe Drain。
---

# Maguire.Host 分布式部署与运行时运维

## 1. 角色划分与最小部署

- **控制主节点（`--role Coordinator` 或单机 `--role All`）**：连 PostgreSQL 16（或开发 SQLite），监听 HTTP `5080` + gRPC `5081`。
- **远端采集机（`--role Worker`）**：**零 Platform 依赖**，只需部署 `Maguire.Host` + 按需安装 Node.js 24+ / Chromium，指定 `--worker-id`、`--zone`、`--coordinator-grpc`、`--coordinator-token`，自动通过 gRPC 发现分片数并参与有界 HRW 分片均衡。
- **平台控制台（`Maguire.Platform`）**：全网仅需 1 套。
- **统一环境原则**：初期所有 Worker 装相同运行环境最省心；等机器规模扩大且浏览器内存占比显著时再拆分纯 HTTP 节点与浏览器节点。

## 2. 必备环境变量与安全基线

| 变量 / 参数 | 用途 |
| --- | --- |
| `MAGUIRE_API_KEYS` | `token=tenant[:admin][:scope1,scope2];...`，未配则 `/v1/*` 全部返回 `401` |
| `MAGUIRE_SECRET_MASTER_KEY` | 32 字节 Base64 主密钥；PG 模式缺失即 fail-fast |
| `--allowed-artifact-root` | 限制 `POST /v1/spiders` 本地安装白名单根目录 |
| `--enable-js-sandbox` | 启用宿主常驻 Node.js 24+ 补环境沙箱池（支持 `js.node.v1`） |
| `--allow-loopback <host:port>` | 仅本地开发联调精确放行回环中继，生产禁用 |
| `--http-trace-retention-days` | 原始抓包留存天数（默认 180 天） |

## 3. 健康检查与排错清单

1. **查能力矩阵**：`GET /v1/capabilities`（带 `X-Maguire-Api-Key`），核验 `schemaVersion`、`runtimeCapabilities`（`http` / `downloader` / `js.node.v1` / `playwright.v1`）、`jsSandbox` 槽位与 `playwright.available`。
2. **报错 `RFC 6890 special-purpose IPv4 address '198.18.x.x' is blocked`**：本机 Clash/Mihomo/Surge 等透明代理启用了 **Fake-IP** 模式，把公网域名解析成 `198.18.0.0/15`。将目标域名加入 `fake-ip-filter` 直连白名单，或关闭 TUN 改用显式 HTTP 代理端口，**禁止为了开发方便全局关闭 `EndpointSecurityPolicy`**。
3. **Playwright 显示 `available: false`**：`Microsoft.Playwright` 按精确 revision 查找 Chromium（如 `1.66.0` → `1259`）。生产环境固定执行 `playwright install chromium`；本地开发只装 Chromium 即可，不需要 Firefox/WebKit。
4. **Kiri 轻量容器（替代 Docker Desktop）**：macOS 可直接用 `/Users/wong/.kiri/bin/kiri daemon`（~15MB 内存、空闲休眠）+ `/Users/wong/.kiri/bin/docker` 拉起测试 PostgreSQL / Redis。
5. **节点维护**：先 `POST /v1/cluster/rebalance` 或 `POST /v1/workers/{id}/drain` 平滑排空，确认在途任务清零再停机升级。
