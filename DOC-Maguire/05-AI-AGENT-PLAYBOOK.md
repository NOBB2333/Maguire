# 05 — AI Agent 标准化操作手册（Maguire.Framework）

> **面向读者**：Claude Code、Gemini CLI、Codex、Cursor 等 AI 编程与运维代理（同样适合资深研发速查）。  
> **目标**：让 Agent 在**不猜路径、不猜端口、不踩红线**的前提下，独立完成 `.spider` 开发打包、HTTP API (`5080`) 调度与排障、物理数据集与抓包检查，以及分布式多机部署。

---

## 一、架构与关键路径速查表

| 关注点 | 真实路径 / 端口 / 标识符 | 说明 |
| --- | --- | --- |
| 宿主工程 | `Maguire.Framework/host/Maguire.Host/Maguire.Host.csproj` | 单一可执行宿主，支持 `--role All \| Api \| Coordinator \| Worker` |
| 宿主默认联调端口 | HTTP `5080` / gRPC `5081` | CLI 默认 HTTP 是 `8080`，与 `Maguire.Platform` 联调时显式传 `--port 5080 --grpc-port 5081` |
| 宿主配置与退避默认 | `src/Maguire.Hosting/Server/MaguireServerOptions.cs` | Worker 空闲退避 `15ms → 500ms`，Coordinator 扫库退避 `50ms → 1000ms` |
| 即时唤醒器 | `src/Maguire.Hosting/Server/MaguireRuntimeHostServices.cs`（`RunCompletionNotifier`） | 新任务 / 追加 / 恢复 / 提交时 **0ms 即时唤醒**，兼顾毫秒响应与极低空载 CPU |
| 控制面核心 API | `src/Maguire.Hosting/Api/MaguireOpenControlEndpoints.cs` | `/v1/spiders`、`/v1/runs`、`/v1/plans`、`/v1/workers`、`/v1/resource-policies/{scope}/{id}` |
| 数据集 / 抓包 / 包内文档 API | `src/Maguire.Hosting/Api/MaguireDatasetAndTraceEndpoints.cs` | `/v1/datasets`、`/v1/runs/{runId}/requests`、`/v1/spiders/{packageId}/versions/{version}/docs` |
| 制品包元数据校验 | `src/Maguire.Hosting/Plugins/Packaging/SpiderPackageMetadataProvider.cs` | 校验 `schemas/datasets.json` 与 `docs/`（白名单扩展名，拒绝 `.svg` 和软链） |
| 权威数据库基线 | Schema `V14`（PostgreSQL 默认；本地测试可用 SQLite） | 业务物理表 `datasets.tbl_*`（SQLite 为 `dataset_*`）、全量 180 天抓包 `runtime.http_exchange`、`routing_policy_json` 分布式任务路由 |
| gRPC 集群契约 | `src/Maguire.Hosting/Protos/maguire_cluster.proto` | `RegisterWorker`（含 `--zone`）、`ListPartitions`（远端 Worker 自动发现分片拓扑）、`AcquirePartition`、`PullTasks`、`CommitBatch`、`WriteHttpExchanges` |
| 内置示例爬虫 | `Maguire.Platform/samples/` | `weather-forecast@1.1.2`、`gold-quote@1.1.2`、`fx-rates@1.1.2`、`global-pulse@1.0.1` |
| 独立业务爬虫包 | `Maguire.Spiders.Gaokao/`（仓库外同级目录） | `maguire.gaokao@1.1.1`（详情 140 字段 + 摘要 46 字段等全量审计入库） |
| 目标框架 | `.NET 11`（`net11.0` / `C# 15.0`） | 强制 `TreatWarningsAsErrors=true` 与 `--locked-mode` |

---

## 二、从零开发、补充文档元数据、打包与激活 `.spider`

### 第 1 步：生成脚手架或新建工程

```bash
cd Maguire.Framework

# 方式 A：使用内置脚手架生成新爬虫工程
dotnet run --project host/Maguire.Host/Maguire.Host.csproj -c Release -- \
  new spider my-crawler --output ../Maguire.Spiders.MyCrawler \
  --package-id maguire.my-crawler --spider-id my-crawler --version 1.0.0
```

确认 `.csproj` 满足以下 3 项硬要求：
- `<TargetFramework>net11.0</TargetFramework>` 与 `<EnableDynamicLoading>true</EnableDynamicLoading>`
- 仅引用 `<PackageReference Include="Maguire.Sdk" Version="1.1.1" />`（或对齐仓库源版本）
- 随输出目录复制清单、Schema 与内嵌文档：

```xml
<ItemGroup>
  <None Update="spider.json" CopyToOutputDirectory="PreserveNewest" />
  <None Include="schemas\config.json" CopyToOutputDirectory="PreserveNewest" Link="schemas\config.json" />
  <None Include="schemas\datasets.json" CopyToOutputDirectory="PreserveNewest" Link="schemas\datasets.json" />
  <None Include="docs\**" CopyToOutputDirectory="PreserveNewest" LinkBase="docs" />
</ItemGroup>
```

### 第 2 步：补齐三份标准化元数据文件

1. **`schemas/config.json`**（运行参数表单 JSON Schema 2020-12）：供平台「运行记录」宽抽屉自动渲染引导式表单（含默认值、范围校验、敏感密钥引用 `secretRef` 字段）。
2. **`schemas/datasets.json`**（业务数据字典）：声明每个产出 DTO 的中文表名、字段中文名、说明及 `valueMap` 枚举字典映射。**启动与写入时框架会自动同步至 PostgreSQL 的 `COMMENT ON TABLE` / `COMMENT ON COLUMN`**，并在平台「采集数据」页实现中文表头与枚举值翻译。
3. **`docs/`**（内嵌说明文档）：入口通常为 `docs/README.md`，支持附加流程图/示意图。
   - **允许扩展名**（源码 `SpiderPackageMetadataProvider.AllowedExtensions`）：`.md`、`.markdown`、`.txt`、`.png`、`.jpg`、`.jpeg`、`.webp`、`.gif`（单文件 ≤ 10 MiB）。
   - **严禁放入 `.svg` 文件**（防 XSS 与渲染策略拒绝），严禁符号链接或越界相对路径。

在 `spider.json` 中显式声明三者：

```json
{
  "manifestVersion": 1,
  "packageId": "maguire.my-crawler",
  "version": "1.0.0",
  "sdkVersion": "1.1.1",
  "runtime": "managed",
  "entryAssembly": "Maguire.Spiders.MyCrawler.dll",
  "entryType": "Maguire.Sdk.Generated.GeneratedSpiderPackageRegistration_Maguire_Spiders_MyCrawler",
  "spiders": [{ "id": "my-crawler", "operations": ["items.crawl"] }],
  "capabilities": ["http"],
  "configurationSchema": "schemas/config.json",
  "datasetSchema": "schemas/datasets.json",
  "documentation": { "root": "docs", "entry": "docs/README.md" }
}
```

### 第 3 步：构建并打包 `.spider`

```bash
cd Maguire.Framework
dotnet build ../Maguire.Spiders.MyCrawler/Maguire.Spiders.MyCrawler.csproj -c Release --nologo
dotnet host/Maguire.Host/bin/Release/net11.0/Maguire.Host.dll pack \
  --project ../Maguire.Spiders.MyCrawler/Maguire.Spiders.MyCrawler.csproj \
  --configuration Release \
  --output ../Maguire.Spiders.MyCrawler/dist
```

> 独立高考包已提供现成脚本：`bash Maguire.Spiders.Gaokao/pack.sh`（产出 `Maguire.Spiders.Gaokao/dist/maguire.gaokao-1.1.1.spider`）。

### 第 4 步：安装、激活并验证内嵌文档

```bash
API="http://127.0.0.1:5080"
AUTH="Authorization: Bearer mg-dev-admin-key"

# 上传安装并直接激活（跨主机推荐流式上传）
curl -sS -X POST "$API/v1/packages/uploads?activate=true" \
  -H "$AUTH" \
  -F "file=@Maguire.Spiders.MyCrawler/dist/maguire.my-crawler-1.0.0.spider" | jq .

# 或本机物理路径安装（必须在 MAGUIRE_ALLOWED_ARTIFACT_ROOTS 白名单内且非软链）
curl -sS -X POST "$API/v1/spiders" \
  -H "$AUTH" -H "Content-Type: application/json" \
  -d '{"sourcePath":"/abs/path/maguire.my-crawler-1.0.0.spider","activate":true}' | jq .

# 验证包内文档清单与正文
curl -sS -H "$AUTH" "$API/v1/spiders/maguire.my-crawler/versions/1.0.0/docs" | jq .
curl -sS -H "$AUTH" "$API/v1/spiders/maguire.my-crawler/versions/1.0.0/docs/file?path=docs/README.md"
```

---

## 三、用 HTTP API (`5080`) 完成发现、执行、排障与数据集核查

```bash
API="http://127.0.0.1:5080"
AUTH="Authorization: Bearer mg-dev-admin-key"

# 1. 能力与 Schema 自检（确认 schemaVersion=14，features 含 http-trace / datasets / cluster-rebalance / run-routing）
curl -sS -H "$AUTH" "$API/v1/capabilities" | jq .
curl -sS -H "$AUTH" "$API/v1/spiders" | jq .
curl -sS -H "$AUTH" "$API/v1/spiders/global-pulse/operations" | jq .

# 1b. 集群分片均衡与运行中热切节点路由（Schema V14）
curl -sS -X POST "$API/v1/cluster/rebalance" -H "$AUTH" | jq .
# 运行中动态将尚未执行的 Ready/RetryWait 任务迁移到 cn-east 区域节点（或 PinnedWorkers / AutoBalanced）
curl -sS -X PATCH "$API/v1/runs/<runId>/routing" \
  -H "$AUTH" -H "Content-Type: application/json" \
  -d '{"strategy":"Zone","targetZones":["cn-east"]}' | jq .

# 2. 为可观测 60 秒演示设置平滑限流（global-pulse 推荐：并发 2、RPS 0.4）
curl -sS -X PATCH "$API/v1/resource-policies/spider/global-pulse" \
  -H "$AUTH" -H "Content-Type: application/json" \
  -d '{"maxConcurrency":2,"maxRequestsPerSecond":0.4}' | jq .

# 3. 发起 Run（不立即封口，接着追加任务并 seal=true）
RUN_ID=$(curl -sS -X POST "$API/v1/runs" \
  -H "$AUTH" -H "Content-Type: application/json" \
  -d '{"spiderId":"global-pulse","isInputSealed":false}' | jq -r '.runId')

curl -sS -X POST "$API/v1/runs/$RUN_ID/tasks" \
  -H "$AUTH" -H "Content-Type: application/json" \
  -d '{"seal":true,"tasks":[{"operation":"pulse.tour","input":{"forecastDays":3,"stepDelayMs":3200,"apiBaseUrl":"http://127.0.0.1:18089/weather"}}]}' | jq .

# 4. 监控进度 / 控制（暂停、恢复、取消）
curl -sS -H "$AUTH" "$API/v1/runs/$RUN_ID/progress" | jq .
curl -sS -X POST "$API/v1/runs/$RUN_ID/pause" -H "$AUTH" -H "Content-Type: application/json" -d '{"mode":"Drain"}' | jq .
curl -sS -X POST "$API/v1/runs/$RUN_ID/resume" -H "$AUTH" -H "Content-Type: application/json" -d '{}' | jq .
curl -sS -X POST "$API/v1/runs/$RUN_ID/cancel" -H "$AUTH" -H "Content-Type: application/json" -d '{}' | jq .

# 5. 排查抓包失败（180 天全量 runtime.http_exchange）
curl -sS -H "$AUTH" "$API/v1/runs/$RUN_ID/requests?statusClass=4xx&limit=20" | jq .
curl -sS -H "$AUTH" "$API/v1/runs/$RUN_ID/requests?statusClass=5xx&limit=20" | jq .
curl -sS -H "$AUTH" "$API/v1/requests/<exchangeId>" | jq .

# 6. 查看当前失败并重放单条死信任务
curl -sS -H "$AUTH" "$API/v1/failures?mode=current&runId=$RUN_ID" | jq .
curl -sS -X POST "$API/v1/tasks/<taskId>/replay" \
  -H "$AUTH" -H "Content-Type: application/json" \
  -d '{"reason":"upstream recovered"}' | jq .

# 7. 查看物理数据集表（datasets.tbl_*）、记录与实时数据字典
curl -sS -H "$AUTH" "$API/v1/datasets" | jq .
curl -sS -H "$AUTH" "$API/v1/datasets/<schemaId>/records?latestOnly=true&limit=20" | jq .
curl -sS -H "$AUTH" "$API/v1/datasets/dictionary?format=markdown"
```

---

## 四、分布式多机生产部署命令模板

> **核心原则（务必写清、不要部署多余组件）**：
> - **远端采集 Worker 服务器 × N 台**：**只需要部署 `Maguire.Framework`（即单进程 `Maguire.Host --role Worker`）**，**不需要部署 `Maguire.Platform` 的后端或前端**！通过 `--coordinator-grpc` 连接主节点即可横向扩容，天然支持不同机房与独立代理出口。
> - **控制调度主节点（Coordinator，1 台或双活）**：运行 `Maguire.Host --role Coordinator`（或 `--role All` 兼任 Worker），连接 PostgreSQL（默认权威状态库、业务数据集库 `datasets.tbl_*`、180 天 `runtime.http_exchange`、配额锁；超高并发场景可选 Redis/Garnet 互斥替代）。
> - **管理平台与开放网关（`Maguire.Platform`）**：全网**只需在管理区集中部署 1 套**（后端 `XiHan.BasicApp.Host` + 前端 Vue 3），在「集群节点 → 多运行域接入」中纳管 1 个或多个 Maguire 集群。

### 1. 主节点命令（`Coordinator`，可按需改 `--role All` 兼任执行）

```bash
export MAGUIRE_API_KEYS="<admin-key>=default:admin:spiders:read,spiders:write,runs:read,runs:write,results:read,results:write,cluster:read,cluster:write,policies:read,policies:write,resources:read,plans:read,plans:write,subscriptions:read,subscriptions:write,assets:read,secrets:write,metrics:read;<worker-token>=default:worker:worker-bj-01,worker:worker-sh-01,cluster:write"
export MAGUIRE_SECRET_MASTER_KEY="<32-byte-base64-secret>"

dotnet Maguire.Host.dll serve \
  --role Coordinator \
  --storage postgres \
  --connection "Host=<pg-host>;Port=5432;Database=maguire_runtime;Username=<user>;Password=<pwd>" \
  --partitions 8 \
  --packages-root /srv/maguire/packages \
  --host 0.0.0.0 --port 5080 --grpc-port 5081 \
  --print-ready-json
```

> 超高并发下如需独立配额锁权威，可追加 `--redis "<redis-host>:6379"`（与 PostgreSQL 配额锁**二选一互斥**，保持单权威）。

### 2. 远端纯采集节点命令（`Worker`，无需部署 `Maguire.Platform`）

```bash
# 按需同步或挂载只读共享的 /srv/maguire/packages 目录，确保 .spider 包一致
dotnet Maguire.Host.dll serve \
  --role Worker \
  --worker-id worker-bj-01 \
  --concurrency 16 \
  --packages-root /srv/maguire/packages \
  --coordinator-grpc http://<coordinator-ip>:5081 \
  --coordinator-token "<worker-token>" \
  --print-ready-json
```

---

## 五、AI Agent 常见踩坑红线清单

| 红线 / 现象 | 原因 | 标准修复方法 |
| --- | --- | --- |
| 请求公网 URL 报 SSRF / `198.18.x.x` 被拒 | 本机开启了 Clash / Surge Fake-IP TUN 代理，将域名解析到 RFC 2544 网段 | 本地调试运行 `python3 Maguire.Platform/samples/demo-relay.py` + `--allow-loopback 127.0.0.1:18089` 并传入 `apiBaseUrl`；生产节点禁用 Fake-IP TUN |
| `dotnet build` 报目标框架或语言版本不匹配 | 环境未切换到 **.NET 11 SDK** | 先检查 `dotnet --version` 与 `DOTNET_ROOT`，必须使用 `net11.0` / `C# 15.0` |
| `docs/` 中图片无法展示或打包校验失败 | 放入了 `.svg`、超过 10 MiB 的图片或符号链接 | 将图转为 `.png` / `.jpg` / `.webp`，取消软链 |
| Run 全部子任务完成但状态永远停在 `Running` | 创建 Run 时未封口输入流 | `POST /v1/runs` 传 `"isInputSealed": true`，或最后一次 `POST /v1/runs/{id}/tasks` 传 `"seal": true` |
| 空载时担心轮询打满 CPU 或盲目修改睡眠循环 | 未理解自适应退避机制 | 已内置退避（Worker `15ms → 500ms`、Coordinator `50ms → 1000ms`）+ `RunCompletionNotifier` 0ms 即时唤醒，**不要**额外加固定 `Task.Delay` 轮询 |
| PostgreSQL 模式启动即崩溃 | 缺少 32 字节 Base64 `MAGUIRE_SECRET_MASTER_KEY` | 使用 `openssl rand -base64 32` 生成并持久化保存（切勿每次重启更换，否则密文无法解密） |
| `PATCH /v1/resource-policies/{scope}/{id}` 字段报错 | 误传嵌套对象或漏传必填字段 | 顶层必须是 `maxConcurrency`（int 必填），可选 `maxRequestsPerSecond`、`maxBufferedBytes`、`expectedRevision` |
| 本地路径安装 `.spider` 返回 `400` | 路径是软链，或不在 `MAGUIRE_ALLOWED_ARTIFACT_ROOTS` 内 | 改传物理绝对路径并配置白名单，或改用 `POST /v1/packages/uploads` 流式上传 |
| `datasets.tbl_*` 缺少中文表头 / 字典翻译 | 忘记在 `schemas/datasets.json` 中声明或未同步复制进 `.spider` | 在 `.csproj` 配置 `CopyToOutputDirectory="PreserveNewest"` 并在 `spider.json` 填写 `"datasetSchema": "schemas/datasets.json"` |
