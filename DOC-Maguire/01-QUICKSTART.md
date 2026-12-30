# 01 — 5 分钟快速开始（Maguire.Host）

本文档带你从零启动 `Maguire.Host`（涵盖 **SQLite 开发模式** 与 **PostgreSQL 16 生产模式**），构建并安装三个真实示例 `.spider` 包（`weather-forecast`、`gold-quote`、`fx-rates`），然后触发第一次运行并查看结果。

---

## 一、环境准备

- **.NET 11 SDK**（`net11.0` / `C# 15.0`，仓库根目录强制 `TreatWarningsAsErrors=true` 与 `--locked-mode`）。
- **PostgreSQL 16**（仅 PG 模式需要，例如本地 `127.0.0.1:5432`）。
- **Python 3**（可选，若本机开启 Clash/Surge Fake-IP TUN 代理，需要用 `demo-relay.py` 本地回环中继跑通外网示例）。
- **`curl` / `jq`**（可选，便于调试 REST 接口）。

先检查框架仓库是否已编译通过：

```bash
cd Maguire.Framework
dotnet restore --locked-mode Maguire.Framework.slnx
dotnet build Maguire.Framework.slnx -c Release --no-restore
```

查看宿主版本与健康自检（`doctor`）：

```bash
dotnet run --project host/Maguire.Host/Maguire.Host.csproj -c Release --no-build -- --version
dotnet run --project host/Maguire.Host/Maguire.Host.csproj -c Release --no-build -- \
  doctor --storage sqlite --connection "Data Source=/tmp/maguire.db"
```

> `doctor` 会自动建库/迁移到 Schema `V13`，并输出 JSON 格式的 `targetFramework`、`languageVersion`、`dbConnected` 与 `schemaVersion`。

---

## 二、核心环境变量

| 环境变量 | 必填 | 格式 / 示例 | 说明 |
|---|---|---|---|
| `MAGUIRE_API_KEYS` | 是（否则所有 `/v1/*` 与 `/metrics` 返回 `401`） | `token=tenant[:admin][:scope1,scope2];...` | 分号分隔多个 API Key；第 2 段填 `admin` 或 `true` 授予平台管理员权限（绕过租户隔离与 Scope 检查）。示例：<br>`dev-key=default:true:spiders:write,runs:write,cluster:write,policies:write,metrics:read` |
| `MAGUIRE_SECRET_MASTER_KEY` | **PG 模式默认必填**（SQLite 开发可不填） | 32 字节 Base64（例如 `openssl rand -base64 32`） | AES-GCM 租户密钥库主密钥。当 `--storage postgres` 时，`RequirePersistentMasterKey` 默认为 `true`，未提供会**启动即失败**（防止重启后密文无法解密）。SQLite/开发联调如确需临时密钥，可传 `--allow-ephemeral-secret-key`。 |
| `MAGUIRE_STORAGE` | 否 | `sqlite` / `postgres`（默认 `sqlite`） | 与 `--storage` 等价 |
| `MAGUIRE_CONNECTION_STRING` | PG 模式必填 | 见下方两种模式 | 与 `--connection` 等价 |
| `MAGUIRE_PACKAGES_ROOT` | 否 | `/var/lib/maguire/packages` | `.spider` 安装与解压目录；同时在其父级自动创建 `assets/`（CAS）与 `segments/`（L3 分段） |
| `MAGUIRE_ALLOWED_ARTIFACT_ROOTS` | 否 | 分号分隔路径 | 限制 `POST /v1/spiders` 允许读取的本地 `sourcePath` 白名单根目录（支持安全防穿越与拒绝符号链接） |
| `MAGUIRE_ALLOW_INSECURE_LOOPBACK_WEBHOOKS` | 否 | `true` / `false`（默认 `false`） | 仅开发联调时放行回调到 `127.0.0.1` 的 Webhook |

生成一份合法的 32 字节 Base64 主密钥：

```bash
export MAGUIRE_SECRET_MASTER_KEY="$(openssl rand -base64 32)"
export MAGUIRE_API_KEYS="dev-admin-key=default:admin:spiders:write,spiders:read,spiders:invoke,runs:write,runs:read,plans:write,plans:read,policies:write,policies:read,resources:read,cluster:write,cluster:read,subscriptions:write,subscriptions:read,assets:read,secrets:write,metrics:read,dev:write"
```

---

## 三、启动 `Maguire.Host`

`Maguire.Host` 支持统一进程模式 `--role all`（开发与中小规模推荐），也支持拆分部署 `api` / `coordinator` / `worker`。

### 模式 A：SQLite 单机零依赖模式（最适合本地 5 分钟体验）

```bash
mkdir -p /tmp/maguire-dev/packages

dotnet run --project host/Maguire.Host/Maguire.Host.csproj -c Release --no-build -- \
  serve \
  --role all \
  --storage sqlite \
  --connection "Data Source=/tmp/maguire-dev/maguire.db;Mode=ReadWriteCreate;Cache=Shared" \
  --packages-root /tmp/maguire-dev/packages \
  --host 127.0.0.1 \
  --port 5080 \
  --grpc-port 5081 \
  --allow-loopback 127.0.0.1:18089 \
  --print-ready-json
```

> 说明：
> - CLI 默认 HTTP 端口是 `8080`，且默认不监听 gRPC；上面显式使用 `--port 5080 --grpc-port 5081`，便于与 `Maguire.Platform` 本地开发联调端口对齐。
> - `--allow-loopback 127.0.0.1:18089` 允许访问本地回环中继（见第五步）。若你的网络直连公网且无 Fake-IP 代理，可以省略该参数。

### 模式 B：PostgreSQL 16 模式（推荐预发与生产）

先准备好空库（例如 `maguire_runtime`），然后启动（`Maguire.Host` 启动时会自动执行幂等迁移至 Schema `V13`）：

```bash
# 可选：提前单独执行迁移验证
dotnet run --project host/Maguire.Host/Maguire.Host.csproj -c Release --no-build -- \
  migrate \
  --storage postgres \
  --connection "Host=127.0.0.1;Port=5432;Database=maguire_runtime;Username=postgres;Password=postgres"

# 启动统一宿主（必须已设置 MAGUIRE_SECRET_MASTER_KEY 与 MAGUIRE_API_KEYS）
dotnet run --project host/Maguire.Host/Maguire.Host.csproj -c Release --no-build -- \
  serve \
  --role all \
  --storage postgres \
  --connection "Host=127.0.0.1;Port=5432;Database=maguire_runtime;Username=postgres;Password=postgres" \
  --partitions 4 \
  --packages-root /tmp/maguire-pg/packages \
  --host 127.0.0.1 \
  --port 5080 \
  --grpc-port 5081 \
  --allow-loopback 127.0.0.1:18089 \
  --print-ready-json
```

验证启动成功（看到 `{"event":"ready",...}` 后另开终端执行）：

```bash
curl -sS http://127.0.0.1:5080/health/live
curl -sS http://127.0.0.1:5080/health/ready
curl -sS -H "Authorization: Bearer dev-admin-key" http://127.0.0.1:5080/v1/capabilities | jq .
```

---

## 四、构建并安装示例 `.spider` 包

真实示例工程位于 `Maguire.Platform/samples/` 下，包含三个开箱即用的爬虫包（`net11.0`，示例工程当前引用 `Maguire.Sdk 1.1.0`；框架最新 SDK 为 `1.1.1`，独立爬虫工程参见 `Maguire.Spiders.Gaokao/`）：

| 目录 | `packageId` | `spiderId` | 暴露 Operation | 上游数据源 |
|---|---|---|---|---|
| `Maguire.Spiders.Weather` | `maguire.samples.weather` | `weather-forecast` | `forecast.cities`、`forecast.city` | Open-Meteo（免 Key） |
| `Maguire.Spiders.GoldQuote` | `maguire.samples.gold-quote` | `gold-quote` | `gold.snapshot`、`gold.symbol` | 新浪财经（主）+ 东方财富（备） |
| `Maguire.Spiders.FxRates` | `maguire.samples.fx-rates` | `fx-rates` | `rates.latest`、`rates.pair` | Frankfurter / ECB（免 Key） |

> `Maguire.Platform/samples/dist/` 中已预置构建好的 `1.0.0` 与 `1.1.0` `.spider` 包，你也可以用 `maguire pack` 重新构建：

```bash
SAMPLES_DIR="$(cd ../Maguire.Platform/samples && pwd)"

# 重新打包（可选）
for proj in \
  "$SAMPLES_DIR/Maguire.Spiders.Weather/Maguire.Spiders.Weather.csproj" \
  "$SAMPLES_DIR/Maguire.Spiders.GoldQuote/Maguire.Spiders.GoldQuote.csproj" \
  "$SAMPLES_DIR/Maguire.Spiders.FxRates/Maguire.Spiders.FxRates.csproj"; do
  dotnet run --project host/Maguire.Host/Maguire.Host.csproj -c Release --no-build -- \
    pack --project "$proj" --configuration Release --output "$SAMPLES_DIR/dist"
done
```

通过控制面 REST API 安装并激活（`activate: true`）：

```bash
API="http://127.0.0.1:5080"
AUTH="Authorization: Bearer dev-admin-key"

for pkg in \
  "$SAMPLES_DIR/dist/maguire.samples.weather-1.1.0.spider" \
  "$SAMPLES_DIR/dist/maguire.samples.gold-quote-1.1.0.spider" \
  "$SAMPLES_DIR/dist/maguire.samples.fx-rates-1.1.0.spider"; do
  curl -sS -X POST "$API/v1/spiders" \
    -H "$AUTH" \
    -H "Content-Type: application/json" \
    -d "{\"sourcePath\":\"$pkg\",\"activate\":true}" | jq .
done
```

查看已注册的逻辑 Spider 与 Operation 契约：

```bash
curl -sS -H "$AUTH" "$API/v1/spiders" | jq .
curl -sS -H "$AUTH" "$API/v1/spiders/weather-forecast/operations" | jq .
```

> 也可以通过 CLI `install --api` 安装，或直接用 `POST /v1/packages/uploads?activate=true` 以流式上传 `.spider` 包（适用于跨主机上传）。

---

## 五、触发第一次运行并查看结果

### 可选：启动本地回环中继（如开启 Clash/Surge Fake-IP TUN 代理）

`Maguire.Transport.Http` 的 `EndpointSecurityPolicy` 默认严格拦截 `198.18.0.0/15`（RFC 2544 基准段，常被 Fake-IP TUN 代理用于 DNS 劫持）、内网与云元数据地址。若直接请求公网被拦截，先另开终端运行中继：

```bash
python3 ../Maguire.Platform/samples/demo-relay.py
# 输出：Maguire demo relay listening on http://127.0.0.1:18089
```

中继启动后，只需在调用参数里传入 `"apiBaseUrl": "http://127.0.0.1:18089/..."`（对应我们在启动 `Maguire.Host` 时加上的 `--allow-loopback 127.0.0.1:18089`）。

### 方式 1：直接同步/异步调用 Operation（最快验证）

```bash
# 天气：单城查询（若直连公网可省略 apiBaseUrl）
curl -sS -X POST "$API/v1/spiders/weather-forecast/operations/forecast.city/invoke" \
  -H "$AUTH" -H "Content-Type: application/json" \
  -d '{
    "input": {
      "city": "Beijing",
      "latitude": 39.9042,
      "longitude": 116.4074,
      "timeZone": "Asia/Shanghai",
      "forecastDays": 3,
      "apiBaseUrl": "http://127.0.0.1:18089/weather"
    }
  }' | jq .

# 黄金：最新基准价快照（AUTD / GC / XAU）
curl -sS -X POST "$API/v1/spiders/gold-quote/operations/gold.snapshot/invoke" \
  -H "$AUTH" -H "Content-Type: application/json" \
  -d '{"input": {"apiBaseUrl": "http://127.0.0.1:18089"}}' | jq .

# 汇率：USD/CNY
curl -sS -X POST "$API/v1/spiders/fx-rates/operations/rates.pair/invoke" \
  -H "$AUTH" -H "Content-Type: application/json" \
  -d '{
    "input": {
      "baseCurrency": "USD",
      "quoteCurrency": "CNY",
      "apiBaseUrl": "http://127.0.0.1:18089/fx"
    }
  }' | jq .
```

### 方式 2：创建 Run → 追加任务 → 查看进度 / 结果 / SSE 事件流

```bash
# 1. 创建运行（不立即封口以便追加任务）
RUN_ID=$(curl -sS -X POST "$API/v1/runs" \
  -H "$AUTH" -H "Content-Type: application/json" \
  -d '{"spiderId":"weather-forecast","isInputSealed":false}' | jq -r '.runId')
echo "RUN_ID=$RUN_ID"

# 2. 追加扇出批量任务 forecast.cities（会自动派生 8 个城市子任务）
curl -sS -X POST "$API/v1/runs/$RUN_ID/tasks" \
  -H "$AUTH" -H "Content-Type: application/json" \
  -d '{
    "seal": true,
    "tasks": [{
      "operation": "forecast.cities",
      "input": {
        "forecastDays": 3,
        "apiBaseUrl": "http://127.0.0.1:18089/weather"
      }
    }]
  }' | jq .

# 3. 查询进度、结构化结果、物理数据集与抓包追踪（Schema V13）
curl -sS -H "$AUTH" "$API/v1/runs/$RUN_ID/progress" | jq .
curl -sS -H "$AUTH" "$API/v1/runs/$RUN_ID/results" | jq .
curl -sS -H "$AUTH" "$API/v1/runs/$RUN_ID/requests" | jq .
curl -sS -H "$AUTH" "$API/v1/datasets" | jq .
curl -sS -H "$AUTH" "$API/v1/datasets/dictionary?format=markdown"

# 4. 实时订阅 SSE 事件流（支持 Last-Event-ID 断线续传）
curl -N -H "$AUTH" "$API/v1/runs/$RUN_ID/events"
```

---

## 六、下一步

- 了解内核架构与一致性保证：[02-ARCHITECTURE-AND-RUNTIME.md](./02-ARCHITECTURE-AND-RUNTIME.md)
- 从零编写自己的 `.spider` 爬虫包：[03-SPIDER-SDK-GUIDE.md](./03-SPIDER-SDK-GUIDE.md)
- 掌握全部 CLI 参数、API 路由与运维排查：[04-HOST-API-AND-OPS.md](./04-HOST-API-AND-OPS.md)
- 启动完整企业级可视化管控台：阅读 `Maguire.Platform/DOC-Maguire/01-QUICKSTART.md`
