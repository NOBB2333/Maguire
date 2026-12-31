# 03 — 爬虫包（.spider）编写实战指南

本文档基于 `Maguire.Platform/samples/` 下三个**真实可运行**的示例工程，完整演示如何用 `Maguire.Sdk` 编写、调试、打包、发布与排查 `.spider` 爬虫包：

- `Maguire.Spiders.Weather`（`weather-forecast@1.1.2`）：多城市扇出派生（`EmitOperationAsync`）+ Open-Meteo 天气查询
- `Maguire.Spiders.GoldQuote`（`gold-quote@1.1.2`）：主备双源回退（新浪财经 Latin1 防 GB18030 异常 + 东方财富 push2）
- `Maguire.Spiders.FxRates`（`fx-rates@1.1.2`）：批量快照与单货币对查询（Frankfurter / ECB）
- `Maguire.Spiders.GlobalPulse`（`global-pulse@1.0.1`）：1 分钟 24 城实时监控演示包（搭配 `Spider:global-pulse` `maxConcurrency=2, maxRequestsPerSecond=0.4` 实现平滑约 60 秒可观测执行）

---

## 一、工程结构与 `Directory.Build.props`

推荐将多个爬虫工程放在独立目录（与框架解耦，仅通过 NuGet 引用 `Maguire.Sdk`）：

```text
samples/
├─ Directory.Build.props              # 统一 net11.0 / C# 15 / EnableDynamicLoading
├─ NuGet.config                       # 指向本地 .nuget-local 或私有源 + nuget.org
├─ Maguire.Spiders.Weather/
│  ├─ Maguire.Spiders.Weather.csproj
│  ├─ WeatherForecastSpider.cs
│  ├─ spider.json                     # 包清单（必须随输出目录复制）
│  └─ schemas/
│     └─ config.json                  # 可选配置 JSON Schema
├─ Maguire.Spiders.GoldQuote/
└─ Maguire.Spiders.FxRates/
```

`Directory.Build.props`（真实源码）：

```xml
<Project>
  <PropertyGroup>
    <TargetFramework>net11.0</TargetFramework>
    <LangVersion>15.0</LangVersion>
    <Nullable>enable</Nullable>
    <ImplicitUsings>enable</ImplicitUsings>
    <Deterministic>true</Deterministic>
    <TreatWarningsAsErrors>true</TreatWarningsAsErrors>
    <EnableDynamicLoading>true</EnableDynamicLoading>
  </PropertyGroup>
</Project>
```

> **重要**：`<EnableDynamicLoading>true</EnableDynamicLoading>` 会自动生成 `*.deps.json` 与 `*.runtimeconfig.json`，供 `CollectibleAlcPluginLoader` 正确解析程序集依赖。

`Maguire.Spiders.Weather.csproj`（真实源码）：

```xml
<Project Sdk="Microsoft.NET.Sdk">
  <ItemGroup>
    <PackageReference Include="Maguire.Sdk" Version="1.1.1" />
  </ItemGroup>

  <ItemGroup>
    <None Update="spider.json" CopyToOutputDirectory="PreserveNewest" />
    <None Include="schemas\config.json" CopyToOutputDirectory="PreserveNewest" Link="schemas\config.json" />
  </ItemGroup>
</Project>
```

> **SDK 版本基线**：当前 `Maguire.Sdk` 版本为 **`1.1.1`**（目标框架 **`net11.0`**，自带 Roslyn 源生成器 `Maguire.Generators`）。下文三个内置示例工程（`Maguire.Platform/samples/`）的 `.csproj` 目前仍锁定 `1.1.0`，而新建的独立爬虫工程（如 `Maguire.Spiders.Gaokao/`）应直接引用 `Maguire.Sdk 1.1.1`。

> 使用 `maguire new spider <name>` 脚手架时，也可以直接生成引用本地 `Maguire.Abstractions.dll`、`Maguire.Sdk.dll`（`Private=false`）及 `<Analyzer Include=".../Maguire.Generators.dll" />` 的工程文件。

### `.spider` 内嵌文档与元数据规范（`schemas/` + `docs/`）

自 Schema `V13` 起，推荐每个 `.spider` 包在 `spider.json` 中声明以下三份元数据并随输出目录复制：

- **`schemas/config.json`**：运行参数表单 JSON Schema（2020-12），平台「运行记录」宽抽屉据此渲染引导式配置表单。
- **`schemas/datasets.json`**：字段中文名、说明与 `valueMap` 字典映射；启动/写入时自动同步 PostgreSQL **`COMMENT ON TABLE / COLUMN`**，并在平台「采集数据」页自动展示中文表头与枚举值翻译。
- **`docs/`**：包内说明文档（默认入口 `docs/README.md`），平台「爬虫管理」支持在线阅读与附图预览。
  - **允许扩展名**：`.md`、`.markdown`、`.txt`、`.png`、`.jpg`、`.jpeg`、`.webp`、`.gif`（单文件 ≤ 10 MiB）。
  - **禁止 `.svg` 文件**（与符号链接 / 越界相对路径），否则会被 `SpiderPackageMetadataProvider` 拒绝。

独立高考爬虫包位于仓库外同级目录 `Maguire.Spiders.Gaokao/`（当前 **`v1.1.1`**，`GaokaoSchoolDetailDto` 含 **140 个详情字段**、`GaokaoSchoolSummaryDto` 含 **46 个摘要字段**，`GaokaoSchoolScoreDto` 27 字段，`GaokaoMajorScoreDto` 22 字段，全量审计入库）。

### 独立爬虫工程组织与打包（以 `Maguire.Spiders.Gaokao/` 为例）

业务爬虫工程完全可以放在平台仓库之外独立维护（例如与 `Maguire.Framework/`、`Maguire.Platform/` 平级的 `Maguire.Spiders.Gaokao/`），通过最小化配置与运行时解耦：

1. **只依赖 `Maguire.Sdk` `1.1.1`**：在工程根目录放置 `NuGet.Config`，将本地包源（如 `../Maguire.Platform/backend/.nuget-local` 或团队私有 NuGet 源）加入还原源，`.csproj` 中仅引用 `<PackageReference Include="Maguire.Sdk" Version="1.1.1" />` 并开启 `<EnableDynamicLoading>true</EnableDynamicLoading>`。
2. **用 `schemas/config.json` 声明启动默认配置**：遵循 JSON Schema 2020-12，在 `spider.json` 中通过 `"configurationSchema": "schemas/config.json"` 指向该文件，并在 `.csproj` 中配置随输出目录复制（`CopyToOutputDirectory="PreserveNewest"`）。它定义了可在线传递的参数契约与默认值（例如 `years`、`provinceCodes`、`schoolIds`、`localTypeId`、`pageSize`、`maxPages`、`apiBaseUrl`、`userSignSecretRef`、`signKeySecretRef`）。
3. **支持每次运行在线传入 JSON 入参**：控制面在发起单次运行或创建定时计划时，可按 `schemas/config.json` 在线覆盖入参 JSON；留空字段自动回退到默认值或运行时安全逻辑，无需为不同参数重新编译打包。
4. **使用 `Maguire.Host.dll pack` 独立打包**（参考 `Maguire.Spiders.Gaokao/pack.sh`）：

```bash
dotnet build Maguire.Spiders.Gaokao/Maguire.Spiders.Gaokao.csproj -c Release --nologo
dotnet Maguire.Framework/host/Maguire.Host/bin/Release/net11.0/Maguire.Host.dll \
  pack --project Maguire.Spiders.Gaokao/Maguire.Spiders.Gaokao.csproj \
  --configuration Release --output Maguire.Spiders.Gaokao/dist
```

---

## 二、编写 Spider、DTO 与 `[SpiderOperation]`

每个爬虫类需要：
1. 继承 `Maguire.Sdk.Spider`（通常声明为 `public sealed class`）。
2. 标注 `[Spider("唯一逻辑ID")]`。
3. 在可调用方法上标注 `[SpiderOperation("op.id", IsOpenApi = true, IsRetryable = true, Description = "...")]`。

支持两种编程模型：
- **命令式 Operation 模型**（三个示例均采用）：`ValueTask<TOutput> MethodAsync(TInput input, SpiderContext context, CancellationToken ct)`，适合即时调用、扇出批处理与 B2B API 绑定。
- **声明式 Seed + Handler 模型**：重写 `Spider.SeedAsync(SpiderSeedContext, CancellationToken)` 吐出 `RequestSpec`，并用 `[SpiderHandler("handler.id")]` 处理响应，适合海量分页/链接发现。

### 输入 / 输出 DTO 设计规范

使用 `public sealed record` 定义清晰强类型 DTO，避免把 `HttpClient`、闭包、非序列化句柄放进任务输入：

```csharp
// 来自 WeatherForecastSpider.cs
public sealed record CityCoord(string City, double Latitude, double Longitude, string TimeZone = "auto");

public sealed record WeatherCitiesInput(
    int ForecastDays = 3,
    IReadOnlyList<CityCoord>? Cities = null,
    string? ApiBaseUrl = null);

public sealed record WeatherForecastDto(
    string City,
    double Latitude,
    double Longitude,
    string TimeZone,
    string ObservedAt,
    double TemperatureC,
    double HumidityPct,
    double WindSpeedKmh,
    int WeatherCode,
    string Condition,
    IReadOnlyList<DailyRangeDto> Forecast,
    string Source,
    DateTimeOffset CollectedAtUtc);
```

### 扇出子任务与原子提交（`weather-forecast`）

`forecast.cities` 演示了如何通过 `context.EmitOperationAsync` 原子派生子任务，并通过 `context.EmitResultAsync` 写入结构化结果：

```csharp
[SpiderOperation("forecast.cities", IsOpenApi = true, IsRetryable = true,
    Description = "Fans out weather forecast collection tasks for configured or default global cities.")]
public async ValueTask<WeatherBatchSummaryDto> CrawlCitiesAsync(
    WeatherCitiesInput input,
    SpiderContext context,
    CancellationToken ct)
{
    int days = input.ForecastDays is >= 1 and <= 7 ? input.ForecastDays : 3;
    IReadOnlyList<CityCoord> targets = input.Cities is { Count: > 0 } ? input.Cities : _defaultCities;

    string batchDate = DateTimeOffset.UtcNow.ToString("yyyyMMddHHmm", CultureInfo.InvariantCulture);
    foreach (CityCoord city in targets)
    {
        await context.EmitOperationAsync(
            "forecast.city",
            new WeatherCityInput(city.City, city.Latitude, city.Longitude, city.TimeZone, days, input.ApiBaseUrl),
            businessKey: $"weather:{city.City.ToLowerInvariant()}:{batchDate}",
            retryPolicy: new RetryPolicy(2, TimeSpan.FromMilliseconds(200), TimeSpan.FromSeconds(1)),
            cancellationToken: ct).ConfigureAwait(false);
    }

    WeatherBatchSummaryDto summary = new(batchDate, targets.Count, days, targets.Select(static c => c.City).ToArray());
    await context.EmitResultAsync(summary, businessKey: $"weather:batch:{batchDate}", cancellationToken: ct)
        .ConfigureAwait(false);
    return summary;
}
```

> **防重复提交提示**：如果方法内已调用过 `context.EmitResultAsync(...)`，生成的调度器会检查 `context.HasEmittedResults`，不会再把返回值重复写一次结果表；若未显式调用，则自动把返回值作为结果提交。

### `SpiderContext` 常用能力速查

| 成员 | 用途 |
|---|---|
| `context.Http` | 受资源配额、SSRF 安全策略与 Session 隔离管控的 HTTP/下载/浏览器客户端（`ISpiderClient`） |
| `context.EmitResultAsync<T>(result, businessKey, idempotencyKey)` | 发射结构化 JSON 结果到独立 Result Pipeline 分支 |
| `context.EmitOperationAsync<TInput>(opId, input, ...)` | 原子派生持久子 Operation 任务（支持 `businessKey`、`priority`、`dueAtUtc`、`dedupPolicy`、`retryPolicy`） |
| `context.EmitRequestAsync(request, businessKey)` | 原子派生声明式 `RequestSpec` 子 Handler 任务 |
| `context.EmitAssetAsync(request, logicalName, expectedSha256)` | 发起远程大文件下载并落入 CAS 对象存储 |
| `context.EmitAssetContentAsync(bytes, contentType, fileName)` | 直接提交内存中已有二进制附件到 CAS |
| `context.EmitEventAsync<TPayload>(eventType, payload)` | 发射随任务同事务提交的 Outbox 领域事件 |
| `context.SaveCheckpointAsync<TState>(cursorName, state, seq)` | 原子保存增量游标检查点 |
| `context.ResolveSecretAsync(secretRef)` | 运行时从租户 AES-GCM 密钥库读取凭证（**禁止** `env:` 或路径引用） |

---

## 三、传输方式选择：HTTP / Playwright / FileDownload

框架在 `RequestExecutor` 中按传输名称分发，全部自动受 `IResourceGovernor` 五阶段许可与 `EndpointSecurityPolicy` 保护：

### 1. 标准 HTTP（`context.Http.SendAsync` — 默认 `"http"`）

所有三个示例均采用此方式（必须使用 `using SpiderResponse` 及时归还连接与缓冲）：

```csharp
RequestTarget target = RequestTarget.ForSource(
    context.DefaultSourceId,
    url,
    context.Session.Id,
    context.DefaultAuthorizationScope);

using SpiderResponse resp = await context.Http.SendAsync(
    target,
    static builder => builder
        .WithMethod("GET")
        .WithHeader("Accept", "application/json")
        .WithHeader("Referer", "https://finance.sina.com.cn/"),
    ct).ConfigureAwait(false);

if (resp.StatusCode != 200)
{
    throw new HttpRequestException($"Upstream returned HTTP {resp.StatusCode}.");
}

// JSON 响应：
OpenMeteoPayload payload = await resp.ReadJsonAsync<OpenMeteoPayload>(ct).ConfigureAwait(false)
    ?? throw new InvalidOperationException("Payload was null.");

// 非 UTF-8 响应（如新浪财经 GB18030，用 Latin1 避免解码异常）：
ReadOnlyMemory<byte> bytes = await resp.ReadBytesAsync(cancellationToken: ct).ConfigureAwait(false);
string raw = Encoding.Latin1.GetString(bytes.Span);
```

### 2. Playwright 无头浏览器（`"playwright"` / `"browser"`）

`Maguire.Transport.Playwright`（`PlaywrightBrowserTransport`）内置浏览器池隔离、Egress 代理校验与 `ResourceStageKind.Browser` 槽位限制。适用于强 JS 渲染页面：
- 在 `spider.json` 的 `capabilities` 中声明 `"playwright"`（仅描述性声明，不授予权限）。
- 通过 `RequestBuilder` 指定对应传输通道（或在声明式 `RequestSpec` 中选择），并在宿主上确认浏览器环境已安装。
- 浏览器活跃会话数、崩溃重启次数会实时上报至 `/v1/resources/snapshot` 与 Platform「资源治理」页。

### 3. 大文件流式下载（`"downloader"` / `EmitAssetAsync`）

`Maguire.Transport.Downloader`（`MeteredMultipartDownloaderTransport`）受 `ResourceStageKind.FileTransfer` 许可及 `WorkerBufferedBytes` 限制，避免大响应打爆内存：
- **推荐做法**：调用 `context.EmitAssetAsync(request, logicalName, expectedSha256)` 交给 `AssetEngine` 异步流式下载、计算 SHA-256 并按 CAS 去重写入 `LocalObjectStore` / `S3ObjectStore`；如果已拿到字节内容，直接调用 `context.EmitAssetContentAsync(...)`。

---

## 四、错误处理、重试与多源容灾

1. **可重试 vs 不可重试**：
   - 在 `[SpiderOperation(..., IsRetryable = true)]` 中抛出的瞬态异常（如 `HttpRequestException`、超时、5xx）会按 `RetryPolicy` 进入 `RetryWait` 退避重试。
   - 若某操作具有外部副作用（不幂等），务必设为 `IsRetryable = false`——框架会强制把派生子任务的 `MaxAttempts` 降为 `1`。
   - 千万不要吞掉 `OperationCanceledException`：捕获异常做回退时务必加 `when (ex is not OperationCanceledException)`！
2. **主备双源回退示范（`GoldQuoteSpider.cs`）**：
   - 主源请求新浪财经失败或未凑齐 `AUTD`/`GC`/`XAU` 时，自动继续拉取东方财富 push2 接口补全；仅当所有上游都返回空结果时才抛出 `HttpRequestException` 触发任务级重试。
3. **签名与解密写法**：
   - 框架**不提供**强制 RequestPreparer/签名中间件。请直接把时间戳、HMAC、AES 等逻辑写成普通 C# 辅助方法，在 `context.Http.SendAsync` 构造时显式计算；密钥通过 `context.ResolveSecretAsync("my-api-key")` 动态读取，**严禁**硬编码在源码或 `Task` 输入 JSON 中。

---

## 五、清单 `spider.json` 与 `.spider` 包结构

`.spider` 本质上是一个经过路径安全与完整性校验的 **ZIP 归档**。以下是实测 `maguire.samples.weather-1.1.0.spider` 的内部条目：

```text
maguire.samples.weather-1.1.0.spider (ZIP)
├─ Maguire.Spiders.Weather.dll
├─ Maguire.Spiders.Weather.pdb
├─ Maguire.Spiders.Weather.deps.json
├─ Maguire.Spiders.Weather.runtimeconfig.json
├─ spider.json
└─ schemas/
   └─ config.json
```

`spider.json` 核心字段（来自 `SpiderPackageManifest.cs`）：

```json
{
  "manifestVersion": 1,
  "packageId": "maguire.samples.weather",
  "version": "1.1.0",
  "sdkVersion": "1.1.1",
  "runtime": "managed",
  "entryAssembly": "Maguire.Spiders.Weather.dll",
  "entryType": "Maguire.Sdk.Generated.GeneratedSpiderPackageRegistration_Maguire_Spiders_Weather",
  "spiders": [
    {
      "id": "weather-forecast",
      "operations": [
        "forecast.cities",
        "forecast.city"
      ]
    }
  ],
  "capabilities": ["http"],
  "configurationSchema": "schemas/config.json"
}
```

> **注意 `entryType` 命名规则**：由 `Maguire.Generators` 自动生成，格式固定为：  
> `Maguire.Sdk.Generated.GeneratedSpiderPackageRegistration_<程序集名将非字母数字替换为下划线>`。  
> 例如 `Maguire.Spiders.Weather` → `Maguire_Spiders_Weather`。

使用 CLI 打包与本地快速自测：

```bash
# 1. 本地内嵌 DevHost 一键编译并调用单个 Operation（无需启动数据库）
dotnet run --project host/Maguire.Host/Maguire.Host.csproj -c Release -- \
  dev --project ../Maguire.Platform/samples/Maguire.Spiders.Weather/Maguire.Spiders.Weather.csproj \
  --spider weather-forecast --operation forecast.city \
  --allow-loopback 127.0.0.1:18089 \
  --input '{"city":"Shanghai","latitude":31.2304,"longitude":121.4737,"apiBaseUrl":"http://127.0.0.1:18089/weather"}'

# 2. 正式打包为 .spider（自动校验 spider.json 并输出 SHA-256 contentHash）
dotnet run --project host/Maguire.Host/Maguire.Host.csproj -c Release -- \
  pack --project ../Maguire.Platform/samples/Maguire.Spiders.Weather/Maguire.Spiders.Weather.csproj \
  --configuration Release --output ../Maguire.Platform/samples/dist

# 3. 针对已打包的 .spider 归档执行沙箱测试
dotnet run --project host/Maguire.Host/Maguire.Host.csproj -c Release -- \
  test --package ../Maguire.Platform/samples/dist/maguire.samples.fx-rates-1.1.0.spider \
  --spider fx-rates --operation rates.pair \
  --allow-loopback 127.0.0.1:18089 \
  --input '{"baseCurrency":"USD","quoteCurrency":"CNY","apiBaseUrl":"http://127.0.0.1:18089/fx"}'
```

---

## 六、上传、预检、激活、排空、卸载全生命周期

| 阶段 | CLI / API | 行为与说明 |
|---|---|---|
| **安装 / 预检** | `POST /v1/spiders`（`{"sourcePath":"...","activate":false}`）或 `POST /v1/packages/uploads?activate=false` | 校验 ZIP 安全（防 Zip Slip / 符号链接）、`spider.json`、`entryType` 并计算 SHA-256 内容哈希；此时处于 `Loaded` 状态，不切流量 |
| **激活** | `POST /v1/spiders/{id}/versions/{version}/activate`（或 CLI `activate`） | 将指定版本设为该 Spider 的默认 `Active` 版本（幂等键支持 `Idempotency-Key`） |
| **热升级灰度** | 先安装 `1.1.0`（`activate: false`），确认健康后再激活 `1.1.0` | 原先跑在 `1.0.0` 上的 Run 继续绑定旧版本，新 Run 自动路由到 `1.1.0` |
| **排空** | `POST /v1/spiders/{id}/versions/{version}/drain`（或 CLI `drain`） | 进入 `Draining`：拒收新顶层 Run，但允许在途任务派生子任务自然收敛 |
| **卸载** | `POST /v1/spiders/{id}/versions/{version}/unload`（或 CLI `unload`） | 调用 `CollectibleAlcPluginLoader` 释放缓存与卸载 ALC，并通过多轮 GC 校验是否真正回收；失败则返回 `UnloadFailed` 与泄漏诊断 |

---

## 七、常见坑与避坑清单

1. **Clash / Surge 等 Fake-IP TUN 代理导致外网请求被 SSRF 拦截**：
   - **现象**：访问 `https://api.open-meteo.com` 等合法公网域名时报错，提示解析到的 IP 被安全策略拒绝。
   - **原因**：Fake-IP TUN 模式会把域名解析到 `198.18.0.0/15`（RFC 2544 基准测试网段），而 `EndpointSecurityPolicy` 默认严格拦截 `198.18.0.0/15`、内网 RFC1918、`127.0.0.0/8` 和云元数据 IP。
   - **开发期解法**：运行 `python3 Maguire.Platform/samples/demo-relay.py`（监听 `http://127.0.0.1:18089`），启动 `Maguire.Host`（或 `maguire dev` / `maguire test`）时**只针对该端口精确放行**：`--allow-loopback 127.0.0.1:18089`，并在请求输入中传入 `"apiBaseUrl": "http://127.0.0.1:18089/..."`。
   - **生产解法**：生产服务器禁止使用 Fake-IP TUN，或使用受控 HTTP 出口代理，绝不关闭全局 SSRF 保护。
2. **ALC 卸载失败（`UnloadFailed`）**：
   - 不要把 `Spider` 类型、`Type` 对象或回调委托缓存到静态字典/第三方单例事件中；不要在爬虫里自行 `new Thread()` 或无托管 `Task.Run`；JSON 序列化务必走 `SpiderJsonDefaults`。
3. **符号链接路径安装被拒**：
   - `ValidateInstallSourcePath` 会拒绝 `FileAttributes.ReparsePoint`（符号链接/软链）和不在 `AllowedArtifactRoots` 内的路径；请传真实物理路径。
4. **重复提交结果**：
   - `EmitResultAsync` 与方法返回值互斥防重；若你手动 `EmitResultAsync` 了两条逐行记录再 `return summary`，请知晓汇总 `summary` 不会自动再写一次——示例代码中均显式再次调用 `EmitResultAsync(summary, ...)` 来落盘汇总记录。
5. **在任务输入里传敏感 Key**：
   - 不要在 `input` JSON 或 `Plan` 中写上游 API Key；先通过 `PUT /v1/secrets/{secretRef}` 存入租户 AES-GCM 密钥库，再在爬虫代码中 `context.ResolveSecretAsync(secretRef)` 读取。
