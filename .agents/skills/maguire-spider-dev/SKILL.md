---
name: maguire-spider-dev
description: 为 Maguire 开发、重构、打包、调试或补充配置 Schema、数据字典、内嵌文档的新 .spider 爬虫包时使用。覆盖 .NET 11 + Maguire.Sdk 约定、三件套必配清单（schemas/config.json、schemas/datasets.json、docs/ 禁 SVG）、pack/上传/激活/排空/卸载流程、本地回环 SSRF 放行与常见排错检查点。
---

# Maguire 爬虫包（.spider）开发规范

用于开发独立 `.spider` 业务爬虫包。打开 `Maguire.Framework` 独立仓库时可同时参考：
- SDK 编写指南：[DOC-Maguire/03-SPIDER-SDK-GUIDE.md](../../../DOC-Maguire/03-SPIDER-SDK-GUIDE.md)
- Host CLI 与 API 手册：[DOC-Maguire/04-HOST-API-AND-OPS.md](../../../DOC-Maguire/04-HOST-API-AND-OPS.md)
- 若同级检出了完整工作区，参考业务样板 `../Maguire.Spiders.Gaokao/` 与平台示例 `../Maguire.Platform/samples/`。

## 1. 工程定位与 `.NET 11` + `Maguire.Sdk` 约定

- **仓库边界原则**：业务爬虫工程（如 `Maguire.Spiders.Gaokao/`）必须放在 `Maguire.Framework/` 仓库之外的同级独立目录，禁止在框架仓库内新增业务爬虫工程；只通过 NuGet 引用 `Maguire.Sdk`（当前基线 **`1.2.0`**）。
- **单项目结构**：

```text
Maguire.Spiders.<Domain>/
├─ NuGet.Config                       # 指向本地 .nuget-local 或私有源 + nuget.org
├─ Maguire.Spiders.<Domain>.csproj    # 单项目，net11.0 + EnableDynamicLoading
├─ spider.json                        # 包清单（必须随输出目录复制）
├─ <Domain>Common.cs                  # 公共常量、签名/解析辅助、强类型 DTO
├─ <Domain>Spider.cs                  # [Spider] 实现类（可按业务拆多个文件）
├─ schemas/
│  ├─ config.json                     # 必配①：运行参数 JSON Schema 2020-12
│  └─ datasets.json                   # 必配②：数据集字段中文名、说明与 valueMap
├─ docs/                              # 必配③：包内嵌文档（Markdown + PNG/JPG/WebP）
│  ├─ README.md
│  ├─ 01-discovery.md
│  └─ images/
└─ pack.sh                            # 一键 Release 编译 + Maguire.Host pack
```

- **`.csproj` 标准模板**：

```xml
<Project Sdk="Microsoft.NET.Sdk">
  <PropertyGroup>
    <TargetFramework>net11.0</TargetFramework>
    <LangVersion>15.0</LangVersion>
    <Nullable>enable</Nullable>
    <ImplicitUsings>enable</ImplicitUsings>
    <Deterministic>true</Deterministic>
    <TreatWarningsAsErrors>true</TreatWarningsAsErrors>
    <EnableDynamicLoading>true</EnableDynamicLoading>
  </PropertyGroup>

  <ItemGroup>
    <PackageReference Include="Maguire.Sdk" Version="1.2.0" />
  </ItemGroup>

  <ItemGroup>
    <None Update="spider.json" CopyToOutputDirectory="PreserveNewest" />
    <None Include="schemas\**\*" CopyToOutputDirectory="PreserveNewest" Link="schemas\%(RecursiveDir)%(Filename)%(Extension)" />
    <None Include="docs\**\*" CopyToOutputDirectory="PreserveNewest" Link="docs\%(RecursiveDir)%(Filename)%(Extension)" />
  </ItemGroup>
</Project>
```

> `<EnableDynamicLoading>true</EnableDynamicLoading>` 会生成 `*.deps.json` 与 `*.runtimeconfig.json`，供 `CollectibleAlcPluginLoader` 正确解析程序集依赖与热卸载。

- **编码与注解约定**：
  - 全程使用**中文注释**：类、公共 DTO、方法补充 XML 文档注释；核心流程（签名推导、分页扇出、回退、去重键设计）补简要行内注释。
  - 继承 `Maguire.Sdk.Spider`（通常 `public sealed class`），类标注 `[Spider("逻辑ID", DisplayName = "中文显示名")]`（可选 `DisplayName` 经源生成器写入元数据，控制台自动主显中文、副显等宽 `spiderId`）。
  - **多跳队列扇出（严禁手动导 JSON 中转）**：依赖上游结果的采集（如高考「学校 → 分数 → 专业」）必须在父操作中边入库边调用 `context.EmitOperationAsync("scores.fetch", new { schoolId })` 直接将子任务扇出至 Frontier 队列，保持全异步、断点续传与单条失败重试。
  - **Post-Admission 签名时机铁律**：时效性签名/nonce 优先写在 `context.Http.SendAsync(target, builder => { /* 拿到限速许可后才执行 */ }, ct)` 回调内，避免在限速队列排队期间签名过期。
  - **HTTP 200 假成功 / 滑块判定**：不同站点返回结构各异，由各业务爬虫在解析层自行校验并决定是否抛错重试或丢弃。
  - 可调用入口标注 `[SpiderOperation("op.id", IsOpenApi = true, IsRetryable = true, Description = "...")]`；有副作用且非幂等的操作必须设 `IsRetryable = false`（框架会强制 `MaxAttempts = 1`）。
  - 输入/输出 DTO 使用 `public sealed record` 定义强类型契约；**禁止**在任务输入里塞 `HttpClient`、闭包、非序列化句柄或明文密钥。
  - 支持命令式 Operation 模型（`ValueTask<TOutput> MethodAsync(TInput input, SpiderContext context, CancellationToken ct)`）与声明式 `SeedAsync` + `[SpiderHandler("handler.id")]` 模型。
  - **无损落库与防重提示**：上游 JSON 字段较多或常变动时优先用 `EmitSerializedResultAsync` 原样保留全量字段；手动调用 `EmitResultAsync` 后框架检查 `context.HasEmittedResults` **不会重复写入返回值**，汇总记录需显式再调用一次 `EmitResultAsync`。
  - **敏感凭据与签名**：签名/解密写成普通 C# 方法，密钥通过 `context.ResolveSecretAsync(secretRef)` 从租户 AES-GCM 密钥库读取，禁止硬编码或使用 `env:`/路径引用。
  - **取消传播与资源释放**：捕获异常做主备回退时务必加 `when (ex is not OperationCanceledException)`；HTTP 响应始终用 `using SpiderResponse resp = ...`。

- **`SpiderContext` 常用能力**：

| 成员 | 用途 |
| --- | --- |
| `context.Http` | 受资源配额、SSRF 策略与 Session 隔离管控的客户端（`"http"` / `"playwright"` / `"downloader"`） |
| `context.EmitOperationAsync<TInput>(opId, input, businessKey, ...)` | 原子派生持久子任务（支持 `priority`、`dueAtUtc`、`dedupPolicy`、`retryPolicy`） |
| `context.EmitRequestAsync(request, businessKey)` | 原子派生声明式 `RequestSpec` 子 Handler 任务 |
| `context.EmitResultAsync<T>(result, businessKey, idempotencyKey)` | 发射结构化 JSON 结果到独立 Result Pipeline |
| `context.EmitAssetAsync(request, logicalName, expectedSha256)` | 流式下载远程大文件并按 SHA-256 去重写入 CAS 对象存储 |
| `context.EmitAssetContentAsync(bytes, contentType, fileName)` | 直接提交内存二进制附件到 CAS |
| `context.EmitEventAsync<TPayload>(eventType, payload)` | 发射同事务 Outbox 领域事件 |
| `context.SaveCheckpointAsync<TState>(cursorName, state, seq)` | 原子保存增量游标检查点 |
| `context.ResolveSecretAsync(secretRef)` | 动态读取租户 AES-GCM 密钥库凭证 |

- **`spider.json` 清单模板**：

```json
{
  "manifestVersion": 1,
  "packageId": "maguire.<domain>",
  "version": "1.0.0",
  "sdkVersion": "1.2.0",
  "runtime": "managed",
  "entryAssembly": "Maguire.Spiders.<Domain>.dll",
  "entryType": "Maguire.Sdk.Generated.GeneratedSpiderPackageRegistration_Maguire_Spiders_<Domain>",
  "spiders": [
    {
      "id": "<domain>-main",
      "displayName": "<中文显示名>",
      "operations": ["items.crawl", "items.page"]
    }
  ],
  "capabilities": ["http", "secrets"],
  "configurationSchema": "schemas/config.json",
  "datasetSchema": "schemas/datasets.json",
  "documentation": {
    "root": "docs",
    "entry": "docs/README.md"
  }
}
```

> `entryType` 由 `Maguire.Generators` 自动生成，规则固定为 `Maguire.Sdk.Generated.GeneratedSpiderPackageRegistration_<程序集名非字母数字替换为下划线>`。
> 若包内需要调用 **Node.js 24+ 补环境脚本**，必须将 `manifestVersion` 升为 **`2`**，声明 `"requiredCapabilities": ["js.node.v1"]` 与 `"jsBundles": [...]`，且严禁打包 `node_modules` 或在 C# 中直接 `Process.Start("node")`；若依赖真浏览器渲染，声明 `"requiredCapabilities": ["playwright.v1"]`。详情见 `maguire-anti-bot-and-js` 技能与 `DOC-Maguire/06-JS-SANDBOX-AND-NODE.md`。

## 2. 三件套必配清单

每个生产级 `.spider` 包必须同时交付以下三项，并在 `spider.json` 正确引用：

### ① `schemas/config.json`（运行参数契约）
- 遵循 **JSON Schema Draft 2020-12**（`"$schema": "https://json-schema.org/draft/2020-12/schema"`）。
- 每个属性提供中文 `title`、`description`、`default` 与 `examples`，自动驱动平台引导式发起表单与批量 JSONL 示例。
- 年份/省份/分页等范围参数留空时应在运行时回退到小规模安全默认值，防止误发全量请求。

### ② `schemas/datasets.json`（数据集字典与码值映射）
- 顶层结构：`"schemaVersion": 1`、`"packageId": "maguire.<domain>"`、`"datasets": { "<完整SchemaId>": { ... } }`。
- 每个数据集声明 `displayName`、`description` 及 `fields.<列名>` 下的 `label`（中文名）、`description`（业务说明）与 `valueMap`（枚举码值映射），自动同步 **PostgreSQL `COMMENT`**、前端数据表格与数据字典导出。
- 无法由实测证据 100% 证实的字段标注 `【待确认】`，禁止编造。

### ③ `docs/`（包内嵌技术文档）
- `docs/README.md` 为入口，附技术发现步骤、签名推导、限速建议、依赖顺序与物理表清单。
- 截图统一放 `docs/images/`，**允许扩展名白名单**（`SpiderPackageMetadataProvider.AllowedExtensions`）：`.md`、`.markdown`、`.txt`、`.png`、`.jpg`、`.jpeg`、`.webp`、`.gif`。
- **严格禁止 `.svg` 与 `.html`**，禁止路径穿越（`..`）、绝对路径与符号链接。

## 3. 编译打包、上传/注册、激活与验证流程

1. **Release 编译与打包**：

```bash
dotnet build ../Maguire.Spiders.<Domain>/Maguire.Spiders.<Domain>.csproj -c Release --nologo
dotnet host/Maguire.Host/bin/Release/net11.0/Maguire.Host.dll \
  pack --project ../Maguire.Spiders.<Domain>/Maguire.Spiders.<Domain>.csproj \
  --configuration Release --output ../Maguire.Spiders.<Domain>/dist
```

2. **本地无库快速自测（`dev` / `test`）**：

```bash
# 本地开启 Clash/Surge Fake-IP TUN（198.18.0.0/15）会被 SSRF 策略拦截；
# 开发期仅对回环中继精确放行：--allow-loopback 127.0.0.1:18089
dotnet host/Maguire.Host/bin/Release/net11.0/Maguire.Host.dll \
  test --package ../Maguire.Spiders.<Domain>/dist/maguire.<domain>-1.0.0.spider \
  --spider <spiderId> --operation <opId> \
  --allow-loopback 127.0.0.1:18089 \
  --input '{"apiBaseUrl":"http://127.0.0.1:18089/..."}'
```

> 生产服务器禁止开启 Fake-IP TUN 或关闭全局 SSRF 保护。

3. **注册、激活、验证与下线**：
   - 注册/上传：`POST /v1/spiders`（`{"sourcePath":"<真实物理路径>","activate":false}`）或 `POST /v1/packages/uploads?activate=false`。
   - 激活：`POST /v1/spiders/{id}/versions/{version}/activate`；发起一次性验证 Run 务必传 `"sealInput": true`。
   - 下线旧版：先 `drain`（允许在途派生自然收敛）再 `unload`（ALC 热卸载与 GC 回收校验）。

## 4. 常见排错检查点

- **JSON 反序列化类型不匹配**：排查数字/字符串混用、`null`/空串与非 UTF-8 响应（如 GB18030 使用 `Encoding.Latin1.GetString(bytes.Span)`）。
- **并发与限速策略**：动态 API 建议并发 `2~4`、QPS `3~5 req/s` + 指数退避重试；静态 CDN `4~8`。通过 `PATCH /v1/resource-policies/{scope}/{id}` 在线调整（Min-Cap 最严约束）。
- **查看 `runtime.http_exchange` 原始抓包**：`GET /v1/runs/{runId}/requests`、`GET /v1/tasks/{taskId}/requests`、`GET /v1/requests/{exchangeId}`。
- **ALC 卸载失败（`UnloadFailed`）**：禁止静态集合缓存 `Spider` 类型/委托，禁止私起 `new Thread()` 或无托管 `Task.Run`，JSON 序列化走 `SpiderJsonDefaults`。
- **安装报 `Symlink Source Path Rejected`**：改传真实物理路径或确认路径位于 `MAGUIRE_ALLOWED_ARTIFACT_ROOTS` 白名单内，或改用流式上传。
