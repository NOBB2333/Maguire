---
name: maguire-framework-dev
description: 修改 Maguire.Framework 核心源码、适配器、源生成器、Host 端点或架构门禁时使用。覆盖 31 工程分层与依赖边界、.NET 11 + warnaserror + packages.lock.json、MTP 测试执行、流式 HTTP/JS 防死锁契约、CollectibleAlcPluginLoader 多代卸载锁规则、IResourceGovernor 九维非累加配额与确定性 NuGet 打包。
---

# Maguire.Framework 核心开发规范

在 `Maguire.Framework/` 仓库内新增、重构或评审框架代码时遵循本规范。

## 1. 工程结构与硬性边界

- **严格 31 个 `.csproj`（CI 强制校验）**：不得随意新增/删除 `.csproj` 或把业务爬虫工程放进框架仓库。
- **目标框架**：`.NET 11`（`net11.0`）、`TreatWarningsAsErrors=true`、`packages.lock.json`（CI 使用 `dotnet restore --locked-mode`）。
- **核心分层**：
  - `src/Maguire.Abstractions`：纯契约与模型（`IRequestExecutor`、`IResourceGovernor`、`IJsSandbox`、`IAttemptStreamingHttpProbe` 等），禁止依赖适配器或 Host。
  - `src/Maguire.Sdk` / `src/Maguire.Generators`：面向业务 `.spider` 包的编译期零反射契约与 `[Spider(..., DisplayName = "...")]`、`[SpiderOperation]`、`[SpiderHandler]` 源生成器。
  - `src/Maguire.Runtime` / `Frontier` / `Scheduling` / `Cluster` / `Parsing` / `Assets` / `Delivery`：统一运行时核心。
  - `adapters/*`：可插拔实现（PG16、SQLite、Redis、RabbitMQ、Kafka、S3、Local、Downloader、Playwright、`Maguire.JsSandbox.Node`）。
  - `host/Maguire.Host`：对外统一 HTTP/SSE/gRPC/OpenAPI 宿主与 CLI 工具（`pack`、`test`、`migrate`、`doctor`）。

## 2. 必须守住的关键不变量（历史 P0/P1 教训）

1. **流式 HTTP 与 JS 沙箱防死锁（`IAttemptStreamingHttpProbe`）**
   - 任何 `IRequestExecutor` 包装器（如 `DevTracingRequestExecutor`）必须同时实现并转发 `IAttemptStreamingHttpProbe`。
   - `RequestExecutor.TrackedPermitStream` 中 `_permit` 与 `_activeStreamingByAttempt` 必须严格同步：读取异常/取消仅记录 `_recordedFailure`，**直到 `Dispose`/`DisposeAsync`（或正常 EOF）先通过 `Interlocked.Exchange` 释放 permit 后，才允许调用 `CompleteOnce` 递减活动计数**。
   - `SandboxBackedSpiderJsClient` 检测到 `hasActiveStreamingHttpPermit() == true` 时立即抛 `JsSandboxException(JsSandboxErrorKind.Unsupported)`（fail-closed，禁止影子借用计数）。
2. **Collectible ALC 多代卸载（`CollectibleAlcPluginLoader`）**
   - `_pendingUnloadWeakRefs` 必须是 `_lifecycleGate` 锁保护的 `Dictionary<PluginVersionKey, List<WeakReference>>`，严禁用单一 `WeakReference` 覆盖导致同 `VersionId` 重载时丢失泄漏追踪。
   - 所有 `_unloadDiagnostics[key]` 写入必须置于 `_lifecycleGate` 内，确保状态单调性。
   - 严禁在静态集合中缓存插件 CLR `Type`、委托或跨 ALC `JsonSerializerOptions`。
3. **九维非累加配额与 JS 槽位治理**
   - `ResourceScopeKind`：`Global` / `Tenant` / `Solution` / `Spider` / `Run` / `Source` / `Domain` / `Ip` / `Worker`；横向硬上限不可相加，按 **Min-Cap 最严约束** 生效。
   - `ResourceStageKind`：`Http` / `CpuParse` / `Storage` / `FileTransfer` / `Browser` / `JsSandbox`（`5`）。
   - 僵尸 Node 进程必须实现 `IDeferredReleaseJsLease`，**确认子进程退出后**才归还 `IResourcePermit`。
4. **SDK 二进制兼容与 `SpiderDisplayName`**
   - 公共构造函数/record 追加参数时保留旧重载或使用可选默认参数（如 `SpiderVersionDto.SpiderDisplayNames = null`、`LoadedSpiderMetadata.DisplayName = null`）。
   - `[Spider("id", DisplayName = "中文名")]` 由源生成器写入 `SpiderDefinition.Metadata["displayName"]`，不得破坏 `SpiderDefinition` 既有构造签名。
5. **安全默认 fail-closed**
   - `EndpointSecurityPolicy` 默认拦截内网、云元数据及 RFC 6890 保留地址（含代理 Fake-IP `198.18.0.0/15`）。
   - `ChromiumPlaywrightBrowserProvider.BuildChromiumLaunchOptions` 显式设置 `ChromiumSandbox = true`。
   - `AesGcmTenantSecretVault` 持久化模式缺主密钥必须启动期报错，禁止静默退回内存。
   - gRPC/HTTP 鉴权禁止空 Scope 绕过或未绑定 `worker:<id>` 的非管理员冒充 Worker。

## 3. 修改后的最小验证命令

```bash
cd Maguire.Framework
dotnet build Maguire.Framework.slnx -c Release --no-restore
dotnet test --project tests/Maguire.Tests.Contract/Maguire.Tests.Contract.csproj -c Release --no-build
dotnet test --project tests/Maguire.Tests.Unit/Maguire.Tests.Unit.csproj -c Release --no-build
dotnet test --project tests/Maguire.Tests.Fault/Maguire.Tests.Fault.csproj -c Release --no-build -- --max-threads 4
```

> 改了 `Maguire.Abstractions` / `Maguire.Generators` / `Maguire.Sdk` 后，使用 `./scripts/pack-sdk.sh Release ../Maguire.Platform/backend/.nuget-local` 确定性重打包本地 feed。
