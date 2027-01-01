---
name: maguire-testing-and-release
description: 为 Maguire.Framework 执行全量测试（Contract/Unit/Fault/Integration 与 Kiri 真 Redis/PG16）、检查 CI 门禁、确定性打包 NuGet 或发布版本标签时使用。
---

# Maguire.Framework 测试、打包与发布门禁

## 1. 测试套件与执行方式（Microsoft.Testing.Platform）

必须从 `Maguire.Framework/` 根目录运行（以读取 `global.json` 中的 `"runner": "Microsoft.Testing.Platform"`）：

```bash
dotnet restore Maguire.Framework.slnx --locked-mode
dotnet build Maguire.Framework.slnx -c Release --no-restore -warnaserror
dotnet test --project tests/Maguire.Tests.Contract/Maguire.Tests.Contract.csproj -c Release --no-build
dotnet test --project tests/Maguire.Tests.Unit/Maguire.Tests.Unit.csproj -c Release --no-build
dotnet test --project tests/Maguire.Tests.Fault/Maguire.Tests.Fault.csproj -c Release --no-build -- --max-threads 4
```

**真基础设施集成测试（无需 Docker Desktop，可用 Kiri）**：

```bash
/Users/wong/.kiri/bin/docker run -d --rm --name maguire-test-redis -p 6379:6379 redis:7.4-alpine
MAGUIRE_TEST_REDIS=127.0.0.1:6379 dotnet test --project tests/Maguire.Tests.Integration/Maguire.Tests.Integration.csproj -c Release --no-build -- --filter-method "*Redis74_RealDocker*"
```

## 2. CI 与 Git 清洁红线

- 磁盘与 git 跟踪的 `.csproj` 数量必须**严格等于 31**（不含 `benchmarks/baselines/`）。
- 修改依赖后同步更新对应 `packages.lock.json`。
- 严禁提交真实密钥、`.spider` 临时产物（除非属于明确示例）、`node_modules` 或本地调试数据库。

## 3. 确定性 SDK 打包与版本号规则

```bash
./scripts/pack-sdk.sh Release ../Maguire.Platform/backend/.nuget-local
# 或全量 20 个可嵌入包：
./scripts/pack-sdk.sh Release artifacts/nuget --all
```

- **禁止原地覆写已发布到公共/共享源的同一 SemVer 版本号**（如已推送 `1.2.0` 后二进制变更必须递增至 `1.2.1`）。
- 未经用户明确指令，不得推送 Git 标签或发布至 NuGet.org。
