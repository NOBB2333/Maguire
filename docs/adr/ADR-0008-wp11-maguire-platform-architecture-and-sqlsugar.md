# ADR-0008: WP11 Independent `Maguire.Platform` Solution (`Maguire.Platform.slnx`), NuGet SDK Consumption & `SqlSugarCore` Schema Isolation

- **Status**: Accepted
- **Date**: 2026-12-18
- **Work Packages**: `WP11`, `F09`
- **References**: `TECHNICAL-SPEC.md` §1.1, §1.2 (`F09`), §2.4, §2.5, §3 line 205, §13.1, §13.2, §13.5, §16 (`WP11`); `docs/design/05-SPIDER-PACKAGE.md`, `09-OPERATION-API.md`, `10-IMPLEMENTATION-AND-ACCEPTANCE.md`; `docs/adr/ADR-0007-audit-remediation-and-platform-architecture.md`

## Context

`TECHNICAL-SPEC.md` §1.1, §2.4, §13.5, and §16 (`WP11`) establish strict product and compilation separation between **Maguire.Framework** and **Maguire.Platform**:

1. `Maguire.Framework.slnx` at repository root MUST remain strictly 30 C# projects with zero dependencies on Platform business domains or UI.
2. `Maguire.Platform.slnx` MUST contain strictly 6 C# projects (`Domain`, `Application`, `Infrastructure`, `Api`, `Solutions.Ecommerce`, `Tests`) plus the non-C# Vue 3 + TypeScript + `vxe-table` frontend (`platform/web/`).
3. Platform MUST consume Framework solely through the published `Maguire.Sdk` / `Maguire.Abstractions` NuGet packages and the `/v1/*` Open Control REST/SSE protocol — **zero cross-solution `ProjectReference`s** between `platform/` and Framework projects.
4. Platform business/management persistence uses `SqlSugarCore` (`5.1.4.222`) over PostgreSQL 16 in isolated **`platform` and `ecommerce` PostgreSQL schemas** (and flat `platform_*` / `ecommerce_*` tables on SQLite for lightweight local tests) without ever querying or mutating Framework internal `runtime.*`, `frontier.*`, `cluster.*`, `assets.*`, or `events.*` tables.

## Decision

### 1. Self-Contained `platform/` Solution Directory

Co-locate `platform/Maguire.Platform.slnx` inside `platform/` as a completely self-contained solution with its own independent toolchain & dependency lock files:

- `platform/Maguire.Platform.slnx` (strictly 6 C# projects):
  1. `src/Maguire.Platform.Domain/Maguire.Platform.Domain.csproj` (pure domain entities, RBAC roles/permissions, zero external or Framework dependencies)
  2. `src/Maguire.Platform.Application/Maguire.Platform.Application.csproj` (application services, ports, authorization checks, webhook ingestion; references `Domain` only)
  3. `src/Maguire.Platform.Infrastructure/Maguire.Platform.Infrastructure.csproj` (`SqlSugarCore`, `Npgsql`, `Microsoft.Data.Sqlite`, `Maguire.Sdk`, PBKDF2/HMAC auth, `MaguireSdkRuntimeGateway`; references `Domain`, `Application`)
  4. `src/Maguire.Platform.Api/Maguire.Platform.Api.csproj` (ASP.NET Core Minimal APIs `/api/platform/v1/*`, OpenAPI `/openapi/platform-v1.json`, Bearer RBAC middleware, static SPA hosting for `platform/web/dist`; references `Application`, `Infrastructure`, NEVER `Solutions.Ecommerce`)
  5. `solutions/Maguire.Platform.Solutions.Ecommerce/Maguire.Platform.Solutions.Ecommerce.csproj` (standalone Spider package project referencing ONLY `Maguire.Sdk` NuGet package, zero internal Platform/Framework `ProjectReference`s, packed via `Maguire.Host pack` into `.spider` archive and executed inside `Maguire.Host` ALC)
  6. `tests/Maguire.Platform.Tests/Maguire.Platform.Tests.csproj` (unit + live `Maguire.Host` + PostgreSQL 16 end-to-end tests via HTTP/process boundaries; zero Framework `ProjectReference`s)
- `platform/global.json`, `platform/Directory.Build.props`, `platform/Directory.Build.targets`, `platform/Directory.Packages.props`, `platform/NuGet.config`, and per-project `packages.lock.json` files (`net11.0`, C# `15.0`, `Nullable=enable`, `TreatWarningsAsErrors=true`, `RestorePackagesWithLockFile=true`).
- `platform/web/`: Vue 3 + TypeScript + Vite + `vxe-table` admin workspace (`npm run build` outputs to ignored `dist/`).

### 2. Local NuGet SDK Feed Without Cross-Solution `ProjectReference`

- Configure `PackageId`/`Version` (`1.0.0`) on `Maguire.Abstractions` and `Maguire.Sdk`, and pack `Maguire.Generators.dll` under `analyzers/dotnet/cs/` inside `Maguire.Sdk.1.0.0.nupkg` so `[Spider]` / `[SpiderOperation]` / `[SpiderHandler]` Roslyn source generation works seamlessly from the NuGet package.
- `scripts/pack-sdk.sh` deterministically builds and packs `Maguire.Abstractions.1.0.0.nupkg` and `Maguire.Sdk.1.0.0.nupkg` into `platform/.nuget-local/` (gitignored binary artifacts).
- `platform/NuGet.config` maps `Maguire.*` packages exclusively to `.nuget-local` via `<packageSourceMapping>` and all approved third-party packages (`SqlSugarCore 5.1.4.222`, `Npgsql 11.0.0`, `Microsoft.Data.Sqlite 11.0.1`, `Microsoft.AspNetCore.OpenApi 11.0.1`, `xunit.v3 4.0.4`, etc.) to `nuget.org`.

### 3. Strict Schema & Data Ownership Isolation

- `SqlSugarPlatformDbContext` uses `SqlSugarScope` (`CodeFirst.InitTables` + `ConfigureExternalServices.EntityNameService`) to manage strictly Platform-owned tables:
  - PostgreSQL 16 (`CREATE SCHEMA IF NOT EXISTS platform; CREATE SCHEMA IF NOT EXISTS ecommerce;`):
    - `platform` schema: `platform.users`, `platform.roles`, `platform.datasources`, `platform.spider_artifacts`, `platform.run_registry`, `platform.plan_registry`, `platform.alert_rules`, `platform.alert_incidents`, `platform.audit_logs`, `platform.webhook_inbox`
    - `ecommerce` schema: `ecommerce.product_snapshot`, `ecommerce.price_history`
  - SQLite (local unit tests): `platform_user`, `platform_role`, `platform_datasource`, `platform_spider_artifact`, `platform_run_registry`, `platform_plan_registry`, `platform_alert_rule`, `platform_alert_incident`, `platform_audit_log`, `platform_webhook_inbox`, `ecommerce_product_snapshot`, `ecommerce_price_history`
- Platform NEVER accesses Framework internal tables (`runtime.*`, `frontier.*`, `cluster.*`, `assets.*`, `events.*`). All runtime control flows through `/v1/*` Open Control endpoints via `RemoteMaguireClient` (`Maguire.Sdk`), and collected business records flow into Platform via HMAC-SHA256 signed `Maguire.Host` Outbox Webhook deliveries (`POST /api/platform/v1/webhooks/maguire`).
- Disconnecting or stopping `Maguire.Platform.Api` does not interrupt active Runs executing on `Maguire.Host`, and pending Outbox webhook deliveries are automatically reconciled once `Maguire.Platform.Api` restarts.

### 4. Remaining Specification Alignment Items & Two-Repository Split Status

Per `AGENTS.md`, `TECHNICAL-SPEC.md` is not unilaterally modified; the two structural items recorded at WP11 adoption stand as follows:

1. **独立 Git 仓库物理拆分 (`TECHNICAL-SPEC.md` §1.1, §13.5, §16) — Owner Decided (`Accepted`, see `ADR-0015`)**: The Owner has officially decided to split `Maguire.Framework` (30 `.csproj`) and `Maguire.Platform` (6 `.csproj`) into two independent physical Git repositories (`Maguire.Framework/` and `Maguire.Platform/`). Test discovery (`SolutionArchitectureTests`, `PlatformSolutionArchitectureTests`, `PlatformLiveHostE2ETests.LocateBinaries()`) and `scripts/pack-sdk.sh` are updated in `ADR-0015` so both co-located (`platform/`) and sibling split (`../Maguire.Platform`) layouts build, pack, and test seamlessly.
2. **Vben Admin 前端壳框架集成 (`TECHNICAL-SPEC.md` §3 line 205, `TECH-STACK-AUDIT.md` line 72) — `Owner Decision Pending`**: `platform/web/` implements Vue 3 + TypeScript + Vite + `vxe-table` + `vxe-pc-ui`, awaiting owner decision on whether to wrap with the full Vben Admin shell template or ratify the lightweight Vue 3 + `vxe-table` workspace.

## Consequences

- `SolutionArchitectureTests` enforces both invariants: strictly 30 `.csproj` files in `Maguire.Framework.slnx` and strictly 6 `.csproj` files in `platform/Maguire.Platform.slnx` with zero cross-solution `ProjectReference`s and locked `packages.lock.json` graphs.
- Both solutions are restored with `--locked-mode`, built in `Release` (`0 warnings, 0 errors`), and verified together in `./scripts/verify-all.sh`.
