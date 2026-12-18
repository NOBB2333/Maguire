# ADR-0009: Tier-2 Audit Remediation, Deterministic SDK Delivery & Atomic Platform Ingestion

- **Status**: Accepted
- **Date**: 2026-12-18
- **Work Packages**: Tier-2 Audit Remediation (`Q01`–`Q12`), `WP02`, `WP03`, `WP07`, `WP08`, `WP09`, `WP11`, `F01`–`F09`, `R01`–`R18`, `D08`–`D11`
- **References**: `TECHNICAL-SPEC.md` §1.1, §2.4, §5–§16; `docs/adr/ADR-0007-audit-remediation-and-platform-architecture.md`, `docs/adr/ADR-0008-wp11-maguire-platform-architecture-and-sqlsugar.md`; `docs/evidence/first-principles-SKILL.md`

## Context

An independent Tier-2 audit (`Q01`–`Q12`) against the WP00–WP11 implementation uncovered critical edge-case, determinism, transaction-atomicity, fencing, and authorization gaps across both `Maguire.Framework.slnx` and `platform/Maguire.Platform.slnx`:

1. **Delivery & Package Lock (`Q01`)**: `scripts/pack-sdk.sh` produced non-identical `.nupkg` bytes across directories with vs. without `.git` (SourceLink `<repository commit="..." />` and `AssemblyInformationalVersionAttribute` SHA suffix) and across macOS `/tmp` vs. `/private/tmp` symlinks (non-embedded CodeView PDB paths), causing cold-cache `--locked-mode` restores (`NU1403`) to fail.
2. **Framework State, Lease, Partition & Quota Invariants (`Q02`–`Q04`, `Q06`–`Q10`)**:
   - Open Control idempotency checked active plugin state and resolved current version before checking existing idempotency receipts (`Q02`).
   - `ReleaseOrFailAsync` permitted `LeaseLost` and `Succeeded` bypasses, expired lease recovery did not enforce `RetryPolicy.None` / `MaxAttempts`, and lease sweep trusted caller-supplied clocks (`Q03`, `Q06`).
   - Cross-shard fenced commit did not validate task-to-partition ownership or reject empty/failed parent transfer emission (`Q04`).
   - Scheduled plans and external task additions could bypass `Draining` and `IsInputSealed` boundaries, and plugin registry watermarks lacked a monotonic global sequence (`Q07`, `Q09`).
   - `ClusterResourceGovernor` published shared buckets before reserving the caller's first credit (`D08` race), and `StackExchangeRedisQuotaDatabase` Lua settlement treated cumulative counts as deltas (`Q09`, `Q10`).
   - `LogRedactor` retained synthetic password/SQL fragments in exception summaries (`Q08`).
3. **Platform Schema Isolation, Atomic Webhook Inbox & Authorization (`WP11`, `Q08`)**:
   - `AlertAndWebhookIngestionService` committed `platform_webhook_inbox` separately before `ecommerce_product_snapshot`, `ecommerce_price_history`, and `platform_alert_incident`, turning recoverable snapshot write failures into permanent silent data loss upon retry (`WP11`).
   - Missing `tenantId` fell back to `"tenant-a"`, conflicting `runId` bindings silently overwrote `tenantId`, and out-of-order older observations overwrote newer product snapshots (`WP11`).
   - `SqlSugarPlatformDbContext` mapped tables into `public` with `platform_*` / `ecommerce_*` prefixes rather than PostgreSQL `platform` and `ecommerce` schemas (`TECHNICAL-SPEC.md` §7.6 / line 765).
   - `GetPlanAsync` / `PatchPlanAsync` lacked `PlatformPlanRegistryRow` tenant ownership checks, `ReplayTaskAsync` / `GetTaskAttemptsAsync` bypassed authorization when `attempts` was empty, `LaunchRunAsync` / `SubmitTasksAsync` / `CreatePlanAsync` did not enforce `AuthorizedDataSource.AllowedDomains`, and UI launch templates carried plaintext `signingSecret` fields (`Q08`).

## Decision

### 1. Deterministic Cross-Directory & Cold-Cache SDK Delivery (`Q01`)

- Set `<IncludeSourceRevisionInInformationalVersion>false</IncludeSourceRevisionInInformationalVersion>`, `<EnableSourceControlManagerQueries>false</EnableSourceControlManagerQueries>`, `<EmbedUntrackedSources>false</EmbedUntrackedSources>`, and `<DebugType>embedded</DebugType>` across both root and `platform/` `Directory.Build.props` and `Directory.Build.targets`.
- Update `scripts/pack-sdk.sh` to resolve physical `pwd -P` `REPO_ROOT`, pass explicit `-p:PathMap`, `-p:DeterministicSourcePaths=true`, and SourceLink suppression flags to `dotnet build` and `dotnet pack`, and strip volatile `commit`/`branch`/empty `<repository ... />` tags from `.nuspec` before computing the `.psmdcp` hash.
- Add an explicit Cold `maguire.*` Cache & Cross-Directory (no-`.git`) Byte-Identical Pack Verification step to `scripts/verify-all.sh`, regenerate `platform/**/packages.lock.json`, and verify `cmp -s` byte identity across workspace, no-`.git`, and temporary-`.git` directories.

### 2. Framework Lifecycle, Fencing, Quota & Observability Hardening (`Q02`–`Q10`)

- Enforce receipt-first idempotency lookup before version resolution or `Active` drain checks on `/v1/*` (`Q02`).
- Reject `LeaseLost` / `Succeeded` bypasses on `ReleaseOrFailAsync`, enforce `RetryPolicy.None` / `MaxAttempts` on lease recovery, use authoritative DB/`TimeProvider` clocks for lease expiration, unify `SealInput` and `Draining` admission gates, and use transactional global sequence watermarks in plugin registry stores (`Q03`, `Q06`, `Q07`).
- Validate partition, owner/incarnation, run, and parent outcome inside `CommitBatchFencedAsync` so empty or failed parent outcomes never emit cross-shard transfers (`Q04`).
- Reserve caller's initial credit under the `ClusterResourceGovernor` cache lock before publishing shared buckets, align Redis Lua settlement (`completed_settled`, `unused_settled`, owner+incarnation fencing) and `InMemoryRedisQuotaDatabase` cumulative monotonic semantics, and strengthen `LogRedactor` (`Q08`–`Q10`).
- Tune `Maguire.Host` `HostWiring.cs` `OutboxDispatcherOptions` to `MaxAttempts = 6, BaseRetryDelay = 250ms` so signed Outbox webhook deliveries survive transient Platform restarts (`WP11`).

### 3. True PostgreSQL `platform` & `ecommerce` Schemas (`WP11`, `ADR-0008`)

- Configure `SqlSugarPlatformDbContext` `EntityNameService` for `PlatformDbProvider.PostgreSql` to map Platform tables to `platform.{users,roles,datasources,spider_artifacts,run_registry,plan_registry,alert_rules,alert_incidents,audit_logs,webhook_inbox}` and E-Commerce tables to `ecommerce.{product_snapshot,price_history}` (while preserving flat `platform_*` / `ecommerce_*` table names on SQLite).
- Execute `CREATE SCHEMA IF NOT EXISTS platform; CREATE SCHEMA IF NOT EXISTS ecommerce;` and query `information_schema.tables` before `Db.CodeFirst.InitTables(...)` so subsequent `Maguire.Platform.Api` restarts remain 100% idempotent against existing PostgreSQL schemas.

### 4. Single-Transaction Atomic Webhook Inbox & Monotonic Snapshots (`WP11`)

- Validate HMAC-SHA256 signature, resolve authoritative `tenantId` (deriving from `ManagedRunBinding` if omitted, rejecting missing `tenantId` with `PlatformValidationException`, and rejecting conflicting `tenantId` vs. `ManagedRunBinding.TenantId` with `PlatformForbiddenException` — never falling back to `"tenant-a"`), and validate required fields (`sku`) BEFORE opening the DB transaction.
- Add `SqlSugarPlatformDbContext.CreateTransactionalClient()` (`IsAutoCloseConnection = false`) and `IPlatformRepository.ExecuteWebhookTransactionAsync<T>` executing `BeginTranAsync()` -> tenant-scoped `InboxId = $"{tenantId}::{eventId}"` insert -> monotonic `EcommerceProductSnapshotRow` upsert (using PostgreSQL `TranLock(DbLockType.Wait)` `FOR UPDATE`, comparing microsecond-normalized `(CollectedAtUtc, LastEventId)`) -> `EcommercePriceHistoryRow` insert -> `PlatformAlertIncidentRow` inserts -> `CommitTranAsync()` (with full `RollbackTranAsync()` on any DB failure, or clean rollback on concurrent unique PK violation).
- Out-of-order older observations record historical `EcommercePriceHistoryRow` entries without overwriting the newer `EcommerceProductSnapshotRow` or firing false price-drop alerts.

### 5. Platform Authorization, DataSource Scope, Secret Protection & Standalone E2E (`Q08`, `WP11`)

- Add `PlatformPlanRegistryRow` (`platform.plan_registry` / `platform_plan_registry`) and enforce tenant ownership in `GetPlanAsync` and `PatchPlanAsync` (`404` if missing, `403` if cross-tenant).
- Require verifiable `RunId` ownership via `AuthorizeRunAccessAsync` in `GetTaskAttemptsAsync` and `ReplayTaskAsync` even when `attempts` is empty (`403`/`404`, never executing unauthenticated replay).
- Enforce `AuthorizedDataSource.AllowedDomains` on `LaunchRunAsync`, `SubmitTasksAsync`, and `CreatePlanAsync` (`403` on unauthorized `Uri` / `baseUri`).
- Add `AesGcmDataSourceSecretService` (`IDataSourceSecretService`) to encrypt registered DataSource credentials at rest and resolve `SecretRef` (`config:*` / `env:*`) server-side into Spider inputs at run/plan launch when omitted, removing plaintext secrets from `RunsAndPlansView.vue` and `AuthorizedDataSource` responses.
- Add `MAGUIRE_EXTERNAL_HOST_DLL` override in `PlatformLiveHostE2ETests` so `platform/` executes its full E2E suite standalone outside the Framework checkout.

## Consequences

- `Maguire.Framework.slnx` strictly remains 30 `.csproj` files and `platform/Maguire.Platform.slnx` strictly remains 6 `.csproj` files with zero cross-solution `ProjectReference`s.
- Cross-directory (`.git` vs. no-`.git`, `/tmp` vs. `/private/tmp`) `.nupkg` builds are 100% byte-identical and restore cleanly from cold `maguire.*` NuGet caches under `--locked-mode`.
- Both PostgreSQL 16 and SQLite enforce atomic Inbox + Snapshot + History + Alert transactions, monotonic out-of-order preservation, and tenant/domain/plan authorization, verified via DB-level fault injection (`CHECK` constraint on PG16, `BEFORE INSERT` trigger on SQLite) and live multi-process E2E tests.
