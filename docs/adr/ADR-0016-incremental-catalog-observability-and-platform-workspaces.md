# ADR-0016: Incremental Transformation — Run/Plan/Failure/Asset Catalogs, Resource & Worker-Run Activity Observability, Streaming Package Upload, Process/Hardware Samplers, and Platform Workspaces & Open Data API

- **Status**: Accepted
- **Date**: 2026-12-19
- **Scope**: `Maguire.Framework` (`F01`–`F06`, `M01`–`M02`, `R01`, `R08`, Schema V11) & `Maguire.Platform` (`Shared`, `P01`–`P14`)
- **References**: `AGENTS.md`; `docs/architecture/TECHNICAL-SPEC.md`; `docs/design/09-OPERATION-API.md`; `docs/design/11-OBSERVABILITY.md`; `docs/adr/ADR-0006`..`ADR-0015`; `docs/evidence/first-principles-SKILL.md`; `change_doc/Maguire.Framework-改动清单.md`; `change_doc/Maguire.Platform-改动清单.md`

## Context & Conditional Trigger Verifications

Following the physical split of `Maguire.Framework` (`48e465f`, 30 `.csproj`, Schema V10) and `Maguire.Platform` (`15ad66c`, 6 `.csproj` + `web/`), an architectural audit of platform operational capabilities identified incremental read-catalog, observability, package-upload, and customer-facing open-data gaps. Per the 12 transformation principles, every conditional trigger and code-vs-design discrepancy was verified against actual source code prior to implementation:

1. **`R01` (External `IResultSink` Consistency) — Verified No Production External Sink**:
   - Full-repository scan (`HostWiring.cs:568`, `ExecutionEngine.cs`, `ResultPipeline.cs`) confirms zero production external `IResultSink` implementations are registered in `Maguire.Host` (only `NoopResultSink` in samples/dev-host and unit test mocks). `Maguire.Platform` consumes business outputs via transactional `events.outbox` -> HMAC-signed Webhook -> atomic `platform.webhook_inbox` and `GET /v1/runs/{id}/results`.
   - **Decision**: Per `R01` ("不使用关键外写时不改"), keep `ExecutionEngine` and `ResultPipeline` commit order and byte budgets untouched, and add regression fault/integration coverage proving lost-lease fenced commits emit zero external outbox deliveries while lost-receipt committed events re-deliver idempotently.

2. **`F05` (Run Asset Reference Catalog & Re-Authenticated Stream Read) — Trigger Condition Met**:
   - `GET /v1/runs/{id}/results` reads `runtime.result` only, whereas `assets.reference` and `assets.object` have no Run-scoped query or re-authenticated streaming read endpoint (`IAssetCatalogStore` only exposes `GetReferencesByTaskAsync`).
   - **Decision**: Add cursor-paginated `GET /v1/runs/{id}/assets` and re-authenticated streaming `GET /v1/runs/{id}/assets/{referenceId}/content` without exposing `object_key`, disk paths, or signed `source_uri` query strings, while keeping `GET /v1/runs/{id}/results`, `ResultPipeline`, and `IObjectStore` implementations unchanged.

3. **`M02` (`Hardware.Info 101.1.1.1` Host-Level Optional Sampler)**:
   - Verified `Hardware.Info` `101.1.1.1` on NuGet (`net11.0` compatible, non-floating, non-prerelease).
   - **Decision**: Reference `Hardware.Info` `101.1.1.1` exclusively in `host/Maguire.Host/Maguire.Host.csproj` (explicitly adding `"Hardware.Info"` to `SolutionArchitectureTests` forbidden assembly prefixes for `Maguire.Abstractions` and `Maguire.Sdk`). Keep disabled by default (`Observability:HardwareSamplingEnabled = false`), sampling only CPU and Memory every `60s` without calling `RefreshAll()`.

4. **Code-vs-Design Discrepancies Discovered & Resolved**:
   - **SQLite Cluster Coordinator Gap**: `SqliteDatabaseMigrator.cs` defines `cluster_worker` and `cluster_partition` and `SqliteOpenControlStore.ListWorkersAsync` queries `cluster_worker`, yet `HostWiring.cs:336` wired `InMemoryClusterCoordinator` in SQLite mode, leaving `GET /v1/workers` empty on SQLite hosts. Resolved by adding `SqliteClusterCoordinator` in `Maguire.Persistence.Sqlite` (preserving strictly 30 `.csproj` files) so both PostgreSQL and SQLite verify all `F03`/`F04`/`M01` read paths identically.
   - **Ignored Plugin Unload Diagnostics**: `AuthoritativePluginRegistry.ReconcileCoreAsync` (`L294`) previously discarded `_ = await _loader.UnloadAsync(...)`. Resolved by capturing `PluginUnloadResult` / sanitized `PluginUnloadDiagnostic` into per-worker plugin load state reported via `F04`.
   - **Ecommerce Defaults in Generic Platform**: `RunAndPlanManagementService` (`L43`) and `SqlSugarPlatformDbContext` (`L169, L373, L420`) unconditionally defaulted `solutionId = "ecommerce"` / `catalog.crawl` and initialized `ecommerce.*` tables. Resolved by removing ecommerce defaults in `P04` and gating `ecommerce` schema/table initialization, routes, menu, webhook projection, and price-drop rules behind unified `Solutions:Ecommerce:Enabled` (`P14`, default `false` for new generic deployments while preserving existing tables, records, exports, and `Maguire.Platform.Solutions.Ecommerce`).

## Decision Summary

### 1. `Maguire.Framework` Incremental Capabilities (Schema V11, Strictly 30 `.csproj`)
- **Schema V11 Additive Migration (`PostgresDatabaseMigrator` & `SqliteDatabaseMigrator`)**:
  - `runtime.run`: add nullable `started_at`, `terminal_at`, `source_kind`, `plan_id` + `(tenant_id, created_at DESC, run_id DESC)` index. `started_at` records first entry into `Running` (never reset on pause/resume); `terminal_at` records entry into terminal state and is cleared to `NULL` if reopened by replay while retaining historical `runtime.run_event` rows; legacy rows remain `NULL`.
  - `runtime.plan_occurrence`: add nullable `fire_id` and `reason` so skipped (`OverlapActiveRun`, `MisfireSkipped`), coalesced, replaced, queued, fired, and failed trigger decisions record exactly one logical execution row per `(plan_id, scheduled_fire_utc)` with optional `run_id`.
  - `runtime.task_failure_event` (and `ix_assets_reference_run`): durable append-only failure facts distinguishing `AttemptFailed` vs `EnteredDead` with `coverageFromUtc`, ensuring replayed tasks disappear from `GET /v1/failures?mode=current` while remaining permanently queryable in `mode=history`.
  - `cluster.worker`: add `activity_json` and `telemetry_updated_at` fenced atomically by `(worker_id, incarnation, telemetry_seq)` so split `Api` / `Coordinator` / `Worker` OS processes report true remote worker activity, loaded plugin versions, unload diagnostics, and `M01`/`M02` samples.
- **New `/v1` Open Control Endpoints & `RemoteMaguireClient` SDK Methods** (advertised in `GET /v1/capabilities`):
  - `F01`: `GET /v1/runs` (scope-bound keyset cursor, O(1) batched page task summaries without N+1 `GetRunProgressAsync`), `GET /v1/runs/summary`, `GET /v1/failures` (`mode=current|history`).
  - `F02`: `GET /v1/plans`, `GET /v1/plans/{id}/executions`.
  - `F03`: `GET /v1/resources/snapshot` (read-only quota/stage/waiter snapshot without consuming permits or double-counting multi-scope requests) + active isolated session registry in `PlaywrightBrowserTransport` (registered strictly post-`CreateIsolatedSessionAsync`, idempotently removed across completion/cancel/timeout/dispose-exception).
  - `F04`: `GET /v1/workers/{id}/activity`, `GET /v1/runs/{id}/workers` (separating `leasedPending` vs `executing`, active browser sessions, active downloads, per-worker plugin load/unload diagnostics; bridged across gRPC and DB).
  - `F05`: `GET /v1/runs/{id}/assets`, `GET /v1/runs/{id}/assets/{referenceId}/content` (re-authenticated streaming read, zero storage-path or source-signature leak).
  - `F06`: `POST /v1/packages/uploads` (`spiders:write`, streaming `.spider` upload to isolated staging directory with upload/uncompressed byte caps, manifest/hash validation, `activate=false` default, deterministic temp cleanup).
  - `M01` / `M02`: Non-overlapping `30s` `Process` (`WorkingSet64`, monotonic CPU delta%, first sample `null`, optional GC delta without `GC.Collect`), `60s` `DriveInfo` on configured local staging volume, and default-off `60s` `Hardware.Info 101.1.1.1` CPU/Memory sampler; 2 missed ticks marked stale without blocking heartbeats or lease renewals.

### 2. `Maguire.Platform` Incremental Capabilities (Strictly 6 `.csproj` + `web/` with `pnpm`, `vue-router`, `highcharts`)
- **Shared Foundation**:
  - Frontend migrated to frozen `pnpm` (`pnpm-lock.yaml`), `vue-router`, and **Highcharts** (`MetricChart.vue` + `useMetricDrilldown.ts` supporting `line`, `column`, `bar`, `networkgraph`, `heatmap`, clean unmount disposal, keyboard/table drilldown parity, and `AbortController`/SSE teardown on runtime/tenant switch).
  - Backend `MaguireSdkRuntimeGateway` capability negotiation (`F01`–`F06` with legacy ID-lookup fallback), 5–10s `(runtimeId, callerScope, tenantId, filter)` short cache invalidated on mutations, and fixed 1-minute `MetricBucket` background sampler (worker-incarnation-aware counter deltas, `null` on missing samples).
- **Modules `P01`–`P14`**:
  - `P01` Dashboard (`GET /dashboard/overview`, `GET /dashboard/trends`), `P02` Logical Spider Directory (multi-spider package expansion, version-specific operations), `P03` Streaming Package Upload (`POST /packages/upload`) & per-worker load matrix, `P04` Generic Runs (zero ecommerce defaults, dynamic form/JSON editor, external run discovery, batch append/seal, secret-scrubbed rerun), `P05` Plans (`GET /plans`, `GET /plans/{id}/executions`, manual run-now preserving schedule cursor), `P06` Cross-Run Failures & Controlled Batch Replay (cancelled-run guard), `P07` Cluster/Partition `heatmap` & `networkgraph`, `P08` Quota Hierarchy & Drain Convergence (`current` vs `target` unclamped), `P09` Stage Activity (HTTP / Playwright active sessions vs slots / Downloads), `P10` Generic `schemaId` Results & `F05` Assets, `P11` Customer & Open Data API (`/api/data/v1/*`, `ApiClient`/`ApiApplication`/`ApiKey` one-time secret + prefix/hash/revocation, code-registered `ApiEndpoint` catalog, `ApiGrant`, `.NET` rate limiter + race-safe atomic SQL daily/monthly quota, `ApiCallLog`, customer-filtered OpenAPI + `Scalar.AspNetCore` `3.6.0`), `P12` Typed Time-Window Distinct-Entity Alert Engine & Incident Lifecycle, `P13` Multi-Runtime & System Settings, and `P14` `Solutions:Ecommerce:Enabled` unified feature toggle.
- **`R08` Status**: 72-hour soak test remains explicitly recorded as `NOT_RUN` (incremental F/P/R identifiers tracked independently of V7 baseline acceptance IDs).

## Consequences

- `Maguire.Framework.slnx` remains strictly 30 `.csproj` files; `Maguire.Platform.slnx` remains strictly 6 `.csproj` files with zero cross-repository `ProjectReference`s.
- All execution kernel semantics (task claim/commit, pause barrier, partition/lease fencing, DRR, quota grant algorithm, HTTP/Playwright execution, CronTriggerEngine, ALC loader, L1/L2/L3, CAS/ObjectStore, `ResultPipeline` byte budgets) and existing V10 data/APIs remain fully intact and rollback-safe.
