# ADR-0007: Audit Remediation (Schema V7, Fail-Closed Auth, End-to-End Asset Commit, Split-Role Plugin Sync & Zero-Starvation Coordinator)

- **Status**: Accepted
- **Date**: 2026-12-18
- **Work Packages**: Audit Remediation Batch 1 & Batch 2 (`Q01`–`Q12`), `WP05`, `WP07`, `WP09`, `F01`, `F05`, `F06`, `R04`, `R07`, `R09`, `D09`, `D11`
- **References**: `TECHNICAL-SPEC.md` §5.1–5.3, §7.1–7.5, §8.1–8.4, §9.2, §12.4–12.6, §13.1–13.3, §16; `docs/design/03-EXECUTION-AND-STATE.md`, `06-PLUGIN-RUNTIME.md`, `09-OPERATION-API.md`, `11-OBSERVABILITY.md`; `docs/adr/ADR-0006-wp09b-open-control-api-grpc-and-schema-v6.md`

## Context

Following completion of WP00–WP10 (single-node subset), an independent deep audit (`Q01`–`Q12`) identified runtime wiring, security fail-closed, split-role plugin synchronization, asset delivery atomicity, coordinator starvation, and telemetry accuracy gaps that prevented several verified subsystems from functioning cohesively in multi-process `Maguire.Host` deployments:

1. gRPC `MaguireClusterControl` and `/v1/*` REST middleware had empty-key dev-open fallbacks when no API keys were configured (`Q08`).
2. `InlineAssetEffect` and `RemoteAssetEffect` were not staged/materialized end-to-end into `IObjectStore` + `assets.object` / `assets.reference` inside the authoritative task commit transaction (`Q05`).
3. Split-role `coordinator` + `worker` + `api` deployments needed incremental plugin registry synchronization (`MaxRevision`, `ActiveOrDrainingCount`), version-ready task claim filtering, and strict `PluginLifecycleState.Active` enforcement on new Invocations and Runs (`Q07`).
4. `MaguireWorkerHostedService` and `MaguireCoordinatorHostedService` needed full drain completion, partition lease fencing + Hierarchical DRR dispatch, scheduled plan business seed task creation (Schema V7), L3 cold block auto-expansion, post-commit `OnCompleted` + `ExecutionStage.Run` observation, `TryFinalizeRunAsync` fast `EXISTS` short-circuit, and zero-starvation barrier + keyset run scanning (`Q09`, `Q10`, `Q11`, `Q12`).

## Decision

### 1. Schema V7 (`PostgresDatabaseMigrator` & `SqliteDatabaseMigrator`, `CurrentSchemaVersion = 7`)

- Advance `CurrentSchemaVersion` from `6` to `7` cleanly in both PostgreSQL 16 and SQLite WAL migrators (reflected by `GET /v1/capabilities` and `maguire doctor`):
  - **`runtime.plan` / `runtime_plan`**: add `target_operation TEXT NULL`, `input_json BYTEA/BLOB NULL`, `source_id TEXT NOT NULL DEFAULT 'scheduled'`, `authorization_scope TEXT NOT NULL DEFAULT 'default'`, and `seal_input BOOLEAN/INTEGER NOT NULL DEFAULT TRUE/1` so `POST /v1/plans` schedules materialize an atomic root `TaskKind.Operation` task alongside `runtime.run` creation inside `TryFireOccurrenceAsync` (dynamically resolving the active `SpiderVersionId` from `runtime.plugin_version` when not explicitly pinned).
  - **`assets.reference` / `assets_reference`**: add `business_key TEXT NULL`, `file_name TEXT NULL`, `idempotency_key TEXT NULL` and unique index `ux_assets_reference_run_idem` on `(tenant_id, run_id, idempotency_key) WHERE run_id IS NOT NULL AND idempotency_key IS NOT NULL` for idempotent atomic asset-reference insertion inside parent task commit transactions.

### 2. Fail-Closed Security (`Q08`, `Q06`)

- Remove empty-key bypasses across both `UseMaguireOpenControlAuth` (`401 Unauthorized` ProblemDetails) and `MaguireClusterGrpcService.AuthenticateCaller` (`StatusCode.Unauthenticated`), ensuring fail-closed behavior in every role/mode.
- Keep `HttpTransportOptions.UseDefaultSystemProxy = false` by default and enforce `allowAutoRetry` in `ExecutionEngine` using `ISpiderPackageExecutor.IsOperationRetryable(...)` so `[SpiderOperation(IsRetryable = false)]` fails immediately after 1 attempt (`Q03`, `Q06`).

### 3. Pre-Commit Asset Staging & Atomic Catalog Commit (`Q05`)

- Introduce `IRuntimeAssetStager` (`StagedAssetCommitRecord`, `RemoteAssetStageRequest`) in `src/Maguire.Abstractions/Ports/` and `RuntimeAssetStager` in `src/Maguire.Assets/`.
- In `ExecutionEngine`:
  - Stage `InlineAssetEffect` bytes into tenant-isolated CAS storage (`tenants/<tenantId>/cas/sha256/<sha256LowerHex>`) with SHA-256 and byte-length verification BEFORE DB commit; throw `InvalidOperationException` (permanent task failure) if inline assets are emitted without a configured `IRuntimeAssetStager`.
  - Execute `TaskKind.AssetDownload` via `RuntimeAssetStager.DownloadAndStageRemoteAssetAsync` (`AssetEngine` range resume + `FlushToDisk` checkpointing + tenant CAS deduplication).
- Inside `PostgresFrontierStore.CommitBatchCoreAsync` and `SqliteFrontierStore.CommitSingleItemInTxAsync`:
  - Atomically upsert `assets.object` / `assets_object` and insert `assets.reference` / `assets_reference` in the exact same ACID transaction validating `lease_epoch` and `RunGeneration` (if rejected or rolled back, `0` references become visible and unreferenced CAS objects remain reclaimable).
  - Materialize `RemoteAssetEffect` entries into durable `TaskKind.AssetDownload` child tasks via `frontier.key_index`.

### 4. Split-Role Plugin Sync, Host Loop Unification & Telemetry (`Q07`, `Q09`, `Q10`, `Q11`, `Q12`)

- Add `IPluginRegistryStore.GetRegistryRevisionWatermarkAsync` and `AuthoritativePluginRegistry.ReconcileIfChangedAsync` so `MaguireWorkerHostedService` incrementally loads newly `Active`/`Draining` packages and unloads `Unloaded` ones without polling disk unchanged.
- Add `TaskClaimRequest.AvailablePluginVersions` filtering in PG/SQLite claim queries (workers with `0` loaded plugins return empty instead of poisoning tasks to `Dead`), and require `PluginLifecycleState.Active` (`409 Conflict` otherwise) on `POST .../invoke` and `POST /v1/runs`.
- Enforce graceful worker drain (`GetWorkerAsync`, `CompleteWorkerDrainAsync` transitioning `Draining -> Offline` + releasing partition leases), fenced partition acquisition/renewal (`IPartitionFencedFrontierStore`), `HierarchicalDrrScheduler` fair local dispatch, per-attempt lease-loss cancellation on rejected lease renewals, L3 cold block auto-expansion (`ListUnexpandedBlocksAsync` + `ExpandNextBatchAsync`), `EXISTS` short-circuit in `TryFinalizeRunAsync`, uncapped `ListPendingBarrierRunsAsync`, keyset `ListActiveRunsKeysetAsync`, terminal Run eviction from `InMemorySessionManager` and `ClusterResourceGovernor`, `ExecutionStage.Run` `OnStarted`/`OnCompleted` reporting, and `ExecutionStage.TaskAttempt` `OnCompleted` strictly AFTER DB commit under `ResourceStageKind.Storage` permit.

## Consequences

- `Maguire.Framework.slnx` strictly retains its 30 projects and production `ProjectReference` DAG.
- Both embedded single-host and 3-process split-role PostgreSQL 16 deployments support dynamic `.spider` install/activation, fail-closed REST/gRPC security, scheduled operation execution, L3 auto-expansion, verified asset commits, and zero-starvation pause barriers.
- Subsequent WP11 external Platform integration builds cleanly on Schema V7 `/v1/*` and gRPC contracts without altering kernel semantics.
