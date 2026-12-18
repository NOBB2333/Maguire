# ADR-0011: Round-4 Worker Claim/Rebalance Incarnation Fencing, Compiled Operation Metadata & Schema V9

- **Status**: Accepted
- **Date**: 2026-12-18
- **Work Packages**: Round-4 Closure (`P0-1A`, `P0-1B`, `P0-2`, Platform `P1` Boundary & Verification Closure), Schema V9
- **References**: `TECHNICAL-SPEC.md` §5, §8, §11–§13; `docs/adr/ADR-0010-round3-incarnation-fencing-secret-vault-and-retry-authority.md`; `docs/evidence/first-principles-SKILL.md`

## Context

Round-3 independent Tier-2 review identified two remaining authoritative P0 correctness gaps in `Maguire.Framework.slnx`:

1. **`P0-1A` (Superseded Worker Incarnation Claim Rejection)**:
   - `PostgresFrontierStore.ClaimFencedAsync` verified `cluster.partition.owner_id` and `owner_epoch` in `VerifyPartitionOwnershipFenceAsync`, but dropped `request.Worker.Incarnation`. When `w1` restarted as incarnation `2` and acquired partition `0` at a new `owner_epoch`, a stale `w1` (`incarnation = 1`) passing the new `owner_epoch` could still claim a `RetryPolicy.None` (`MaxAttempts = 1`) task, let its lease expire to `Dead`, and exhaust the task's sole attempt.
   - Plain `ClaimAsync` / `ClaimCoreAsync` in `PostgresFrontierStore` and `SqliteFrontierStore` read only `state` from `cluster.worker` / `cluster_worker` without checking `incarnation == request.Worker.Incarnation`.
2. **`P0-1B` (Conditioned Rebalance Phases & Superseded Transfer Invalidation)**:
   - `RebalanceCoordinator` omitted `expectedEpoch` on intermediate transitions (`Active -> Draining`, `Draining -> Checkpointed`, `Active/Draining/Checkpointed -> Expired`, `Fenced -> Recovering`), and `PostgresClusterCoordinator.AdvanceRebalanceAsync` updated `cluster.partition` by `partition_id` alone when `expectedEpoch` was null. Each phase committed independently, allowing an in-flight stale `w1(inc=1) -> w2` rebalance to overwrite `w1(inc=2)`'s newly acquired active partition into `checkpointed` before rejecting at cutover. Cutover also fell back to `0` when target worker rows were absent, and `RegisterWorkerAsync` did not abort superseded `cluster.rebalance` rows.
3. **`P0-2` (Authoritative Cross-Version Operation Metadata at Trigger Firing)**:
   - `SpiderPackageManifest.Operations` only persisted operation names, while compiled `[SpiderOperation(IsOpenApi, IsRetryable)]` attributes lived in memory inside `CollectibleAlcPluginLoader`.
   - When an unpinned scheduled plan was created while `v1.0.0` (`IsRetryable = true`, `root_max_attempts = 3`) was active, and `v2.0.0` (`IsRetryable = false`) became the default `Active` version before the plan fired, `PostgresTriggerStore` and `SqliteTriggerStore` resolved `v2.0.0` without `operationMetadata` in `manifest_json` and fell back to `plan.root_max_attempts = 3`, allowing a leased task whose lease expired after a crash to be re-claimed a second time.

## Decision

### 1. Schema V9 (`PostgresDatabaseMigrator` & `SqliteDatabaseMigrator`, `CurrentSchemaVersion = 9`)

- Add `source_incarnation BIGINT NOT NULL DEFAULT 0`, `source_epoch BIGINT NOT NULL DEFAULT 0`, and `target_incarnation BIGINT NOT NULL DEFAULT 0` (`INTEGER NOT NULL DEFAULT 0` on SQLite) to `cluster.rebalance` / `cluster_rebalance`.
- Add `operations_metadata_json TEXT NULL` to `runtime.plugin_version` / `runtime_plugin_version`.
- Update `/v1/capabilities` `schemaVersion` from `8` to `9`.

### 2. Zero-Side-Effect Worker Incarnation Fencing on `ClaimAsync` and `ClaimFencedAsync` (`P0-1A`)

- Extend `PostgresFrontierStore.VerifyPartitionOwnershipFenceAsync` with `long? expectedOwnerIncarnation = null` and enforce canonical global lock order (`cluster.worker FOR SHARE` -> `cluster.partition FOR SHARE` -> `runtime.run FOR SHARE` -> `runtime.task FOR UPDATE`).
- `ClaimFencedAsync` rejects immediately if `request.Worker.WorkerId != expectedOwner`, passes `request.Worker.Incarnation` to `VerifyPartitionOwnershipFenceAsync`, verifies `cluster.worker` (`state == Active` and `incarnation == request.Worker.Incarnation`) and `cluster.partition.owner_incarnation == request.Worker.Incarnation`, and rolls back BEFORE calling `ClaimCoreAsync` on fence failure.
- Both `PostgresFrontierStore.ClaimCoreAsync` and `SqliteFrontierStore.ClaimAsync` check `(state == Active && incarnation == request.Worker.Incarnation)` against `cluster.worker` / `cluster_worker` before promoting `RetryWait` tasks, locking runs, claiming tasks, or advancing `tenant_fairness`.

### 3. Authoritative Rebalance Phase Fencing & Journal Recovery (`P0-1B`)

- Add `RebalancePhase.Aborted = 7` to `RebalanceStateMachine` and `SourceIncarnation`, `SourceEpoch`, `TargetIncarnation` to `RebalanceOperationRecord`.
- `PostgresClusterCoordinator.RegisterWorkerAsync` aborts any non-completed `cluster.rebalance` rows referencing older incarnations of `worker.WorkerId` inside the worker registration transaction.
- `RebalanceCoordinator` always passes `expectedEpoch` on every rebalance transition (`Active -> Draining`, `Draining -> Checkpointed`, `Checkpointed -> OwnerTransferred`, `OwnerTransferred -> Active`, and forced takeover phases).
- `PostgresClusterCoordinator.BeginRebalanceAsync` snapshots `source_incarnation`, `source_epoch`, and `target_incarnation`.
- `PostgresClusterCoordinator.AdvanceRebalanceAsync` executes under global lock order (`cluster.worker FOR SHARE` -> `cluster.partition FOR UPDATE` -> `cluster.rebalance FOR UPDATE`), rejects `Aborted` transfers, verifies `(owner_id, owner_incarnation, owner_epoch, status)` on every pre-cutover and post-cutover phase, verifies target worker `Active` state and incarnation at cutover without silently zeroing registered worker incarnations, and marks superseded transfers `Aborted` without mutating `cluster.partition`.
- `RebalanceCoordinator.RecoverPendingRebalancesAsync` cleanly records superseded `Aborted` journal entries without mutating newer partition ownership.

### 4. Persisted Compiled Operation Metadata & Fail-Closed Trigger Validation (`P0-2`)

- Add `SpiderOperationManifestEntry(string OperationId, bool IsOpenApi, bool IsRetryable, string? SpiderId = null)` and `SpiderPackageManifest.OperationMetadata`.
- Extract and verify compiled `OperationMetadata` in `CollectibleAlcPluginLoader.ExtractCompiledOperationMetadata` during `SpiderPackagePacker.PackDirectory` and `SpiderPackageInstaller.FinalizeStagedPackageAsync`, verify `manifest.OperationMetadata` against compiled `ISpiderPackageRegistration` on load, and backfill `operations_metadata_json` in `AuthoritativePluginRegistry` (`InstallAndLoadAsync`, `ActivateVersionAsync`, `ReconcileOnStartupAsync`, `ReconcileIfChangedAsync`) via `IPluginRegistryStore.UpdateOperationsMetadataAsync`.
- Inside `PostgresTriggerStore.TryFireOccurrenceAsync` and `SqliteTriggerStore.TryFireOccurrenceAsync`, lock/read the target `runtime.plugin_version` row (`FOR SHARE` on PG16) and fail closed (`SkippedUnverifiedMetadata`, `SkippedOperationNotFound`, `SkippedOperationNotOpenApi`) when verified metadata is absent, the operation is missing in the selected version, or `IsOpenApi == false`. Compute `effectiveRootMaxAttempts = !opMeta.IsRetryable ? 1 : Math.Max(1, plan.RootMaxAttempts)` and persist `1` to both `runtime.task.max_attempts` and `TaskSpec.RetryPolicy = RetryPolicy.None`.
- Support in-memory operation metadata lookup via `ISpiderPackageExecutor.TryGetOperationMetadata` and `RegisterInMemoryOperationMetadata` for non-packaged embedded tests.

### 5. Platform P1 Boundary Closure, Secret Decode Proof & Verification Hygiene (`R4-B`)

- **Strict RFC 3339 / ISO-8601 Timestamp Validation (`AlertAndWebhookIngestionService`)**: Replace permissive `DateTimeOffset.TryParse` on `collectedAtUtc` with strict RFC 3339 pattern validation requiring explicit `T` separator and explicit `Z` or `±HH:mm` offset (`DateTimeStyles.RoundtripKind`, normalized via `ToUniversalTime()`), throwing `PlatformValidationException` (HTTP `400`) before `ExecuteWebhookTransactionAsync` on locale or timezone-less timestamps.
- **Unified `DataSource` <-> `secretRef` Authorization (`RunAndPlanManagementService`)**: Enforce identical bound-input validation (`AllowedDomains`, recursive `signingSecret` ban, `secretRef` equality against `AuthorizedDataSource.SecretRef`, and pre-mutation `IDataSourceSecretService.ResolveSecret` verification) across `LaunchRunAsync`, `SubmitTasksAsync` (requiring non-empty `ManagedRunBinding.DataSourceId`), and `CreatePlanAsync`, rejecting mismatches before Vault writes, Plan persistence, or Task submission.
- **Transactional Legacy `public.*` / Target Schema Reconciliation (`SqlSugarPlatformDbContext`)**: Reconcile all legacy `public` tables matching `PgSchemaTableMap` inside a single PostgreSQL transaction. When a target `<schema>.<table>` already exists, replace an empty target (`newCount == 0`) with the migrated legacy table, drop an empty legacy shell (`oldCount == 0`), or verify identical columns and zero `EXCEPT` row diff when both are non-empty; otherwise roll back and throw `InvalidOperationException` without silent skips or data loss.
- **Secret Decode Coverage, Multi-Process Master Key & `verify-all.sh` Scope**: Fix `PlatformLiveHostE2ETests` to decode `TaskSpecJsonCodec`'s `inputBytes` property (`decodedTaskInputsCount == taskCount && taskCount >= 40`) with a Base64-shifted positive control; require explicit shared `MAGUIRE_SECRET_MASTER_KEY` / `--secret-master-key` across split-process (`api`/`coordinator`/`worker`) and post-restart Hosts (without claiming ephemeral per-host CSPRNG keys survive restarts or cross-process decryption); and fail `scripts/verify-all.sh` on `psql` connectivity errors using `MAGUIRE_TEST_PG_{HOST,PORT,USER}` (with Steps 4–8 reusing the caller's third-party NuGet cache and Steps 9–12 isolating `NUGET_PACKAGES` for cold `maguire.*` verification).

## Consequences

- `Maguire.Framework.slnx` strictly retains 30 `.csproj` files and `platform/Maguire.Platform.slnx` strictly retains 6 `.csproj` files with refreshed `packages.lock.json` and zero cross-solution `ProjectReference`s.
- `Maguire.Abstractions` (`sha512=966d7132...`) and `Maguire.Sdk` (`sha512=47e19b5a...`) pack deterministically via `./scripts/pack-sdk.sh Release` with the extended V9 contracts.
- Stale worker incarnations and superseded rebalance transfers produce zero mutations on `runtime.task`, `runtime.attempt`, `runtime.tenant_fairness`, and `cluster.partition`, and unpinned/legacy trigger plans strictly obey the actual selected plugin version's compiled `IsOpenApi` and `IsRetryable` semantics across both PostgreSQL 16 and SQLite.
- Non-ISO/timezone-less webhook timestamps and mismatched `secretRef` inputs produce HTTP `400` and zero DB mutations across all entry points, coexisting legacy tables never strand rows silently, and split-process/restarted Hosts decrypt vaulted secrets deterministically under a shared persistent master key.
