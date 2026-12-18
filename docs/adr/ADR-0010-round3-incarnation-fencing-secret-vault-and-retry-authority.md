# ADR-0010: Round-3 Incarnation Fencing, Retry Budget Authority, Encrypted Tenant Secret Vault & Schema V8

- **Status**: Accepted
- **Date**: 2026-12-18
- **Work Packages**: Round-3 Remediation (`P0-1`, `P0-2`, `P0-3`, `P0-4`, `P1-1`, `P1-2`, `P1-3`, `P1-4`), Schema V8
- **References**: `TECHNICAL-SPEC.md` §5, §8, §11–§13; `docs/adr/ADR-0009-tier2-audit-remediation-and-deterministic-delivery.md`; `docs/evidence/first-principles-SKILL.md`

## Context

Round-2 independent review uncovered remaining authoritative correctness and security gaps in `Maguire.Framework.slnx`:

1. **Worker `Incarnation` Authority (`P0-1`)**: While `cluster.worker` tracked `incarnation` on registration and heartbeats, `cluster.partition` lacked `owner_incarnation` and `AcquirePartitionAsync`, `RenewPartitionAsync`, `VerifyPartitionOwnershipFenceAsync`, `RenewLeasesAsync`, `ReleaseOrFailAsync`, and `CommitBatchCoreAsync` did not atomically revoke older-incarnation partitions/leases or verify `lease_owner_incarnation` against `cluster.worker.incarnation`. A superseded incarnation of the same `WorkerId` could renew partitions and commit tasks with cross-shard transfers.
2. **Retry Budget, Sealed Empty Run, Tenant Fairness & Trigger Locking (`P0-2`, `P1-3 #2`)**:
   - `ReleaseOrFailAsync` and `CommitBatchCoreAsync` defaulted `AttemptOutcomeKind.LeaseLost` back to `TaskState.Ready` without enforcing `attempt_count < max_attempts`, allowing `RetryPolicy.None` (`MaxAttempts = 1`) tasks to be re-claimed a second time.
   - `POST /v1/plans` did not resolve `IsRetryable = false` into `runtime.plan`, and `PostgresTriggerStore` / `SqliteTriggerStore` created scheduled root tasks with `RetryPolicy.Default` (`max_attempts = 3`) and without `FOR SHARE` locking on `runtime.plugin_version`.
   - `PostgresFrontierStore.SubmitAsync` and `SqliteFrontierStore.SubmitAsync` allowed external seed submission onto an initially sealed empty Run (`IsInputSealed = true` when `DiscoveredCount == 0`).
   - `ClaimAsync` / `ClaimCoreAsync` restarted `ROW_NUMBER()` from 1 on every claim without a cross-batch tenant cursor, starving low-priority tenants under single-slot (`maxCount = 1`) claims.
3. **Encrypted-at-Rest Tenant Secret Vault & Platform Zero-Plaintext Binding (`P0-3`, `P1-3 #3`)**: Framework lacked a first-class tenant-scoped encrypted secret vault (`ITenantSecretVault`) and execution-time `SpiderContext.ResolveSecretAsync`, while Platform re-injected decrypted `signingSecret` into task/plan inputs and allowed passthrough runs/plans without a bound `AuthorizedDataSource`.
4. **Strict Webhook Validation, Concurrent New-SKU Lock & Legacy Schema Migration (`P0-4`, `P1-1`, `P1-3 #5`)**:
   - `AlertAndWebhookIngestionService` silently defaulted missing/invalid `price` to `0`, `collectedAtUtc` to `UtcNow`, and `inStock` to `true`, allowing validly signed incomplete `ecommerce.product.collected` events to overwrite snapshots with `0` and trigger false price-drop alerts.
   - `UpsertMonotonicProductSnapshotCoreAsync` used row-level `FOR UPDATE` (`TranLock`), which cannot lock non-existent rows under concurrent first-time inserts for the same brand-new `(tenantId, sku)` on PostgreSQL (`23505`).
   - `SqlSugarPlatformDbContext` did not migrate legacy `public.platform_*` / `public.ecommerce_*` tables into `platform.*` / `ecommerce.*` schemas during upgrade initialization.
5. **CLI Multi-Partition & Operational Hardening (`P1-2`, `P1-3 #1/#4`, `P1-4`, Delivery Isolation)**:
   - `Maguire.Host serve` did not expose `--partitions` / `MAGUIRE_PARTITIONS`, and `/v1/runs` / `/v1/spiders/{id}/operations/{op}/invoke` / scheduled plans did not consistently receive runtime `PartitionCount`.
   - `POST /v1/runs` used a synthetic `"__replay_probe__"` sentinel instead of a clean read-only `IOpenControlStore.TryGetRunIdempotencyAsync` port.
   - `LogRedactor` SQL regexes missed standalone `SELECT` without `FROM`, `VALUES`, `RETURNING`, and multi-line SQL statements.
   - `MaguireWorkerHostedService.EvictTerminalObservedRunsAsync` always scanned the first 64 dictionary keys without cursor rotation.
   - Three integration/unit gates (`R08`, `D08`, `D11`) had real-clock/socket-buffer/SpinWait timing dependencies under parallel test execution.
   - `scripts/verify-all.sh` mutated `$HOME/.nuget/packages` instead of isolating `NUGET_PACKAGES` per verification session.

## Decision

### 1. Schema V8 (`PostgresDatabaseMigrator` & `SqliteDatabaseMigrator`, `CurrentSchemaVersion = 8`)

- Add `owner_incarnation BIGINT NOT NULL DEFAULT 0` (`INTEGER NOT NULL DEFAULT 0` on SQLite) to `cluster.partition` / `cluster_partition`.
- Add `root_max_attempts INT NOT NULL DEFAULT 3` (`INTEGER NOT NULL DEFAULT 3` on SQLite) to `runtime.plan` / `runtime_plan`.
- Add `runtime.tenant_fairness` / `runtime_tenant_fairness (tenant_id PRIMARY KEY, last_claim_seq)` and `runtime.tenant_fairness_seq` (PostgreSQL sequence) for deterministic cross-batch single-slot tenant fairness.
- Add `runtime.tenant_secret` / `runtime_tenant_secret (tenant_id, secret_ref, key_id, nonce, tag, ciphertext, updated_at, PRIMARY KEY (tenant_id, secret_ref))` for AES-256-GCM encrypted secret envelopes.
- Update `/v1/capabilities` `schemaVersion` from `7` to `8` and advertise `"secrets"`.

### 2. Unified Worker `Incarnation` Fencing (`P0-1`)

- `PostgresClusterCoordinator.RegisterWorkerAsync` executes in an explicit transaction (`FOR UPDATE` on `cluster.worker`). When `worker.Incarnation > prevIncarnation`:
  1. Atomically revokes all partitions owned by older incarnations of `worker.WorkerId` (`owner_id = NULL, owner_incarnation = 0, owner_epoch = owner_epoch + 1, lease_until = NULL, status = 'expired'`).
  2. Immediately expires all in-flight `runtime.task` leases held by older incarnations of `worker.WorkerId`.
- `AcquirePartitionAsync`, `RenewPartitionAsync`, and `AdvanceRebalanceAsync` bind and verify `cluster.partition.owner_incarnation` against `cluster.worker`.
- `VerifyPartitionOwnershipFenceAsync`, `RenewLeasesAsync`, `ReleaseOrFailAsync`, and `CommitBatchCoreAsync` reject any stale worker incarnation whose `cluster.worker.incarnation > lease_owner_incarnation` (or mismatched `owner_incarnation`).

### 3. Unified Retry Budget, Sealed Empty Run Guard, Fairness & Trigger Locking (`P0-2`, `P1-3 #2`)

- Unify `RecoverExpiredLeasesAsync`, `ReleaseOrFailAsync`, and `CommitBatchCoreAsync` in both PostgreSQL and SQLite: whenever `attempt_count >= max_attempts`, `AttemptOutcomeKind.LeaseLost` and default non-success branches transition to `TaskState.Dead` instead of `TaskState.Ready`.
- Add `RootMaxAttempts = 3` on `TriggerPlanSpec`. `POST /v1/plans` resolves `IsRetryable` from loaded operation metadata (`false -> 1`, `true -> 3`), and `PostgresTriggerStore` / `SqliteTriggerStore` lock `runtime.plugin_version` (`FOR SHARE` on PostgreSQL) during `TryFireOccurrenceAsync` and persist `max_attempts = 1` (`RetryPolicy.None`) on scheduled root tasks when `RootMaxAttempts <= 1` or manifest metadata marks the operation non-retryable.
- Remove the `DiscoveredCount > 0` loophole in `SubmitAsync` on both stores so any Run with `IsInputSealed == true` rejects external `SubmitAsync` immediately.
- Order `ClaimAsync` / `ClaimCoreAsync` by `(tenant_rank, COALESCE(last_claim_seq, 0), tenant_id, priority_bucket DESC, available_at, task_id)` and advance `last_claim_seq` for claimed tenants inside the claim transaction.

### 4. Encrypted-at-Rest Tenant Secret Vault, SDK Resolution & Zero-Plaintext Platform Integration (`P0-3`, `P1-3 #3`)

- Add `ITenantSecretStore`, `ITenantSecretVault`, and `EncryptedTenantSecretRecord` in `Maguire.Abstractions`.
- Implement `AesGcmTenantSecretVault` in `Maguire.Hosting` using AES-256-GCM with 96-bit CSPRNG nonces and `(tenantId, secretRef)` Associated Authenticated Data (AAD), backed by `PostgresOpenControlStore` / `SqliteOpenControlStore` (or `InMemoryTenantSecretStore` in test hosts). Master key is sourced from `MaguireServerOptions.SecretMasterKeyBase64` / `MAGUIRE_SECRET_MASTER_KEY` or an ephemeral CSPRNG key.
- Add `PUT /v1/secrets/{secretRef}` (requiring `runs:write` scope and strict tenant access validation, never echoing plaintext) and `RemoteMaguireClient.PutSecretAsync`.
- Add `SpiderContext.ResolveSecretAsync(string secretRef, CancellationToken ct)` wired via `ExecutionEngine` -> `SpiderExecutionRequest.SecretResolver` -> `SdkExecutionBridge`, strictly scoped to `context.TenantId` and rejecting `env:` and path-traversal references.
- In Platform (`IRuntimeControlGateway.PutTenantSecretAsync`, `DataSourceGovernanceService`, `RunAndPlanManagementService`, `EcommerceCatalogSpider`):
  - Require a valid tenant-scoped `AuthorizedDataSource` on `LaunchRunAsync`, `SubmitTasksAsync`, and `CreatePlanAsync` (zero passthrough when `DataSourceId` is missing).
  - Actively reject any raw `"signingSecret"` property in task/plan `input` JSON (`PlatformValidationException`), decrypt DataSource secrets strictly in memory, push to `Maguire.Host` via `PutTenantSecretAsync`, and persist ONLY `secretRef` in task/plan inputs and derived child tasks. Remove `SigningSecret` from `EcommerceCatalogSpider` inputs and `env:` resolution from `AesGcmDataSourceSecretService`.

### 5. Strict Webhook Schema Validation, Concurrent New-SKU Lock, Legacy Migration & Isolated Delivery (`P0-4`, `P1-1`, `P1-3 #5`)

- In `AlertAndWebhookIngestionService.IngestSignedWebhookAsync`, strictly validate `ecommerce.product.collected` payloads BEFORE opening the webhook transaction: require non-empty `sku`, numeric non-negative `price` (`JsonValueKind.Number` and `>= 0m`), valid ISO-8601 `collectedAtUtc`, boolean `inStock`, and `2..10`-char `currency` (zero silent defaults).
- In `SqlSugarEcommerceResultRepository.UpsertMonotonicProductSnapshotCoreAsync`, acquire transaction-scoped `SELECT pg_advisory_xact_lock(hashtext(@k))` keyed on `ecommerce.product::{tenantId}::{sku}` on PostgreSQL before `SELECT ... FOR UPDATE` so concurrent first-time inserts serialize cleanly at `READ COMMITTED` without `23505` unique violations (and SQLite continues serializing via `SqliteWriteGate`).
- In `SqlSugarPlatformDbContext.EnsureInitializedAsync`, detect legacy `public.platform_*` / `public.ecommerce_*` tables and atomically migrate them (`ALTER TABLE ... SET SCHEMA` + `RENAME TO`) into `platform.*` / `ecommerce.*` before `CodeFirst.InitTables`.
- In `scripts/verify-all.sh`, eliminate `rm -rf "$HOME/.nuget/packages/maguire.*"` and execute Steps 9–12 inside an isolated per-session `NUGET_PACKAGES` directory (`$TMP_COLD_DIR/nuget-packages`).

### 6. CLI `--partitions`, Read-Only Idempotency Port, SQL Redaction, Cache Rotation & Gate Stability (`P1-2`, `P1-3 #1/#4`, `P1-4`)

- Add `--partitions <int>` (`MAGUIRE_PARTITIONS`, default `1`) and `--secret-master-key` (`MAGUIRE_SECRET_MASTER_KEY`) to `Maguire.Host` `serve`, propagating `PartitionCount` to `/invoke`, `/v1/runs`, and `PostgresTriggerStore` / `SqliteTriggerStore`.
- Add `IOpenControlStore.TryGetRunIdempotencyAsync` and remove `"__replay_probe__"`.
- Extend `LogRedactor.SqlStatementRegex` with `RegexOptions.IgnoreCase | RegexOptions.Singleline` for standalone `SELECT`, `VALUES`, `RETURNING`, and multi-line SQL statements.
- Add rotating `_evictionScanCursor` to `MaguireWorkerHostedService.EvictTerminalObservedRunsAsync`.
- Make `R08`, `D08`, and `D11` gates deterministic via DB-driven `AvailableAtUtc` clock progression (`R08`), server-side Kestrel slow-stream hold gates (`D08`), and async `TaskCompletionSource` emission signaling (`D11`).

## Consequences

- `Maguire.Framework.slnx` strictly remains 30 `.csproj` files and `platform/Maguire.Platform.slnx` remains 6 `.csproj` files (zero cross-solution `ProjectReference`s).
- `Maguire.Abstractions` and `Maguire.Sdk` pack deterministically via `./scripts/pack-sdk.sh Release` with `SpiderContext.ResolveSecretAsync` and `RemoteMaguireClient.PutSecretAsync`.
- Schema V8 adds `owner_incarnation`, `root_max_attempts`, `runtime.tenant_fairness`, and `runtime.tenant_secret` idempotently across PostgreSQL 16 and SQLite, and `platform`/`ecommerce` persistence cleanly migrates legacy `public.*` tables while keeping zero plaintext secrets in `runtime.task` / `runtime.plan`.
