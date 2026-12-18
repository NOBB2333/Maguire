# ADR-0013: Full-Repository Security, Tenant Isolation, Transactional Outbox Fan-Out, Concurrency & Platform Hardening (Schema V10)

- **Status**: Accepted
- **Date**: 2026-12-18
- **Work Packages**: Full-Repository Audit Remediation (`P0` #1–#11, `P1` #12–#30, `P2` Boundary Hardening, Transport/HostWiring Attribution & Multi-Transport Registration), Schema V10
- **References**: `AGENTS.md`; `docs/architecture/TECHNICAL-SPEC.md` §9–13; `docs/design/02-DOWNLOADER.md`, `03-EXECUTION-AND-STATE.md`, `05-SPIDER-PACKAGE.md`, `06-PLUGIN-RUNTIME.md`, `08-CONCURRENCY-OPTIONS.md`, `09-OPERATION-API.md`, `11-OBSERVABILITY.md`; `docs/evidence/first-principles-SKILL.md`

## Context

A comprehensive file-by-file security, concurrency, and contract audit across `src/`, `adapters/`, `host/`, `platform/src/`, `platform/solutions/`, and `platform/web/src/` identified defects in six areas:

1. **Tenant Isolation & Control-Plane RBAC**:
   - `MaguireOpenControlEndpoints.PatchResourcePolicyAsync` checked `policies:write` without verifying tenant ownership or admin identity for `Global`/`Source`/`Worker`/cross-tenant scopes.
   - `OutboxDispatcher` queried subscriptions with `tenantId: null` (cross-tenant event leakage) and aborted fan-out on the first failing subscription without per-subscription state, while `ClaimDueAsync` lacked row locking / in-flight leases.
   - `Platform` services (`SpiderArtifactService`, `AlertAndWebhookIngestionService`, `ClusterObservabilityService`, `RunAndPlanManagementService`, `DataSourceGovernanceService`) had cross-tenant overwrite paths on global primary keys (`packageId@version`, `RuleId`, `SubscriptionId`), missing `EnsurePermission` gates on read/drain operations, caller-forged `AuthorizationScope`, and fallback plaintext `webhookSecret` transmission.
2. **Authoritative Persistence & Exact Deduplication (Schema V10)**:
   - `InsertInitialRunTasksInTxAsync` (PG16 & SQLite) rewrote `DedupScope.ScopeId` to `runId` without recomputing `DedupKey.Fingerprint`, breaking Run-scoped deduplication against initial seed tasks.
   - `PostgresFrontierStore.ClusterSharding` (`ClaimPendingTransfersAsync` / `AcceptIncomingTransferAsync`) used unlocked `SELECT` and `SELECT ... FOR UPDATE` on a non-existent `shard_transfer_inbox` row, allowing concurrent coordinators to double-insert transferred tasks and double-increment Run counters.
   - `TriggerStore` (`ReplaceCancelActive`) marked `runtime.run` cancelled without cancelling active/pending `runtime.task` rows and leases.
3. **Transport Attribution, Redirect/DNS-Rebinding SSRF & Host Multi-Transport Wiring**:
   - `MeteredMultipartDownloaderTransport` and `PlaywrightBrowserTransport` hardcoded `"default"` tenant/solution/spider attribution, lacked primary-permit handoff from `RequestExecutor` (risking self-deadlock at `MaxConcurrency = 1`), and `HostWiring` only registered `"http"` in `RequestExecutor` and omitted `ITenantSecretVault` on `WebhookDeliveryTransport`.
   - `Playwright` `page.RouteAsync` did not intercept server 30x redirect hops; IP validators omitted IPv6 ULA `fc00::/7` and empty DNS results; HTTP/Downloader/Webhook transports lacked `SocketsHttpHandler.ConnectCallback` DNS-rebinding TOCTOU protection.
4. **In-Memory Concurrency, Resource Lifecycles & Bounded Buffers**:
   - `SingleOwnerRingReadyQueue` leaked `SemaphoreSlim` counts toward `SemaphoreFullException` and only released 1 waiter on `Complete()`.
   - `PackedSpecPage` treated `specs[0]` as a homogeneous page template, silently losing `DeclarativeRequest` or distinct headers/policies on heterogeneous batches.
   - `WorkerExecutionLoop.RunWorkerSlotAsync` and `IncrementalWatchReloader` exited permanently on unhandled non-cancellation exceptions; `MaguireWorkerHostedService` mutated `ownedPartitions` concurrently across loops without epoch matching; `RequestExecutor` lost redirect `Set-Cookie` headers, leaked `TransportResponse` on post-send error, and never pruned zero-count `_activeStreamingByAttempt` keys.
   - `LocalObjectStore` missed `Path.GetFullPath` before prefix comparison in `IsPathInsideRoot`, double-counted `.staging` capacity, and wrote data + sidecar non-atomically on same-key races; `JsonContentParser.ParseNdjsonAsync` allocated full lines before checking `MaxLineBytes`; `CollectibleAlcPluginLoader` retained timed-out dead slots in `_slots`; `AuthoritativePluginRegistry` skipped unloading `Frozen` versions; `MaguireClusterGrpcService` failed parsing `#Hash` in `PackageId@Version#Hash`.
5. **Scheduling, Redis & Messaging Edge Cases**:
   - `LocalResourceGovernor` could overwrite newer policy revisions; `ClusterResourceGovernor.FlushSettlementsAsync` ran outside authority fallback `try/catch`; `CronTriggerEngine` `CatchUpBounded` could exceed `MaxCatchUpCount`; `HierarchicalDrrScheduler` replaced `Realtime` task `TenantId` with `"realtime"`; `RedisQuotaAndCacheAdapter` froze globally on `POLICY_MISSING` and had non-atomic `DateTimeOffset` / subscribe races; `RabbitMqChannelSession` / `RabbitMqInboxConsumer` had channel thread-safety and `ObjectDisposedException` DLQ misclassification; `ConfluentKafkaConsumerSession` ignored `CancellationToken` during `Consume` and was not double-dispose safe.
6. **Platform Persistence, Gateway & Vue Console Completeness**:
   - Platform SQLite lacked universal `SqliteWriteGate` serialization, WAL/`busy_timeout`, and unique `LOWER(username)` index; `MaguireSdkRuntimeGateway` threw `FormatException` (`500`) on non-numeric IDs; CSV export lacked spreadsheet formula-injection escaping and used `OFFSET` paging instead of keyset paging; `DataSourcesView.vue`, `EcommerceProductsView.vue`, `AlertsAndAuditView.vue`, and `client.ts` missed `signingSecret`, pagination/filters, alert rule rendering, dynamic webhook URL, and robust SSE/Safari export handling.

## Decision

1. **Schema V10 (`CurrentSchemaVersion = 10`, PostgreSQL & SQLite)**:
   - Add `tenant_id` to `events.outbox` / `events_outbox` (backfilled from `runtime.run.tenant_id` and populated on all enqueue/commit/incremental paths), add `OutboxDeliveryState.InFlight = 4` with lease-expiry `available_at` claimed atomically (`FOR UPDATE SKIP LOCKED` on PG16; `BEGIN IMMEDIATE` under `_writeGate` on SQLite), and add `events.outbox_target` / `events_outbox_target` keyed by `(event_id, subscription_id)` for independent per-subscription fan-out and retry tracking.
   - Use `FOR UPDATE SKIP LOCKED` on `frontier.shard_transfer` claiming and `INSERT INTO frontier.shard_transfer_inbox ... ON CONFLICT (transfer_id) DO NOTHING` as the first atomic fence inside `AcceptIncomingTransferAsync`.
   - Recompute `DedupKey` after rewriting `DedupScope.ScopeId = runId` in `InsertInitialRunTasksInTxAsync`, and cancel non-terminal `runtime.task` rows + leases atomically under `OverlapPolicy.ReplaceCancelActive`.
   - Enforce unique `LOWER(username)` on Platform `platform.users` / `platform_user`, enable SQLite `WAL` + `busy_timeout=5000`, and serialize all Platform SQLite writes through `SqliteWriteGate`.
2. **Backward-Compatible `TransportContext` & `IDeliveryPorts` Extensions**:
   - Extend `TransportContext` with optional `TenantId`, `SolutionId`, `SpiderId`, `RunId`, and single-use `TryConsumePreAcquiredPrimaryPermit` callback so `RequestExecutor`, `MeteredMultipartDownloaderTransport`, and `PlaywrightBrowserTransport` attribute every physical subrequest to the true caller without self-deadlocking under `MaxConcurrency = 1`, and register `"http"`, `"downloader"`, `"playwright"`, and `"browser"` in `HostWiring` alongside `ITenantSecretVault`-backed `WebhookDeliveryTransport` secret resolution.
   - Repack deterministic `Maguire.Abstractions 1.0.0` and `Maguire.Sdk 1.0.0` into `platform/.nuget-local/` via `scripts/pack-sdk.sh` and synchronize `platform/**/packages.lock.json` SHA-512 hashes.
3. **Defense-in-Depth Network, Storage & RBAC Enforcement**:
   - Enforce empty-DNS rejection, IPv6 ULA `fc00::/7` blocking, `SocketsHttpHandler.ConnectCallback` IP pinning across HTTP/Downloader/Webhook transports, and hop-by-hop 30x redirect interception in `Playwright`.
   - Enforce fail-closed tenant ownership and permission checks across all Framework OpenControl endpoints and Platform services, 5-minute webhook replay window + `AlertRule.SpiderId` filtering, CSV formula escaping, keyset export streaming, and complete Vue 3 console controls.

## Consequences

- `Maguire.Framework.slnx` retains strictly 30 `.csproj` files and `platform/Maguire.Platform.slnx` retains strictly 6 `.csproj` files with zero cross-solution `ProjectReference`s and zero new third-party dependencies.
- Multi-tenant isolation, exact Run-scoped deduplication, cross-shard transfer idempotency, per-subscription Outbox delivery, SSRF/DNS-rebinding defenses, and Platform RBAC/UI workflows are enforced end-to-end.
- Full verification (`./scripts/verify-all.sh`, 13/13 checks) passed in `Release` (`0 warnings / 0 errors`): `Maguire.Framework.slnx` **338/338** (`Unit` 139/139, `Contract` 8/8, `Fault` 62/62, `Integration` 129/129; `SchemaVersion = 10`), `platform/Maguire.Platform.slnx` **41/41** (isolated `NUGET_PACKAGES` `--locked-mode`), `platform/web` (`vue-tsc --noEmit && vite build`, 571 modules, 0 errors), and `0` leftover `maguire_*` PostgreSQL databases.
