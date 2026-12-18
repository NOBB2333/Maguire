# ADR-0014: Round-9 Adversarial Security, Outbox Fencing, L3 Backward Compatibility, Single-Owner Permit Transfer & Atomic Storage Publication

- **Status**: Accepted
- **Date**: 2026-12-18
- **Work Packages**: Round-9 Adversarial Closure (`Items A–J` + `#7` `WorkerExecutionLoop` exception counter)
- **References**: `AGENTS.md`; `docs/architecture/TECHNICAL-SPEC.md` §7–13; `docs/design/02-DOWNLOADER.md`, `03-EXECUTION-AND-STATE.md`, `08-CONCURRENCY-OPTIONS.md`, `09-OPERATION-API.md`; `docs/evidence/first-principles-SKILL.md`

## Context

Round-8 adversarial verification identified 7 Framework-side defects (`A`, `B`, `F`, `G`, `H`, `I`, `J`), 3 Platform-side defects (`C`, `D`, `E`), and 1 telemetry gap (`#7`):
1. **Item A (`P0`)**: `PostgresDeliveryStore.UpsertSubscriptionAsync` and `SqliteDeliveryStore.UpsertSubscriptionAsync` relied on `SELECT ... FOR UPDATE` before `INSERT ... ON CONFLICT (subscription_id) DO UPDATE`, which locked nothing on concurrent first registration and unconditionally overwrote `destination`/`secret_ref`/`event_type_filter` without verifying `tenant_id`.
2. **Item B (`P0`)**: `PostgresDeliveryStore`, `SqliteDeliveryStore`, and `OutboxDispatcher` extracted `"tenantId"` from untrusted `payloadUtf8Json` bytes and prioritized explicit `tenantId` before checking `runtime.run`.
3. **Item F (`P0`)**: `events.outbox` / `events_outbox` leases lacked a fencing `claim_epoch`, allowing stalled dispatchers to overwrite a reclaimed and already-`Succeeded` event or target row back to `RetryWait`.
4. **Item G (`P0`)**: Batch-1's `PackedSpecPage` added a per-item `mode` byte without bumping or tagging the page format, breaking decoding of pre-existing immutable V1 `PackedSpecPage` segments (`BusinessKey != null` read `1` as full `TaskSpec` mode and threw `ArgumentOutOfRangeException`).
5. **Item H (`P0`)**: `LocalResourceGovernor.AcquireStagePermitAsync` shared `_scopes` with HTTP concurrency policies (causing `Browser` stage slots to consume `Tenant` HTTP slots), and `TransportContext` only passed a non-owning `bool` callback instead of transferring true `IResourcePermit` ownership, causing multi-physical-request transports (`MeteredMultipartDownloaderTransport`, `PlaywrightBrowserTransport`) to deadlock at `MaxConcurrency = 1`.
6. **Item I (`P1`)**: `MaguireOpenControlEndpoints` allowed unmatchable `Global/default` and `tenant:`-prefixed keys that `LocalResourceGovernor` and `ClusterResourceGovernor` never emitted in data-plane scope lists.
7. **Item J (`P1`)**: `LocalObjectStore` overwrote `finalPath` before moving `.maguire.meta.json`, corrupting committed v1 bytes if metadata publication failed, and released `_quotaGate` prior to streaming/publication.
8. **Polish `#7`**: `WorkerExecutionLoop.RunWorkerSlotAsync` caught unexpected slot exceptions without incrementing a counter or invoking an optional diagnostic callback.
9. **Item C (`P0`)**: `AlertAndWebhookIngestionService.CreateAlertRuleAsync`, `DataSourceGovernanceService`, and `SqlSugarPlatformRepository` relied on a pre-read check followed by unconditional `Storageable` (`ON CONFLICT DO UPDATE` without `WHERE tenantid = EXCLUDED.tenantid`), allowing concurrent first-write races across tenants on `AlertRule`, `AuthorizedDataSource`, and `SpiderArtifact` to overwrite each other and write duplicate success audits.
10. **Item D (`P0`)**: `SpiderArtifactService.DeploySpiderAsync` swallowed unreadable/non-existent `spider.json` pre-checks and called high-privilege `IRuntimeControlGateway.InstallSpiderAsync` before enforcing package ownership, and lacked atomic DB package reservation prior to installation or immutable staging against TOCTOU file swaps.
11. **Item E (`P0`)**: `AlertAndWebhookIngestionService.RegisterSubscriptionAsync` checked only `.EndsWith("/api/platform/v1/webhooks/maguire")` on omitted `SecretRef`, allowing arbitrary external domains, wrong ports, or path-prefix spoofs to write `"platform-webhook-signing"` into Vault, and did not protect explicit `"platform-webhook-signing"` / reserved prefixes against untrusted destinations.

## Decision

1. **Atomic Conditional Subscription Upsert (Item A)**:
   - Both PostgreSQL and SQLite execute a single atomic `INSERT ... ON CONFLICT (subscription_id) DO UPDATE ... WHERE <table>.tenant_id = EXCLUDED.tenant_id` and throw `UnauthorizedAccessException` (`403`) if `rows == 0`.
2. **Authoritative Outbox Tenant Attribution (Item B)**:
   - Remove all JSON payload `"tenantId"` extraction from `PostgresDeliveryStore`, `SqliteDeliveryStore`, and `OutboxDispatcher`.
   - Inside `EnqueueAsync` transaction, query `runtime.run` (`FOR SHARE` on PG16). If a Run row exists and explicit `tenantId` differs from `runtime.run.tenant_id`, throw `UnauthorizedAccessException` with zero rows inserted; otherwise persist `runtime.run.tenant_id`. Without a Run row, persist only the authenticated caller's explicit `tenantId` (`NULL` if omitted).
   - `ClaimDueAsync` and `GetEventAsync` resolve `TenantId` via `LEFT JOIN runtime.run r`, returning `null` (quarantined `__unroutable__`) if `r.tenant_id` exists and disagrees with `o.tenant_id`.
3. **Outbox Claim Fencing Epoch (Item F, Schema V10 additive column)**:
   - Add `claim_epoch` (`BIGINT NOT NULL DEFAULT 0` on PG16 / `INTEGER NOT NULL DEFAULT 0` on SQLite) to `events.outbox` / `events_outbox`.
   - Add `ClaimEpoch` to `OutboxEventRecord`, `ClaimLeaseDuration` to `OutboxDispatcherOptions`, and `ClaimDueAsync(..., TimeSpan)`, `IsClaimActiveAsync`, and fenced `RecordSubscriptionAttemptAsync` / `FinalizeDispatchPassAsync` overloads on `IOutboxStore`.
   - `ClaimDueAsync` atomically increments `claim_epoch`; `RecordSubscriptionAttemptAsync` and `FinalizeDispatchPassAsync` lock `events.outbox`, verify `claim_epoch = @claim_epoch AND delivery_state = 4`, and never overwrite `delivery_state = 1` (`Succeeded`) on parent or target rows. `OutboxDispatcher` re-checks `TimeProvider.GetUtcNow() < claimDeadlineUtc && IsClaimActiveAsync` before each subscription send.
4. **PackedSpecPage V1/V2 Explicit Discrimination (Item G)**:
   - V2 `PackedSpecPage` begins with a negative 32-bit magic marker (`0xD0535032`, impossible for any valid V1 positive `sharedTemplateLen > 0`) followed by version byte `2` (unknown versions `!= 2` fail closed with `InvalidDataException`).
   - Legacy V1 pages (positive `sharedTemplateLen` without V2 magic) decode using the exact original V1 algorithm without `mode` byte.
5. **Stage/HTTP Separation & True Single-Owner Permit Transfer (Item H)**:
   - `LocalResourceGovernor.AcquireStagePermitAsync` tracks stage concurrency in a separate `_stageScopes` dictionary keyed by `(ResourceStageKind, ResourceScopeKey)`, isolated from HTTP `_scopes`.
   - Add `Func<IResourcePermit?>? TryTakePreAcquiredPrimaryPermit` to `TransportContext`. `RequestExecutor` atomically transfers ownership of `currentPermit` to the transport when invoked (`MeteredMultipartDownloaderTransport`, `PlaywrightBrowserTransport`), allowing Physical Request #1 to dispose its permit immediately on response completion so subsequent chunk/subresource/redirect requests execute sequentially at `MaxConcurrency = 1`.
6. **Unified Control/Data-Plane Resource Scope Keys (Item I)**:
   - `MaguireOpenControlEndpoints` normalizes `Global` strictly to `"global"` (`Global/default` returns `400 Bad Request`), rejects `tenant:`-prefixed `Source`/`Worker`/`Tenant` keys (`400`), validates `tenant:<tenantId>:<id>` on `Solution`/`Spider`/`Run`, and enforces `IRunStore` tenant ownership on bare `Run/<id>`.
   - Both `LocalResourceGovernor` and `ClusterResourceGovernor` emit both bare shared keys and `tenant:<tenantId>:<id>` keys for `Solution`, `Spider`, and `Run` (and `ClusterResourceGovernor.EvictRunScope` evicts both bare and tenant-qualified Run keys).
7. **Immutable Versioned Blob + Single Atomic Pointer Publish (Item J)**:
   - `LocalObjectStore` writes each version to a unique immutable `<name>.v.<guidN>.blob` file, writes `<metaPath>.<guidN>.tmp` with `BlobFileName`, and commits atomically via `File.Move(metaTempPath, metaPath, overwrite: true)` under `_keyLocks`, deleting superseded old blobs only after commit. Capacity reservation (`_reservedInFlightBytes`) spans the entire write cycle until publication or cleanup finishes.
8. **WorkerExecutionLoop Unhandled Slot Exception Counter (`#7`)**:
   - Track `UnhandledSlotExceptions` (`Interlocked`) and optional `OnUnhandledSlotException` callback on `WorkerExecutionLoop`.
9. **Atomic Tenant-Predicated Platform Upserts & Pre-Gateway Ownership Reservation (Item C)**:
   - Replace `Storageable` in `SqlSugarPlatformRepository.UpsertAlertRuleAsync`, `UpsertDataSourceAsync`, and `UpsertSpiderArtifactAsync` with single-statement atomic `INSERT ... ON CONFLICT (<pk>) DO UPDATE SET ... WHERE <table>.tenantid = EXCLUDED.tenantid` (preserving `createdatutc`) on both PostgreSQL (`platform.*`) and SQLite (`platform_*`), throwing `PlatformForbiddenException` (`403`) when `rows == 0` so losing concurrent writers never emit success audits.
   - Add `TryReserveDataSourceOwnershipAsync` and `ReleaseDataSourceReservationIfUncommittedAsync` on `IPlatformRepository` / `SqlSugarPlatformRepository` so `DataSourceGovernanceService` atomically reserves brand-new `DataSourceId` ownership in DB (under `pg_advisory_xact_lock` on PG16 / `SqliteWriteGate` transaction on SQLite) prior to calling `runtimeGateway.UpsertResourcePolicyAsync` or `PutTenantSecretAsync`.
10. **Fail-Closed Immutable Package Pre-Verification & Atomic DB Package Reservation (Item D)**:
    - `SpiderArtifactService.DeploySpiderAsync` copies/packs the candidate package into a Platform-owned immutable `.spider` staging archive (`InspectAndFreezeImmutablePackageOrThrowAsync`), parses and validates `spider.json` (`packageId`, `version`, non-empty `spiders[].id`) and canonical SHA-256 digest upfront, and throws `PlatformValidationException` (`400`) immediately on missing/unreadable/corrupt packages with zero DB writes and zero `runtimeGateway` calls.
    - `IPlatformRepository.ReserveSpiderPackageVersionAsync` atomically verifies zero cross-tenant rows for `packageid` or `artifactid` (under `pg_advisory_xact_lock(hashtext('platform.spider_pkg::' || @pkg))` on PG16 / `SqliteWriteGate` transaction on SQLite) and inserts a `"Reserving"` row prior to calling `runtimeGateway.InstallSpiderAsync(frozenArchivePath, ...)`, rolling back via `RollbackSpiderReservationIfPendingAsync` on failure and verifying returned `PackageId`/`Version`/`ContentHash` against the frozen manifest.
11. **Canonical Trusted Callback Origin & Reserved Webhook SecretRef Enforcement (Item E)**:
    - `AlertAndWebhookIngestionService` accepts `Func<IReadOnlyList<Uri>>? trustedCallbackUrisProvider = null`, wired in `Maguire.Platform.Api` (`Program.cs`) from `Platform:PublicBaseUrl` / `MAGUIRE_PLATFORM_PUBLIC_URL` plus bound Kestrel `IServerAddressesFeature.Addresses` (normalizing wildcard `0.0.0.0` / `[::]` only when `PublicBaseUrl` is unset).
    - `IsTrustedPlatformWebhookDestination` fails closed when no trusted callback URIs are configured and requires exact `(Scheme, IdnHost, Port)` equality, empty `Query`/`Fragment`/`UserInfo`, and exact `AbsolutePath.TrimEnd('/') == "/api/platform/v1/webhooks/maguire"`.
    - Both omitted `SecretRef` and explicit reserved refs (`"platform-webhook-signing"`, `"platform-webhook*"`, `"platform:*"`) must satisfy `IsTrustedPlatformWebhookDestination` before any `PutTenantSecretAsync` or `CreateSubscriptionAsync` call (non-exact `"platform-webhook*"` / `"platform:*"` are rejected unconditionally).

## Consequences

- Cross-tenant races on first subscription registration, outbox payload tenant spoofing, stale dispatcher `Succeeded -> RetryWait` regressions, `MaxConcurrency = 1` multi-request deadlocks, unmatchable tenant policy keys, partial overwrite corruption in `LocalObjectStore`, Platform first-write races across `AlertRule`/`DataSource`/`SpiderArtifact`, pre-install unverified/TOCTOU package deployments, and arbitrary-origin webhook secret provisioning are eliminated without relaxing limits or breaking V1 L3 cold segments.
