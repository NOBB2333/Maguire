# ADR-0017: Unified Maguire Kernel Integration — Waves U1–U4 Security, Reliability, Sharding, Plugin Runtime, and Cross-Platform Delivery Hardening

- **Status**: Accepted
- **Date**: 2026-12-19
- **Scope**: `Maguire.Framework` (strictly 30 `.csproj`, `Maguire.*`, Schema V11 additive hardening, zero breaking SDK changes)
- **References**: `AGENTS.md`; `docs/architecture/TECHNICAL-SPEC.md`; `docs/design/01`–`11`; `docs/adr/ADR-0001`..`ADR-0016`; `docs/implementation-status.md`

## Context

Following the independent evolution of `Maguire.Framework` (30 `.csproj`, Schema V11, `F01`–`F06`, `M01`–`M02`, `SecretVault`, `Maguire.Sdk 1.0.0`, `Maguire.Platform` compatibility) and the Docker-verified security/reliability hardening work in `Maguire.next`, a structured unification campaign (Waves U1–U4) was executed to integrate every verified kernel hardening fix directly into `Maguire.Framework` with zero capability loss, zero breaking SDK changes, and strictly 30 `.csproj` files.

## Decision Summary

### Wave U1 — SDK/Foundation, Execution Engine, HTTP/Parsing, and Observability Hardening
- **Per-ALC `System.Text.Json` Isolation (`Maguire.Sdk`)**: Added `SpiderJsonDefaults` collectible-ALC `JsonSerializerOptions` isolation and `StjCollectibleCacheEvictor` surgical `ReflectionEmitCachingMemberAccessor` eviction so unloading a plugin never evicts sibling ALCs' caches.
- **Transport, Parsing & Observability Hardening**: Enforced per-hop SSRF/DNS rebinding validation, header/URI CRLF & redirect security, bounded stream reads, constant Serilog template rendering (`"{Message}"` preventing template-injection via user data), and `LogRedactor` secret scrubbing.
- **Test Harness Upgrade**: Migrated to `xunit.v3 4.0.4` + `Microsoft.Testing.Platform` with real Docker-backed fixture provisioning (PostgreSQL 16, Redis 7.4, RabbitMQ 4.0, Apache Kafka 3.9) labeled `maguire.test=true` with guaranteed teardown.

### Wave U2 — Persistence, Frontier, Scheduling & Quota Governance Hardening
- **Authoritative Persistence & Scheduling**: Hardened `PostgresFrontierStore` and `SqliteFrontierStore` with commit idempotency replay (`runtime.attempt.commit_idempotency_key`), non-serializing per-partition counters (`runtime.run_partition_counters`), bounded multi-tenant `SKIP LOCKED` fair claims (`ix_runtime_task_ready_run`), wildcard policy inheritance (`cluster.resource_policy.is_inherited_default`), `CronTriggerEngine` occurrence fencing, and Redis Lua cumulative quota delta reconciliation.

### Wave U3 — Assets, L3 Segments, Incremental State & Delivery Hardening
- **Storage, CAS & Checkpoints**: Hardened `LocalObjectStore` (reparse-point/dangling-symlink rejection, bijective filesystem escaping, strict disk quota reservation/commit) and `S3ObjectStore`, plus monotonic CAS `version` on `assets.download_checkpoint` and TTL-bounded `frontier.segment_read_lease.lease_until_utc`.
- **Two-Phase Delivery Inbox**: Upgraded `events.inbox` (`PostgresDeliveryStore` & `SqliteDeliveryStore`) with fail-closed `status`, `processing_epoch`, and `lease_until_utc` crash recovery, plus real Docker-verified Redis 7.4, RabbitMQ 4.0, and Apache Kafka 3.9 integration tests.

### Wave U4 — Cluster Sharding, Collectible Plugins, Open Control Security, CLI & Deploy Governance
1. **WP08 Cluster Sharding, Multi-Coordinator Placement & gRPC Hardening**:
   - Upgraded `ShardRouter.CreateUniformManifest` (and added `CreateWeightedManifest`) to **Weighted Rendezvous Hashing (HRW)** using `XxHash3` + exact 53-bit IEEE-754 `((u64 >> 12) + 0.5) / (1UL << 52)`, guaranteeing zero inter-existing-shard churn when scaling from `N` to `N+1` shards while keeping `BucketMigrationState`, `expectedRouteRevision` fencing, and public APIs 100% compatible.
   - Added `IPlacementReservationStore` port and additive V11 `cluster.placement_reservation` / `cluster_placement_reservation` tables in `PostgresClusterCoordinator` (serialized via `pg_advisory_xact_lock`) and `SqliteClusterCoordinator`, wired into `PlacementEngine` via `HostWiring`, eliminating multi-coordinator worker double-booking while preserving in-memory fallback and idempotent `operationId` replay.
   - Extended `maguire_cluster.proto` (`ShardTransferGrpc` on `CommitBatchGrpcRequest`), `GrpcClusterClient`, and `MaguireClusterGrpcService` to forward `outgoingTransfers` cleanly, fail closed (`FailedPrecondition`) whenever a partitioned `IPartitionFencedFrontierStore` receives an unfenced `PullTasks`/`CommitBatch`, and enforce caller-to-`WorkerId` binding (`BoundWorkerId` / `worker:<id>` scope) plus per-tenant + scope `WatchRun` authorization.
2. **WP09 Collectible ALC, `.spider` Packaging Security, Open Control Security, Vault, SSE, D07 Dev Sessions & CLI**:
   - Switched `CollectibleSpiderLoadContext` / `CollectibleAlcPluginLoader` to in-memory `LoadFromStream` (PE + optional portable PDB), eliminating Windows DLL memory-map locks during unload/cleanup, and replaced global `JsonSerializerOptionsUpdateHandler.ClearCache` with surgical per-ALC eviction (`SpiderJsonDefaults.ReleaseCollectibleContext`).
   - Hardened `SpiderPackageInstaller`, `SpiderPackageHasher`, `SpiderPackagePathValidator`, and `POST /v1/packages/uploads` against directory-entry ZIP bombs (counting every entry prior to directory skip), Unix symlink ZIP entries (`0xA000`), root `"/"` entries, Windows reserved device names, case-collision entries, unbounded multipart buffering (enforced via `FormFeature`/`MultipartBodyLengthLimit` before `ReadFormAsync`), and concurrent publish races (cross-process `.publish.lock`).
   - Added single-stream `IObjectStore.OpenReadAsync` (implemented in `LocalObjectStore` and `S3ObjectStore`), replacing the 64 KiB `ObjectStoreRangeReadStream` loop on `GET /v1/runs/{id}/assets/{referenceId}/content`.
   - Hardened Open Control API auth (`/metrics` requires operator/admin or `metrics:read` when API keys are configured; `/v1/workers`, `/v1/workers/{id}/activity`, `/v1/partitions` require operator/admin or `cluster:read`/`cluster:write`; `GET /v1/resources/snapshot` hides cross-tenant/bare `Source`/`Domain`/`Ip`/`Worker` scopes from non-admin callers; `POST /v1/spiders` rejects symlink/reparse-point paths and enforces `AllowedArtifactRoots` when configured).
   - Added `RequirePersistentMasterKey` (fail-closed) and ephemeral-key warning telemetry to `AesGcmTenantSecretVault`, SSE `event: resync_required` & empty-cursor `id:` omission on `GET /v1/runs/{id}/events`, D07 remote `/v1/dev/sessions/*` endpoints (`"dev-sessions"` capability), and XML-escaped scaffolding + `--configuration` validation + MSBuild `TargetDir` resolution in `CliCommands`.
3. **WP10 Hardened Deploy Manifests, Cross-Platform PowerShell Verification & Benchmarks**:
   - Added pinned non-root multi-stage `deploy/compose/Dockerfile` (`sdk:11.0.101`, `aspnet:11.0.1`, `USER 1654`), full 5-service pinned `deploy/compose/docker-compose.cluster.yml` (`postgres:16-alpine`, `redis:7.4-alpine` AOF+requirepass, `rabbitmq:4.0-alpine`, `apache/kafka:3.9.0`, `chrislusf/seaweedfs:3.85`), hardened K8s base manifests (`runAsUser: 1654`, `readOnlyRootFilesystem: true`, `capabilities.drop: [ALL]`, `seccompProfile: RuntimeDefault`, probes, resources, `podAntiAffinity`, `PDB`, `HPA`, worker `preStop` stderr-logged drain + bounded `sleep 20`, `5080`/`5081` service ports, Kustomize v5 `labels:` with `includeSelectors: false`), multi-service CI workflow, and `DeploymentAndManifestGovernanceTests`.
   - Added Windows PowerShell 5.1 compatible `scripts/pack-sdk.ps1` (pure-.NET deterministic `.nupkg` normalization) and `scripts/verify.ps1` (9 full verification gates mirroring `scripts/verify-all.sh`).

## Consequences

- **Zero Breaking Changes**: `Maguire.Abstractions 1.0.0`, `Maguire.Sdk 1.0.0`, `RemoteMaguireClient`, `F01`–`F06`, `M01`–`M02`, `Q05`, and all `Maguire.Platform` integrations remain 100% source- and protocol-compatible.
- **Strictly 30 `.csproj` Invariant**: All additions reside within existing assemblies; `Directory.Packages.props` and `packages.lock.json` remain unchanged.
- **Rollback**: Additive Schema V11 columns/tables (`cluster.placement_reservation`, `assets.download_checkpoint.version`, `frontier.segment_read_lease.lease_until_utc`, `events.inbox.{status,processing_epoch,lease_until_utc}`) are backward-compatible with existing Schema V11 binaries; `RequirePersistentMasterKey` and `AllowedArtifactRoots` default cleanly for local/dev compatibility while enabled explicitly in production deployment manifests.
