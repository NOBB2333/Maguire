# ADR-0015: Optional Host Production Adapters, Configuration Binding, MQ Missing-EventId DLQ Routing, gRPC Cluster Data-Plane & Two-Repository Split Preparation

- **Status**: Accepted
- **Date**: 2026-12-18
- **Work Packages**: Final Closure (`Q-05`, `Q-07`, `HostWiring` Optional Adapters, `appsettings.json` Binding, Two-Repository Split Prep)
- **References**: `AGENTS.md`; `docs/architecture/TECHNICAL-SPEC.md` §1.1, §2.1–2.4, §11.3, §12.2–12.5, §13.1, §13.5, §16; `docs/adr/ADR-0006-wp09b-open-control-api-grpc-and-schema-v6.md`; `docs/adr/ADR-0008-wp11-maguire-platform-architecture-and-sqlsugar.md`; `docs/evidence/first-principles-SKILL.md`

## Context

Three final source-level integration gaps and one repository-layout preparation remained prior to splitting `Maguire.Framework` and `Maguire.Platform` into two independent physical Git repositories:

1. **Host Configuration & Optional Production Adapters (`HostWiring` / `CliCommands`)**:
   `deploy/config/appsettings.sample.json` existed as a documentation sample, while `Maguire.Host` only parsed CLI flags and a few environment variables without `IConfiguration` JSON binding or `${ENV_VAR}` placeholder expansion, and unconditionally wired `LocalObjectStore`, DB/in-memory `IQuotaGrantAuthority`, and `WebhookDeliveryTransport` only — leaving `S3ObjectStore`, `RedisQuotaAndCacheAdapter`, `RabbitMqDeliveryTransport`, and `KafkaEventStreamTransport` un-wired in host startup.
2. **MQ Poison-Message EventId Fallback (`Q-05`, `P2`)**:
   `ConfluentKafkaConsumerSession.ConsumeAsync` defaulted missing/malformed `x-maguire-event-id` headers to `new EventId(1)`, and `RabbitMqChannelSession.StartConsumingAsync` fell back missing/non-positive `BasicProperties.MessageId` values to `ea.DeliveryTag + 1`. Under `IInboxStore` idempotency, unrelated messages missing a valid identifier collided with `EventId(1)` or delivery-tag offsets and were silently dropped or misprocessed.
3. **gRPC Cluster Data-Plane (`Q-07`, `P2`)**:
   `maguire_cluster.proto` (`MaguireClusterControl`) previously exposed only control-plane RPCs (`RegisterWorker`, `Heartbeat`, `AcquirePartition`, `RenewPartition`, `GetCapabilities`, `WatchRun`), requiring `Worker` roles to share direct DB connections rather than pulling/renewing/releasing/committing tasks over gRPC. Also, `Coordinator`-only hosts with `--grpc-port` did not bind the HTTP/2 gRPC listener.
4. **Physical Two-Repository Split (`Maguire.Framework` + `Maguire.Platform`)**:
   The Owner formally decided to split `Maguire.Framework` (30 `.csproj`) and `Maguire.Platform` (6 `.csproj`) into sibling physical Git repositories (`Maguire-V7/Maguire.Framework` and `Maguire-V7/Maguire.Platform`), requiring `SolutionArchitectureTests`, `PlatformSolutionArchitectureTests`, `PlatformLiveHostE2ETests.LocateBinaries()`, and `scripts/pack-sdk.sh` to work seamlessly across both co-located and split layouts.

## Decision

### 1. `IConfiguration` Binding, `${ENV_VAR}` Expansion & 4 Optional Host Adapters
- Introduce `HostConfigurationLoader.LoadLaunchConfig(string[] args, IReadOnlyDictionary<string, string?>? envOverride = null)` in `Maguire.Host`, loading `--config <path>` (or `MAGUIRE_CONFIG_FILE`, or optional `./appsettings.json`) via `ConfigurationBuilder` (`AddJsonFile` + `AddEnvironmentVariables`), expanding `${ENV_VAR}` string placeholders, and enforcing precedence: **explicit CLI flags > `MAGUIRE_*` environment variables > `appsettings.json` `"Maguire"` section > built-in defaults**.
- Refactor `HostWiring.ConfigureServices(...)` to bind `Observability` (`BoundedSerilogOptions` + `MinimumLevel`), `Security:ApiKeysEnvVar`, `PartitionCount`, `CoordinatorGrpcUrl`, `ObjectStorage`, `Redis`, and `Messaging` (`RabbitMq`, `Kafka`):
  1. `ObjectStorage:Provider == "S3"` (`--object-store s3`) registers `S3ObjectStore` (using `S3StorageProfile` and `BasicAWSCredentials` when keys are configured) as `IObjectStore` instead of `LocalObjectStore`.
  2. `Redis:Enabled == true` or non-empty `Redis:ConnectionString` (`--redis <conn>`) registers `IConnectionMultiplexer` (`AbortOnConnectFail = false`), `StackExchangeRedisQuotaDatabase`, and `RedisQuotaAndCacheAdapter` as `IQuotaGrantAuthority` and `IQuotaPolicyChangeNotifier`.
  3. `Messaging:RabbitMq:Enabled == true` (`--rabbitmq-host <host>`) registers a lazy non-blocking `IRabbitMqChannelSession` and `RabbitMqDeliveryTransport` as an `IDeliveryTransport` alongside `WebhookDeliveryTransport`.
  4. `Messaging:Kafka:Enabled == true` (`--kafka-brokers <brokers>`) registers `ConfluentKafkaProducerSession` (`EnableIdempotence = true`, `Acks = All`) and `KafkaEventStreamTransport` as an `IDeliveryTransport` alongside `WebhookDeliveryTransport`.

### 2. Fail-Closed Missing/Invalid `EventId` DLQ Routing (`Q-05`)
- **Kafka**: `KafkaConsumedRecord` carries `bool HasValidEventId = true`. `ConfluentKafkaConsumerSession.ConsumeAsync` parses `x-maguire-event-id` from either UTF-8 decimal string (`> 0`) or 8-byte little-endian `Int64` (`> 0`) without ever defaulting to `EventId(1)`; invalid/missing headers yield `default(EventId)` with `HasValidEventId = false`. `KafkaEventReplayConsumer.PollAndProcessOnceAsync` bypasses `IInboxStore` and `handler` when `!record.HasValidEventId || !record.EventId.IsValid`, immediately publishes to the configured DLQ topic with `"x-maguire-dlq-reason" = "missing_or_invalid_event_id"`, and commits the offset strictly after DLQ persistence confirms (failing closed without committing if no DLQ producer is configured or publish fails).
- **RabbitMQ**: `RabbitMqReceivedMessage` carries `bool HasValidEventId = true`. `RabbitMqChannelSession.StartConsumingAsync` inspects `BasicProperties.MessageId` and fallback header `x-maguire-event-id` for a strictly positive `Int64` without ever falling back to `DeliveryTag + 1`; missing/invalid identifiers set `HasValidEventId = false`. `RabbitMqInboxConsumer.HandleMessageAsync` immediately calls `NackAsync(deliveryTag, requeue: false)` (DLQ) without touching `IInboxStore` or invoking the handler.

### 3. gRPC Cluster Data-Plane (`Q-07`)
- Extend `src/Maguire.Hosting/Protos/maguire_cluster.proto` (`MaguireClusterControl`) with `PullTasks`, `RenewLeases`, `ReleaseTask`, and `CommitBatch` covering full `TaskSpec` fields (including `declarative_request_json` via `ClusterRequestSpecJsonCodec`), partition epoch fencing (`has_partition_fence`, `fenced_partition_id`, `fenced_owner_epoch`), `LeasedTask`, `LeaseRenewItem`/`LeaseRenewResult`, `ReleaseTask`, and `CommitBatch` (`accepted_task_ids`, `fenced_task_ids`, `rejected_task_ids`).
- Link `maguire_cluster.proto` into `Maguire.Cluster.csproj` (`GrpcServices="Client"`, `Access="Internal"`), keeping `Maguire.Cluster`'s sole `ProjectReference` to `Maguire.Abstractions` and zero new NuGet packages.
- Implement `GrpcClusterClient : IClusterCoordinator` and `GrpcRemoteFrontierDataPlane : IFrontierStore, IPartitionFencedFrontierStore` in `Maguire.Cluster`, and implement the 4 server RPCs in `MaguireClusterGrpcService` backed by `IFrontierStore` / `IPartitionFencedFrontierStore`.
- Update `HostWiring` so `Coordinator` (as well as `Api` and `All`) binds HTTP/2 gRPC when `--grpc-port` is configured, and `Worker` with `--coordinator-grpc` (`Maguire:CoordinatorGrpcUrl`) wires `GrpcClusterClient` + `GrpcRemoteFrontierDataPlane`.

### 4. Two-Repository Split Preparation
- Remove `Platform_Solution_Has_Strictly_Six_Projects_Matching_Spec_And_Zero_CrossSolution_ProjectReferences` from Framework `SolutionArchitectureTests.cs` so `Maguire.Framework` tests pass without `platform/` present, and add `PlatformSolutionArchitectureTests.cs` inside `Maguire.Platform.Tests`.
- Update `PlatformLiveHostE2ETests.LocateBinaries()` to locate `Maguire.Host.dll` across both ancestor directories and sibling `../Maguire.Framework` when `MAGUIRE_EXTERNAL_HOST_DLL` is unset.
- Update `scripts/pack-sdk.sh` default `FEED_DIR` resolution: `$2` > `../Maguire.Platform/.nuget-local` (if `../Maguire.Platform` exists) > `$REPO_ROOT/platform/.nuget-local` (if `$REPO_ROOT/platform` exists) > `$REPO_ROOT/artifacts/nuget`.

## Consequences

- `Maguire.Abstractions` and `Maguire.Sdk` public contracts and deterministic `.nupkg` artifacts remain unchanged.
- All 30 Framework projects and all 6 Platform projects continue restoring offline with `--locked-mode` and zero additional NuGet dependencies.
- Both co-located and split sibling repository layouts execute build, unit, integration, and live Platform E2E suites without manual overrides.
