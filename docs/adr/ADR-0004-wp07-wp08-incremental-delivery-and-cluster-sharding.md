# ADR-0004: WP07–WP08 4-Layer Incremental Engine, Transactional Delivery, Broker Adapters, and Cluster Sharding/Rebalance (Schema V4)

- **Status**: Accepted
- **Date**: 2026-12-17
- **Work Packages**: WP07, WP08
- **References**: `TECHNICAL-SPEC.md` §5.2, §6.2.5, §11.1–11.3, §12.2–12.6, §15.6–15.9, §16; `docs/evidence/TECH-STACK-AUDIT.md` (A01, A05, A08)

## Context

WP07 introduces the 4-layer incremental collection engine (`P16`), transactional outbox/inbox/webhook delivery (`R08`), and production coordination/messaging adapters for Redis (`StackExchange.Redis`), RabbitMQ (`RabbitMQ.Client`), and Kafka (`Confluent.Kafka`).

WP08 introduces the cluster routing, placement, and multi-coordinator partition rebalance engine (`ShardRouter`, `PlacementEngine`, `RebalanceCoordinator`, `CrossShardTransferCoordinator`), PostgreSQL 16 `PostgresClusterCoordinator`, partition-epoch fenced frontier claim/commit enforcement (`R15`), and physical multi-shard durable child task transfer (`§5.2`, `§12.6`).

## Decision

1. **New Public Ports (`src/Maguire.Abstractions/Ports/`)**:
   - `IIncrementalStateStore.cs`: `HttpValidatorCacheKey`, `HttpValidatorEntry`, `EntityUpsertRequest`, `EntityUpsertOutcome`, `EntityStateRecord`, `EntityHistoryRecord`, and `IIncrementalStateStore` for scoped Layer 2 HTTP validator caching and atomic Layer 4 conditional entity state/history/outbox upsert (`P16`).
   - `IDeliveryPorts.cs`: `OutboxDeliveryState`, `OutboxEventRecord`, `SubscriptionKind`, `DeliverySubscription`, `DeliveryAttemptStatus`, `DeliveryAttemptRecord`, `DeliveryMessage`, `DeliveryResult`, `IOutboxStore`, `IInboxStore`, `ISubscriptionStore`, and `IDeliveryTransport` (`R08`).
   - `IClusterShardingPorts.cs`: `BucketMigrationState`, `ShardRouteEntry`, `ShardRouteManifest`, `RebalanceOperationRecord`, `ShardTransferStatus`, `ShardTransferRecord`, `WorkerCapabilityProfile`, `PlacementReservation`, `IClusterRebalanceStore`, `ICrossShardTransferStore`, and `IPartitionFencedFrontierStore` (`R15`, `§5.2`, `§12.3–12.6`).
   - Existing `IFrontierStore`, `IRunStore`, `IClusterCoordinator`, and `IQuotaGrantAuthority` signatures remain 100% backwards-compatible.

2. **Authoritative Persistence Schema V4 (`PostgresDatabaseMigrator` & `SqliteDatabaseMigrator`)**:
   - Increment `CurrentSchemaVersion` from `3` to `4`.
   - Add incremental tables: `runtime.http_validator_cache`, `runtime.entity_state`, `runtime.entity_history` (and SQLite WAL equivalents `runtime_http_validator_cache`, `runtime_entity_state`, `runtime_entity_history`).
   - Add delivery tables: `events.inbox`, `events.subscription`, `events.delivery`, plus `last_error` / `updated_at` columns on `events.outbox` (and SQLite WAL equivalents `events_inbox`, `events_subscription`, `events_delivery`, `events_outbox`).
   - Add cluster/sharding tables: `cluster.rebalance`, `cluster.route_manifest`, `frontier.shard_transfer`, `frontier.shard_transfer_inbox` (and SQLite WAL equivalents `cluster_rebalance`, `cluster_route_manifest`, `frontier_shard_transfer`, `frontier_shard_transfer_inbox`).
   - Update `GetRunProgressAsync` and `TryFinalizeRunAsync` in both PostgreSQL and SQLite frontier stores to count pending rows in `frontier.shard_transfer` / `frontier_shard_transfer` (`TransferPending`), preventing premature Run finalization while cross-shard child tasks remain in transit (`§5.2`).

3. **Adapter Seam Contracts (Redis, RabbitMQ, Kafka)**:
   - `Maguire.Coordination.Redis` (`StackExchange.Redis 3.5.15`): `RedisQuotaAndCacheAdapter` executes atomic multi-scope Lua scripts under a single Redis Cluster hash-slot tag `{maguire:quota:<domain>}`, enforces `FrozenInFlight` on TTL sweep, and enforces conservative recovery freeze on restart. Exposes `IRedisQuotaDatabase` around `IConnectionMultiplexer` so cluster hash-slot validation and Lua semantics are contract-tested deterministically without requiring a live Redis daemon.
   - `Maguire.Messaging.RabbitMq` (`RabbitMQ.Client 7.3.1`): `RabbitMqDeliveryTransport` and `RabbitMqInboxConsumer` use publisher confirms + `Mandatory = true` + `BasicReturnAsync` rejection (`R08`), persistent delivery mode, bounded `BasicQosAsync` prefetch, and manual `BasicAckAsync` strictly after `InboxProcessor` commits. Exposes `IRabbitMqChannelSession` around `IChannel`.
   - `Maguire.Messaging.Kafka` (`Confluent.Kafka 2.16.0`): `KafkaEventStreamTransport` and `KafkaEventReplayConsumer` enforce `EnableIdempotence = true`, `Acks = Acks.All`, deterministic partition keys, `EnableAutoCommit = false` with explicit commit strictly after `InboxProcessor` persistence, and offset seek replay. Exposes `IKafkaProducerSession` / `IKafkaConsumerSession`.

4. **Dependency Matrix Compliance**:
   - `Maguire.Cluster` adds BCL-aligned `System.IO.Hashing` (`11.0.1`, already in `Directory.Packages.props`) for deterministic `XxHash3`/`XxHash64` virtual bucket and rendezvous hashing.
   - All 22 production project `ProjectReference` edges remain strictly unchanged (`Maguire.Abstractions` has 0 packages and 0 project references).

## Consequences

- `P16`, `R08`, and `R15` invariants are enforced by PostgreSQL 16 / SQLite WAL authoritative transactions rather than best-effort memory state.
- Multi-shard runs across independent physical PostgreSQL 16 databases maintain exact deduplication per canonical key owner and barrier-safe Run finalization.
