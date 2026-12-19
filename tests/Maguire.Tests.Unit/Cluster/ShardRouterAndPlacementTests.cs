using System.Text;
using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Lifecycle;
using Maguire.Abstractions.Models;
using Maguire.Abstractions.Observability;
using Maguire.Abstractions.Ports;
using Maguire.Cluster;
using Maguire.Coordination.Redis;
using Maguire.Delivery;
using Maguire.Messaging.Kafka;
using Maguire.Messaging.RabbitMq;
using Xunit;

namespace Maguire.Tests.Unit.Cluster;

public sealed class ShardRouterAndPlacementTests
{
    [Fact]
    public void ShardRouter_Routes_DedupKeys_Deterministically_And_Rejects_Stale_Revision_And_Frozen_Buckets()
    {
        ShardRouteManifest v1 = ShardRouter.CreateUniformManifest(routeRevision: 1, virtualBucketCount: 1024, ["shard-0", "shard-1"]);
        ShardRouter router = new(v1);

        DedupScope scope = new(new TenantId("t1"), DedupScopeKind.Run, "100", "catalog", "public", "FetchDetail");
        byte[] keyBytes = Encoding.UTF8.GetBytes("SKU-0042");
        DedupKey dedupKey = new(scope, keyBytes, new UInt128(1234, 5678));

        ShardRouteDecision d1 = router.RouteDedupKey(dedupKey, expectedRouteRevision: 1);
        ShardRouteDecision d2 = router.RouteDedupKey(dedupKey, expectedRouteRevision: 1);

        Assert.Equal(d1.BucketId, d2.BucketId);
        Assert.Equal(d1.ShardId, d2.ShardId);
        Assert.InRange(d1.BucketId, 0, 1023);

        // Session affinity co-location
        ShardRouteDecision aff1 = router.RouteSessionAffinity(new TenantId("t1"), "auth-a", "sess-99");
        ShardRouteDecision aff2 = router.RouteSessionAffinity(new TenantId("t1"), "auth-a", "sess-99");
        Assert.Equal(aff1.BucketId, aff2.BucketId);

        // Hot-source spreading across sub-buckets
        HashSet<int> spreadBuckets = [];
        for (int i = 0; i < 64; i++)
        {
            spreadBuckets.Add(router.RouteHotSource(new TenantId("t1"), "hot-site", Encoding.UTF8.GetBytes($"item-{i}"), subBucketCount: 16).BucketId);
        }
        Assert.True(spreadBuckets.Count >= 8);

        // Freeze the target bucket in v2 and verify stale revision & frozen rejection
        Dictionary<int, ShardRouteEntry> bucketsV2 = new(v1.Buckets);
        bucketsV2[d1.BucketId] = new ShardRouteEntry(d1.BucketId, d1.ShardId, BucketMigrationState.Frozen, "shard-2");
        ShardRouteManifest v2 = new(2, 1024, bucketsV2, DateTimeOffset.UtcNow);
        router.UpdateManifest(v2);

        Assert.Throws<StaleRouteRevisionException>(() => router.RouteDedupKey(dedupKey, expectedRouteRevision: 1));
        Assert.Throws<StaleRouteRevisionException>(() => router.RouteDedupKey(dedupKey, expectedRouteRevision: 2));

        // 4096-bucket manifest works identically
        ShardRouteManifest m4096 = ShardRouter.CreateUniformManifest(1, 4096, ["shard-0", "shard-1", "shard-2", "shard-3"]);
        ShardRouter r4096 = new(m4096);
        Assert.InRange(r4096.RouteDedupKey(dedupKey).BucketId, 0, 4095);
    }

    [Fact]
    public void PlacementEngine_Rendezvous_Minimizes_Movement_And_Prevents_Concurrent_Oversubscription()
    {
        DateTimeOffset now = new(2026, 12, 17, 12, 0, 0, TimeSpan.Zero);
        FakeTimeProvider clock = new(now);
        PlacementEngine engine = new(heartbeatTtl: TimeSpan.FromSeconds(10), topK: 3, timeProvider: clock);
        SpiderVersionId spiderVer = new("Pkg.Catalog", "1.0.0", "sha256:abc");

        WorkerCapabilityProfile[] fourWorkers = Enumerable.Range(1, 4).Select(i => new WorkerCapabilityProfile(
            new WorkerIdentity(new WorkerId($"w-{i}"), 1),
            Zone: i <= 2 ? "zone-a" : "zone-b",
            Capabilities: new HashSet<string>(["http", "cpu"], StringComparer.Ordinal),
            PluginVersions: [spiderVer],
            AvailableSlots: 10,
            AvailableMemoryBytes: 1024 * 1024 * 1024,
            AvailableDiskBytes: 10L * 1024 * 1024 * 1024,
            FailureRate: 0.01,
            LocalityScore: 0.5,
            State: WorkerState.Active,
            LastSeenUtc: now,
            TelemetrySequence: 10)).ToArray();

        WorkerCapabilityProfile[] fiveWorkers = fourWorkers.Concat(
        [
            new WorkerCapabilityProfile(
                new WorkerIdentity(new WorkerId("w-5"), 1),
                "zone-b",
                new HashSet<string>(["http", "cpu"], StringComparer.Ordinal),
                [spiderVer],
                10,
                1024 * 1024 * 1024,
                10L * 1024 * 1024 * 1024,
                0.01,
                0.5,
                WorkerState.Active,
                now,
                10),
        ]).ToArray();

        int moved = 0;
        for (int k = 0; k < 500; k++)
        {
            PlacementRequirement req = new(spiderVer, new HashSet<string>(["http"]), 1, 1024, 1024, $"key-{k}");
            WorkerId before = engine.FilterAndScore(fourWorkers, req)[0].Worker.Worker.WorkerId;
            WorkerId after = engine.FilterAndScore(fiveWorkers, req)[0].Worker.Worker.WorkerId;
            if (before != after)
            {
                moved++;
            }
        }

        // Adding 1 node to 4 nodes in rendezvous hashing moves ~20% (strictly < 35%)
        Assert.InRange(moved, 40, 175);

        // Anti-oversubscription: worker has 2 slots; 4 concurrent Reserve attempts for 1 slot allow only 2!
        WorkerCapabilityProfile tightWorker = fourWorkers[0] with { AvailableSlots = 2 };
        PlacementRequirement tightReq = new(spiderVer, new HashSet<string>(["http"]), 1, 1024, 1024, "tight-key");

        (int Index, PlacementReservation? Reservation)[] reservations = Enumerable.Range(0, 4)
            .AsParallel()
            .Select(i => (i, engine.TryReserve([tightWorker], tightReq, TimeSpan.FromSeconds(5), $"op-{i}")))
            .ToArray();

        Assert.Equal(2, reservations.Count(static r => r.Reservation is not null));
        (int firstIdx, PlacementReservation? firstOrNull) = reservations.First(static r => r.Reservation is not null);
        PlacementReservation first = firstOrNull!;
        Assert.Null(engine.BindReservation(first.ReservationId, "wrong-op"));
        PlacementReservation? bound1 = engine.BindReservation(first.ReservationId, $"op-{firstIdx}");
        PlacementReservation? bound2 = engine.BindReservation(first.ReservationId, $"op-{firstIdx}");
        Assert.NotNull(bound1);
        Assert.True(bound1.IsBound);
        Assert.Equal(bound1, bound2);
    }

    [Fact]
    public async Task RedisQuotaAndCacheAdapter_Enforces_SingleSlot_Lua_FrozenInFlight_And_RestartFreeze()
    {
        FakeTimeProvider clock = new(new DateTimeOffset(2026, 12, 17, 12, 0, 0, TimeSpan.Zero));
        InMemoryRedisQuotaDatabase db = new();
        await using RedisQuotaAndCacheAdapter redis = new(db, new RedisQuotaOptions
        {
            HashSlotTag = "maguire:quota:prod",
            ConservativeRestartFreezeDuration = TimeSpan.FromSeconds(3),
            TimeProvider = clock,
        });

        ResourceScopeKey tenantScope = new(ResourceScopeKind.Tenant, "t1");
        ResourceScopeKey sourceScope = new(ResourceScopeKind.Source, "api-1");
        WorkerIdentity worker1 = new(new WorkerId("worker-1"), 1);

        // Validate Redis Cluster single hash-slot across all multi-scope keys
        IReadOnlyList<string> keys = redis.BuildAndValidateSingleSlotKeys(worker1.WorkerId, "grant-1", [tenantScope, sourceScope]);
        int slot = RedisClusterHashSlotValidator.EnsureSingleHashSlot(keys);
        Assert.InRange(slot, 0, 16383);
        Assert.Throws<InvalidOperationException>(() =>
            RedisClusterHashSlotValidator.EnsureSingleHashSlot(["{slotA}:k1", "{slotB}:k2"]));

        await redis.UpsertPolicyAsync(new ResourceQuotaPolicy(tenantScope, new PolicyRevision(1), 2, null, null), TestContext.Current.CancellationToken);
        await redis.UpsertPolicyAsync(new ResourceQuotaPolicy(sourceScope, new PolicyRevision(1), 2, null, null), TestContext.Current.CancellationToken);

        QuotaGrantReceipt g1 = await redis.TryAcquireGrantAsync(
            new QuotaGrantRequest(worker1, [tenantScope, sourceScope], 2, ConsumeRateTokens: false, GrantTtl: TimeSpan.FromSeconds(2), GrantId: "g1"),
            TestContext.Current.CancellationToken);
        Assert.Equal(2, g1.GrantedCount);

        // Partial + duplicate ReturnCreditsAsync must release strictly 1 slot and remain idempotent
        await redis.ReturnCreditsAsync("g1", worker1, completedCount: 1, unusedReturnedCount: 0, TestContext.Current.CancellationToken);
        await redis.ReturnCreditsAsync("g1", worker1, completedCount: 1, unusedReturnedCount: 0, TestContext.Current.CancellationToken);
        QuotaScopeOccupancy? occAfterReturn1 = await redis.GetScopeOccupancyAsync(sourceScope, TestContext.Current.CancellationToken);
        Assert.Equal(1, occAfterReturn1!.ActiveConcurrency);
        Assert.Equal(1, occAfterReturn1.AvailableConcurrency);

        // TTL expires -> SweepExpiredGrantsAsync moves remaining 1 slot to FrozenInFlight WITHOUT freeing availability!
        clock.Advance(TimeSpan.FromSeconds(3));
        int swept = await redis.SweepExpiredGrantsAsync(clock.GetUtcNow(), TestContext.Current.CancellationToken);
        Assert.Equal(1, swept);

        QuotaScopeOccupancy? occFrozen = await redis.GetScopeOccupancyAsync(sourceScope, TestContext.Current.CancellationToken);
        Assert.NotNull(occFrozen);
        Assert.Equal(0, occFrozen.ActiveConcurrency);
        Assert.Equal(1, occFrozen.FrozenConcurrency);
        Assert.Equal(1, occFrozen.AvailableConcurrency);

        // ConfirmWorkerStoppedAsync fences worker-1 incarnation 1 and reclaims frozen slot
        int reclaimed = await redis.ConfirmWorkerStoppedAsync(worker1, TestContext.Current.CancellationToken);
        Assert.Equal(1, reclaimed);
        QuotaScopeOccupancy? occReclaimed = await redis.GetScopeOccupancyAsync(sourceScope, TestContext.Current.CancellationToken);
        Assert.Equal(0, occReclaimed!.FrozenConcurrency);
        Assert.Equal(2, occReclaimed.AvailableConcurrency);

        // Late ReturnCreditsAsync after fence must be a safe no-op (never over-returning above MaxConcurrency)
        await redis.ReturnCreditsAsync("g1", worker1, completedCount: 2, unusedReturnedCount: 0, TestContext.Current.CancellationToken);
        QuotaScopeOccupancy? occAfterLateReturn = await redis.GetScopeOccupancyAsync(sourceScope, TestContext.Current.CancellationToken);
        Assert.Equal(0, occAfterLateReturn!.ActiveConcurrency);
        Assert.Equal(0, occAfterLateReturn.FrozenConcurrency);
        Assert.Equal(2, occAfterLateReturn.AvailableConcurrency);

        // Simulated Redis restart (sentinel wiped) -> enters conservative recovery freeze
        db.SimulateRedisRestart();
        QuotaGrantReceipt frozenOnRestart = await redis.TryAcquireGrantAsync(
            new QuotaGrantRequest(new WorkerIdentity(new WorkerId("worker-2"), 1), [tenantScope, sourceScope], 1, ConsumeRateTokens: false),
            TestContext.Current.CancellationToken);
        Assert.Equal(0, frozenOnRestart.GrantedCount);
        Assert.Equal(ResourceWaitReason.GrantUnavailable, frozenOnRestart.WaitReason);
    }

    [Fact]
    public async Task RabbitMq_Rejects_BasicReturn_And_Retries_ConfirmLoss_With_ManualAck_After_Inbox()
    {
        FakeRabbitMqChannelSession session = new();
        RabbitMqDeliveryTransport transport = new(session, defaultExchange: "maguire.events");
        InMemoryInboxStore inbox = new();
        RabbitMqInboxConsumer consumer = new(session, inbox, new RabbitMqInboxConsumerOptions { ConsumerId = "rmq-c1", PrefetchCount = 16 });

        DeliverySubscription sub = new("sub-rmq", new TenantId("t1"), SubscriptionKind.RabbitMq, "events.rk", null, null, true, DateTimeOffset.UtcNow);
        DeliveryMessage msg = new(new EventId(1001), new RunId(1), new GlobalTaskId(1), "entity.changed", Encoding.UTF8.GetBytes("{\"id\":1}"), DateTimeOffset.UtcNow);

        // 1. Unroutable BasicReturn must NOT report Delivered = true
        session.NextPublishBehavior = FakeRabbitMqBehavior.ReturnUnroutable;
        DeliveryResult unroutableRes = await transport.DeliverAsync(sub, msg, TestContext.Current.CancellationToken);
        Assert.False(unroutableRes.Delivered);
        Assert.Contains("BasicReturn", unroutableRes.ErrorMessage, StringComparison.Ordinal);

        // 2. Confirm lost after broker received message -> returns Delivered = false so Outbox retries, Inbox deduplicates
        session.NextPublishBehavior = FakeRabbitMqBehavior.DropConfirmAfterEnqueue;
        DeliveryResult confirmLost = await transport.DeliverAsync(sub, msg, TestContext.Current.CancellationToken);
        Assert.False(confirmLost.Delivered);

        session.NextPublishBehavior = FakeRabbitMqBehavior.Confirm;
        DeliveryResult confirmed = await transport.DeliverAsync(sub, msg, TestContext.Current.CancellationToken);
        Assert.True(confirmed.Delivered);

        int businessEffects = 0;
        await consumer.StartAsync("q.entity", async (received, ct) =>
        {
            await Task.Yield();
            businessEffects++;
        }, TestContext.Current.CancellationToken);

        Assert.Equal(16, session.PrefetchConfigured);
        await session.DeliverAllToConsumerAsync(TestContext.Current.CancellationToken);
        Assert.Equal(1, businessEffects);
        Assert.Equal(2, session.AckedTags.Count);

        // Permanent failure routes to DLQ via BasicNack(requeue: false)
        await consumer.HandleMessageAsync(
            new RabbitMqReceivedMessage(99, new EventId(1002), "entity.changed", msg.PayloadUtf8Json),
            (_, _) => throw new InvalidOperationException("poison"),
            TestContext.Current.CancellationToken);
        Assert.Contains((99UL, false), session.NackedTags);
    }

    [Fact]
    public async Task Kafka_Enforces_Idempotent_Producer_Manual_Offset_Commit_And_Replay_Seek()
    {
        FakeKafkaCluster cluster = new();
        using IKafkaProducerSession producer = new FakeKafkaProducerSession(cluster);
        using IKafkaConsumerSession consumerSession = new FakeKafkaConsumerSession(cluster);
        InMemoryInboxStore inbox = new();

        KafkaEventStreamTransport transport = new(producer);
        KafkaEventReplayConsumer replayConsumer = new(consumerSession, inbox, "kafka-c1");
        consumerSession.Subscribe("maguire.entity.changed");

        DeliverySubscription sub = new("sub-k", new TenantId("t1"), SubscriptionKind.Kafka, "maguire.entity.changed", null, null, true, DateTimeOffset.UtcNow);
        DeliveryMessage msg = new(new EventId(2001), new RunId(7), new GlobalTaskId(9), "entity.changed", Encoding.UTF8.GetBytes("{\"v\":1}"), DateTimeOffset.UtcNow, PartitionKey: "t1:SKU-7");

        DeliveryResult prodRes = await transport.DeliverAsync(sub, msg, TestContext.Current.CancellationToken);
        Assert.True(prodRes.Delivered);

        int sideEffects = 0;
        bool processed = await replayConsumer.PollAndProcessOnceAsync(
            TimeSpan.FromMilliseconds(50),
            (_, _) =>
            {
                sideEffects++;
                return ValueTask.CompletedTask;
            },
            TestContext.Current.CancellationToken);

        Assert.True(processed);
        Assert.Equal(1, sideEffects);
        Assert.Equal(1, cluster.CommittedOffset);

        // Seek back to offset 0 for replay -> Inbox deduplicates so sideEffects stays 1!
        await replayConsumer.SeekForReplayAsync("maguire.entity.changed", 0, 0, TestContext.Current.CancellationToken);
        bool replayed = await replayConsumer.PollAndProcessOnceAsync(
            TimeSpan.FromMilliseconds(50),
            (_, _) =>
            {
                sideEffects++;
                return ValueTask.CompletedTask;
            },
            TestContext.Current.CancellationToken);
        Assert.True(replayed);
        Assert.Equal(1, sideEffects);
    }

    private sealed class FakeTimeProvider(DateTimeOffset start) : TimeProvider
    {
        private DateTimeOffset _now = start;
        public override DateTimeOffset GetUtcNow() => _now;
        public void Advance(TimeSpan delta) => _now += delta;
    }

    private sealed class InMemoryInboxStore : IInboxStore
    {
        private readonly HashSet<(string Consumer, long EventId)> _seen = [];

        public ValueTask<bool> TryExecuteIdempotentAsync(string consumerId, EventId eventId, Func<CancellationToken, ValueTask> handler, CancellationToken ct = default)
        {
            if (!_seen.Add((consumerId, eventId.Value)))
            {
                return ValueTask.FromResult(false);
            }

            return AwaitAndReturnTrue(handler, ct);
        }

        private static async ValueTask<bool> AwaitAndReturnTrue(Func<CancellationToken, ValueTask> handler, CancellationToken ct)
        {
            await handler(ct).ConfigureAwait(false);
            return true;
        }

        public ValueTask<bool> HasProcessedAsync(string consumerId, EventId eventId, CancellationToken ct = default) =>
            ValueTask.FromResult(_seen.Contains((consumerId, eventId.Value)));
    }

    private sealed class InMemoryRedisQuotaDatabase : IRedisQuotaDatabase
    {
        private readonly Lock _gate = new();
        private bool _sentinelExists;
        private readonly Dictionary<ResourceScopeKey, (ResourceQuotaPolicy Policy, int Active, int Frozen)> _policies = new();
        private readonly Dictionary<string, (WorkerIdentity Worker, IReadOnlyList<ResourceScopeKey> Scopes, int Granted, int Settled, int CompletedSettled, int UnusedSettled, DateTimeOffset Expires, QuotaGrantState State)> _grants = new();
        private readonly Dictionary<string, long> _fenced = new();

        public void SimulateRedisRestart()
        {
            using (_gate.EnterScope())
            {
                _sentinelExists = false;
            }
        }

        public ValueTask<bool> EnsureSentinelAndCheckRestartAsync(string domainTag, string sentinelKey, DateTimeOffset utcNow, CancellationToken ct = default)
        {
            using (_gate.EnterScope())
            {
                bool existed = _sentinelExists;
                _sentinelExists = true;
                return ValueTask.FromResult(existed);
            }
        }

        public ValueTask<ResourcePolicySnapshot> UpsertPolicyAsync(string domainTag, ResourceQuotaPolicy policy, DateTimeOffset utcNow, CancellationToken ct = default)
        {
            using (_gate.EnterScope())
            {
                (int active, int frozen) = _policies.TryGetValue(policy.Scope, out var cur) ? (cur.Active, cur.Frozen) : (0, 0);
                _policies[policy.Scope] = (policy, active, frozen);
                int occ = active + frozen;
                return ValueTask.FromResult(new ResourcePolicySnapshot(policy, occ, Math.Max(0, policy.MaxConcurrency - occ), 0, ResourceWaitReason.None));
            }
        }

        public ValueTask<ResourcePolicySnapshot?> GetPolicySnapshotAsync(string domainTag, ResourceScopeKey scope, CancellationToken ct = default)
        {
            using (_gate.EnterScope())
            {
                if (!_policies.TryGetValue(scope, out var cur))
                {
                    return ValueTask.FromResult<ResourcePolicySnapshot?>(null);
                }

                int occ = cur.Active + cur.Frozen;
                return ValueTask.FromResult<ResourcePolicySnapshot?>(new ResourcePolicySnapshot(cur.Policy, occ, Math.Max(0, cur.Policy.MaxConcurrency - occ), 0, ResourceWaitReason.None));
            }
        }

        public ValueTask<QuotaScopeOccupancy?> GetScopeOccupancyAsync(string domainTag, ResourceScopeKey scope, DateTimeOffset utcNow, CancellationToken ct = default)
        {
            using (_gate.EnterScope())
            {
                if (!_policies.TryGetValue(scope, out var cur))
                {
                    return ValueTask.FromResult<QuotaScopeOccupancy?>(null);
                }

                return ValueTask.FromResult<QuotaScopeOccupancy?>(new QuotaScopeOccupancy(
                    scope, cur.Policy.Revision, cur.Policy.MaxConcurrency, cur.Policy.MaxRequestsPerSecond, cur.Policy.MaxBufferedBytes,
                    cur.Policy.State, cur.Active, cur.Frozen, Math.Max(0, cur.Policy.MaxConcurrency - cur.Active - cur.Frozen), null));
            }
        }

        public ValueTask<RedisLuaAcquireResult> ExecuteAcquireLuaAsync(string domainTag, IReadOnlyList<string> singleSlotKeys, QuotaGrantRequest request, string grantId, DateTimeOffset utcNow, DateTimeOffset expiresAtUtc, CancellationToken ct = default)
        {
            RedisClusterHashSlotValidator.EnsureSingleHashSlot(singleSlotKeys);
            using (_gate.EnterScope())
            {
                if (_fenced.TryGetValue(request.Worker.WorkerId.Value, out long fInc) && request.Worker.Incarnation <= fInc)
                {
                    return ValueTask.FromResult(new RedisLuaAcquireResult(false, 0, PolicyRevision.Zero, ResourceWaitReason.GrantUnavailable, QuotaGrantState.FrozenInFlight, null, null));
                }

                long minRev = long.MaxValue;
                foreach (ResourceScopeKey scope in request.Scopes)
                {
                    if (!_policies.TryGetValue(scope, out var cur))
                    {
                        return ValueTask.FromResult(new RedisLuaAcquireResult(false, 0, PolicyRevision.Zero, ResourceWaitReason.GrantUnavailable, QuotaGrantState.Active, null, null));
                    }

                    minRev = Math.Min(minRev, cur.Policy.Revision.Value);
                    if (cur.Active + cur.Frozen + request.RequestedCount > cur.Policy.MaxConcurrency)
                    {
                        return ValueTask.FromResult(new RedisLuaAcquireResult(false, 0, new PolicyRevision(minRev), ResourceWaitReason.SourceLimit, QuotaGrantState.Active, null, null));
                    }
                }

                foreach (ResourceScopeKey scope in request.Scopes)
                {
                    var cur = _policies[scope];
                    _policies[scope] = (cur.Policy, cur.Active + request.RequestedCount, cur.Frozen);
                }

                _grants[grantId] = (request.Worker, request.Scopes, request.RequestedCount, 0, 0, 0, expiresAtUtc, QuotaGrantState.Active);
                return ValueTask.FromResult(new RedisLuaAcquireResult(true, request.RequestedCount, new PolicyRevision(minRev), ResourceWaitReason.None, QuotaGrantState.Active, null, null));
            }
        }

        public ValueTask ReturnCreditsAsync(string domainTag, string grantId, WorkerIdentity worker, int completedCount, int unusedReturnedCount, CancellationToken ct = default)
        {
            using (_gate.EnterScope())
            {
                if (!_grants.TryGetValue(grantId, out var g) || g.Worker != worker)
                {
                    return ValueTask.CompletedTask;
                }

                if (g.State is not (QuotaGrantState.Active or QuotaGrantState.FrozenInFlight))
                {
                    return ValueTask.CompletedTask;
                }

                int reqCompleted = Math.Max(0, completedCount);
                int reqUnused = Math.Max(0, unusedReturnedCount);
                int newCompleted = Math.Max(g.CompletedSettled, reqCompleted);
                int newUnused = Math.Max(g.UnusedSettled, reqUnused);
                if (newCompleted + newUnused > g.Granted)
                {
                    newUnused = Math.Max(g.UnusedSettled, Math.Min(newUnused, g.Granted - newCompleted));
                    newCompleted = Math.Min(newCompleted, g.Granted - newUnused);
                }

                int totalTarget = Math.Min(g.Granted, newCompleted + newUnused);
                int apply = Math.Max(0, totalTarget - g.Settled);
                if (apply > 0)
                {
                    foreach (ResourceScopeKey scope in g.Scopes)
                    {
                        var cur = _policies[scope];
                        _policies[scope] = g.State == QuotaGrantState.Active
                            ? (cur.Policy, Math.Max(0, cur.Active - apply), cur.Frozen)
                            : (cur.Policy, cur.Active, Math.Max(0, cur.Frozen - apply));
                    }
                }

                QuotaGrantState nextState = totalTarget >= g.Granted ? QuotaGrantState.Completed : g.State;
                if (newCompleted != g.CompletedSettled || newUnused != g.UnusedSettled || totalTarget != g.Settled || nextState != g.State)
                {
                    _grants[grantId] = g with
                    {
                        Settled = totalTarget,
                        CompletedSettled = newCompleted,
                        UnusedSettled = newUnused,
                        State = nextState,
                    };
                }
                return ValueTask.CompletedTask;
            }
        }

        public ValueTask<int> SweepExpiredToFrozenAsync(string domainTag, DateTimeOffset utcNow, CancellationToken ct = default)
        {
            using (_gate.EnterScope())
            {
                int count = 0;
                foreach (string gid in _grants.Keys.ToArray())
                {
                    var g = _grants[gid];
                    if (g.State == QuotaGrantState.Active && g.Expires <= utcNow)
                    {
                        int rem = g.Granted - g.Settled;
                        foreach (ResourceScopeKey scope in g.Scopes)
                        {
                            var cur = _policies[scope];
                            _policies[scope] = (cur.Policy, Math.Max(0, cur.Active - rem), cur.Frozen + rem);
                        }

                        _grants[gid] = g with { State = QuotaGrantState.FrozenInFlight };
                        count++;
                    }
                }

                return ValueTask.FromResult(count);
            }
        }

        public ValueTask<int> ConfirmWorkerStoppedAsync(string domainTag, WorkerIdentity stoppedWorker, DateTimeOffset utcNow, CancellationToken ct = default)
        {
            using (_gate.EnterScope())
            {
                _fenced[stoppedWorker.WorkerId.Value] = stoppedWorker.Incarnation;
                int reclaimed = 0;
                foreach (string gid in _grants.Keys.ToArray())
                {
                    var g = _grants[gid];
                    if (g.Worker == stoppedWorker && g.State is QuotaGrantState.Active or QuotaGrantState.FrozenInFlight)
                    {
                        int rem = g.Granted - g.Settled;
                        foreach (ResourceScopeKey scope in g.Scopes)
                        {
                            var cur = _policies[scope];
                            if (g.State == QuotaGrantState.Active)
                            {
                                _policies[scope] = (cur.Policy, Math.Max(0, cur.Active - rem), cur.Frozen);
                            }
                            else
                            {
                                _policies[scope] = (cur.Policy, cur.Active, Math.Max(0, cur.Frozen - rem));
                            }
                        }

                        _grants[gid] = g with { State = QuotaGrantState.ReclaimedAfterFence };
                        reclaimed += rem;
                    }
                }

                return ValueTask.FromResult(reclaimed);
            }
        }

        public ValueTask PublishPolicyUpdatedAsync(string channelName, ResourceScopeKey scope, PolicyRevision revision, CancellationToken ct = default) => ValueTask.CompletedTask;
        public ValueTask SubscribePolicyUpdatedAsync(string channelName, Action<ResourceScopeKey, PolicyRevision> handler, CancellationToken ct = default) => ValueTask.CompletedTask;
        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }

    private enum FakeRabbitMqBehavior { Confirm, ReturnUnroutable, DropConfirmAfterEnqueue }

    private sealed class FakeRabbitMqChannelSession : IRabbitMqChannelSession
    {
        private readonly Queue<RabbitMqReceivedMessage> _queue = new();
        private Func<RabbitMqReceivedMessage, CancellationToken, ValueTask>? _handler;
        private ulong _tagCounter;

        public FakeRabbitMqBehavior NextPublishBehavior { get; set; } = FakeRabbitMqBehavior.Confirm;
        public ushort PrefetchConfigured { get; private set; }
        public List<ulong> AckedTags { get; } = [];
        public List<(ulong Tag, bool Requeue)> NackedTags { get; } = [];

        public ValueTask<RabbitMqPublishResult> PublishMandatoryAsync(string exchange, string routingKey, DeliveryMessage message, CancellationToken ct = default)
        {
            if (NextPublishBehavior == FakeRabbitMqBehavior.ReturnUnroutable)
            {
                return ValueTask.FromResult(new RabbitMqPublishResult(false, WasReturnedUnroutable: true, "BasicReturn (312): NO_ROUTE"));
            }

            _queue.Enqueue(new RabbitMqReceivedMessage(++_tagCounter, message.EventId, message.EventType, message.PayloadUtf8Json));
            if (NextPublishBehavior == FakeRabbitMqBehavior.DropConfirmAfterEnqueue)
            {
                return ValueTask.FromResult(new RabbitMqPublishResult(false, WasReturnedUnroutable: false, "Simulated publisher confirm timeout"));
            }

            return ValueTask.FromResult(new RabbitMqPublishResult(true, WasReturnedUnroutable: false));
        }

        public ValueTask SetPrefetchAsync(ushort prefetchCount, CancellationToken ct = default)
        {
            PrefetchConfigured = prefetchCount;
            return ValueTask.CompletedTask;
        }

        public ValueTask StartConsumingAsync(string queueName, Func<RabbitMqReceivedMessage, CancellationToken, ValueTask> onMessage, CancellationToken ct = default)
        {
            _handler = onMessage;
            return ValueTask.CompletedTask;
        }

        public async ValueTask DeliverAllToConsumerAsync(CancellationToken ct)
        {
            while (_queue.Count > 0)
            {
                await _handler!(_queue.Dequeue(), ct).ConfigureAwait(false);
            }
        }

        public ValueTask AckAsync(ulong deliveryTag, CancellationToken ct = default)
        {
            AckedTags.Add(deliveryTag);
            return ValueTask.CompletedTask;
        }

        public ValueTask NackAsync(ulong deliveryTag, bool requeue, CancellationToken ct = default)
        {
            NackedTags.Add((deliveryTag, requeue));
            return ValueTask.CompletedTask;
        }

        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }

    private sealed class FakeKafkaCluster
    {
        public List<KafkaConsumedRecord> Records { get; } = [];
        public long ReadCursor { get; set; }
        public long CommittedOffset { get; set; }
    }

    private sealed class FakeKafkaProducerSession(FakeKafkaCluster cluster) : IKafkaProducerSession
    {
        public bool IsIdempotentEnabled => true;
        public Confluent.Kafka.Acks ConfiguredAcks => Confluent.Kafka.Acks.All;

        public ValueTask<KafkaProduceReceipt> ProduceIdempotentAsync(string topic, string partitionKey, EventId eventId, string eventType, ReadOnlyMemory<byte> payloadUtf8Json, CancellationToken ct = default)
        {
            long offset = cluster.Records.Count;
            cluster.Records.Add(new KafkaConsumedRecord(topic, 0, offset, partitionKey, eventId, eventType, payloadUtf8Json));
            return ValueTask.FromResult(new KafkaProduceReceipt(true, 0, offset));
        }

        public void Dispose() { }
    }

    private sealed class FakeKafkaConsumerSession(FakeKafkaCluster cluster) : IKafkaConsumerSession
    {
        public bool IsAutoCommitEnabled => false;
        public void Subscribe(string topic) { }

        public ValueTask<KafkaConsumedRecord?> ConsumeAsync(TimeSpan timeout, CancellationToken ct = default)
        {
            if (cluster.ReadCursor >= cluster.Records.Count)
            {
                return ValueTask.FromResult<KafkaConsumedRecord?>(null);
            }

            KafkaConsumedRecord rec = cluster.Records[(int)cluster.ReadCursor++];
            return ValueTask.FromResult<KafkaConsumedRecord?>(rec);
        }

        public ValueTask CommitOffsetAsync(KafkaConsumedRecord record, CancellationToken ct = default)
        {
            cluster.CommittedOffset = record.Offset + 1;
            return ValueTask.CompletedTask;
        }

        public ValueTask SeekAsync(string topic, int partition, long offset, CancellationToken ct = default)
        {
            cluster.ReadCursor = offset;
            return ValueTask.CompletedTask;
        }

        public void Dispose() { }
    }
}
