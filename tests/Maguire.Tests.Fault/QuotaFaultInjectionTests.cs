using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Models;
using Maguire.Abstractions.Observability;
using Maguire.Abstractions.Ports;
using Maguire.Benchmarks.WorkloadServer;
using Maguire.Coordination.Redis;
using Maguire.Persistence.PostgreSql;
using Maguire.Runtime.Execution;
using Maguire.Runtime.Session;
using Maguire.Scheduling;
using Maguire.Transport.Http;
using Npgsql;
using Xunit;

namespace Maguire.Tests.Fault;

public sealed class QuotaFaultInjectionTests
{
    private sealed class EphemeralPgDb : IAsyncDisposable
    {
        private readonly string _adminConn;
        private readonly string _dbName;

        private EphemeralPgDb(string adminConn, string dbName, string connectionString)
        {
            _adminConn = adminConn;
            _dbName = dbName;
            ConnectionString = connectionString;
        }

        public string ConnectionString { get; }

        public static async ValueTask<EphemeralPgDb> CreateAsync(CancellationToken ct)
        {
            string adminConn = await TestPostgresServer.GetAdminConnectionStringAsync(ct).ConfigureAwait(false);
            string dbName = $"maguire_qfault_{Guid.NewGuid():N}"[..27];

            await using (NpgsqlConnection admin = new(adminConn))
            {
                await admin.OpenAsync(ct);
                await using NpgsqlCommand cmd = new($"""CREATE DATABASE "{dbName}";""", admin);
                await cmd.ExecuteNonQueryAsync(ct);
            }

            NpgsqlConnectionStringBuilder csb = new(adminConn) { Database = dbName };
            await PostgresDatabaseMigrator.MigrateAsync(csb.ConnectionString, ct);
            return new EphemeralPgDb(adminConn, dbName, csb.ConnectionString);
        }

        public async ValueTask DisposeAsync()
        {
            NpgsqlConnection.ClearAllPools();
            await using NpgsqlConnection admin = new(_adminConn);
            await admin.OpenAsync();
            await using NpgsqlCommand drop = new($"""DROP DATABASE IF EXISTS "{_dbName}" WITH (FORCE);""", admin);
            await drop.ExecuteNonQueryAsync();
        }
    }

    [Fact]
    public async Task A01_WorkerCrash_ExpiredGrant_Transitions_To_FrozenInFlight_Until_ConfirmWorkerStopped_Reclaims_And_Fences()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using EphemeralPgDb pg = await EphemeralPgDb.CreateAsync(ct);
        await using PostgresQuotaGrantAuthority authority = new(pg.ConnectionString);

        ResourceScopeKey globalScope = new(ResourceScopeKind.Global, "global");
        await authority.UpsertPolicyAsync(new ResourceQuotaPolicy(globalScope, new PolicyRevision(1), MaxConcurrency: 4, null, null), ct);

        WorkerIdentity worker1Inc1 = new(new WorkerId("worker-crash-1"), 1);
        WorkerIdentity worker2Inc1 = new(new WorkerId("worker-healthy-2"), 1);

        // Worker 1 acquires all 4 slots with short 150ms TTL and crashes without returning them.
        QuotaGrantReceipt w1Grant = await authority.TryAcquireGrantAsync(new QuotaGrantRequest(
            worker1Inc1,
            [globalScope],
            RequestedCount: 4,
            ConsumeRateTokens: false,
            GrantTtl: TimeSpan.FromMilliseconds(150)), ct);
        Assert.Equal(4, w1Grant.GrantedCount);

        // Sweep after TTL expiry (anchored to authoritative PG ExpiresAtUtc so host/Docker clock skew never flakes):
        // slots MUST move to FrozenInFlight, NOT back to Available!
        int swept = await authority.SweepExpiredGrantsAsync(w1Grant.ExpiresAtUtc.AddMilliseconds(50), ct);
        Assert.Equal(1, swept);

        QuotaScopeOccupancy? frozenOcc = await authority.GetScopeOccupancyAsync(globalScope, ct);
        Assert.NotNull(frozenOcc);
        Assert.Equal(0, frozenOcc.ActiveConcurrency);
        Assert.Equal(4, frozenOcc.FrozenConcurrency);
        Assert.Equal(0, frozenOcc.AvailableConcurrency);

        // Worker 2 CANNOT acquire any of those 4 frozen slots while Worker 1's requests might still be in flight!
        QuotaGrantReceipt blockedW2 = await authority.TryAcquireGrantAsync(new QuotaGrantRequest(
            worker2Inc1,
            [globalScope],
            RequestedCount: 1,
            ConsumeRateTokens: false), ct);
        Assert.Equal(0, blockedW2.GrantedCount);
        Assert.Equal(ResourceWaitReason.GlobalLimit, blockedW2.WaitReason);

        // Confirm Worker 1 incarnation 1 has truly stopped: fences incarnation 1 and reclaims frozen slots.
        int reclaimed = await authority.ConfirmWorkerStoppedAsync(worker1Inc1, ct);
        Assert.Equal(1, reclaimed);

        QuotaScopeOccupancy? reclaimedOcc = await authority.GetScopeOccupancyAsync(globalScope, ct);
        Assert.NotNull(reclaimedOcc);
        Assert.Equal(0, reclaimedOcc.ActiveConcurrency);
        Assert.Equal(0, reclaimedOcc.FrozenConcurrency);
        Assert.Equal(4, reclaimedOcc.AvailableConcurrency);

        // Worker 2 now acquires permits normally.
        QuotaGrantReceipt w2Grant = await authority.TryAcquireGrantAsync(new QuotaGrantRequest(
            worker2Inc1,
            [globalScope],
            RequestedCount: 2,
            ConsumeRateTokens: false), ct);
        Assert.Equal(2, w2Grant.GrantedCount);

        // Any late grant or return attempt from stale worker1 incarnation 1 MUST be fenced out without corrupting occupancy!
        QuotaGrantReceipt staleAcquire = await authority.TryAcquireGrantAsync(new QuotaGrantRequest(
            worker1Inc1,
            [globalScope],
            RequestedCount: 1,
            ConsumeRateTokens: false), ct);
        Assert.Equal(0, staleAcquire.GrantedCount);
        Assert.Equal(ResourceWaitReason.GrantUnavailable, staleAcquire.WaitReason);

        await authority.ReturnCreditsAsync(w1Grant.GrantId, worker1Inc1, completedCount: 4, unusedReturnedCount: 0, ct);
        QuotaScopeOccupancy? afterStaleReturn = await authority.GetScopeOccupancyAsync(globalScope, ct);
        Assert.Equal(2, afterStaleReturn!.ActiveConcurrency);
        Assert.Equal(2, afterStaleReturn.AvailableConcurrency);
    }

    [Fact]
    public async Task A08_AuthorityPartition_Allows_Valid_Local_Credits_Then_Fails_Closed_With_GrantUnavailable()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using EphemeralPgDb pg = await EphemeralPgDb.CreateAsync(ct);
        await using PostgresQuotaGrantAuthority pgAuthority = new(pg.ConnectionString);
        FaultyAuthorityWrapper faultyAuthority = new(pgAuthority);

        ResourceScopeKey globalScope = new(ResourceScopeKind.Global, "global");
        await pgAuthority.UpsertPolicyAsync(new ResourceQuotaPolicy(globalScope, new PolicyRevision(1), MaxConcurrency: 10, null, null), ct);

        WorkerIdentity worker = new(new WorkerId("worker-partition"), 1);
        await using ClusterResourceGovernor governor = new(worker, faultyAuthority, new ClusterResourceGovernorOptions
        {
            GrantBatchSize = 3,
            GrantTtl = TimeSpan.FromSeconds(30),
        });

        HttpAdmissionRequest request = new(
            new TenantId("t-part"),
            new SolutionId("s-part"),
            new SpiderId("sp-part"),
            new RunId(1),
            RequestTarget.ForSource("part-src", "http://127.0.0.1/item"),
            worker,
            EstimatedResponseBytes: 0,
            ConsumeRateToken: true);

        // Acquire 1st permit from PG (batch of 3 -> 2 valid unexpired credits cached locally).
        IResourcePermit p1 = await governor.AcquireHttpPermitAsync(request, ct);
        Assert.Equal(2, governor.CachedUnusedCreditCount);

        // Simulate network partition to PostgreSQL authority!
        faultyAuthority.Partitioned = true;

        // 2nd and 3rd permits spend the already-held valid unexpired local credits (A08).
        IResourcePermit p2 = await governor.AcquireHttpPermitAsync(request, ct);
        IResourcePermit p3 = await governor.AcquireHttpPermitAsync(request, ct);
        Assert.Equal(0, governor.CachedUnusedCreditCount);

        // 4th permit has 0 local credits left and authority is partitioned -> MUST fail closed with GrantUnavailable!
        QuotaAdmissionException ex = await Assert.ThrowsAsync<QuotaAdmissionException>(async () =>
            await governor.AcquireHttpPermitAsync(request, ct));
        Assert.Equal(ResourceWaitReason.GrantUnavailable, ex.WaitReason);

        await p1.DisposeAsync();
        await p2.DisposeAsync();
        await p3.DisposeAsync();
    }

    private sealed class FixedTimeProvider(DateTimeOffset fixedUtc) : TimeProvider
    {
        public override DateTimeOffset GetUtcNow() => fixedUtc;
    }

    [Fact]
    public async Task RateToken_NonRefund_On_503_And_Idempotent_DoubleReturn_Never_OverIncrements_Postgres16()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        FixedTimeProvider fixedClock = new(new DateTimeOffset(2026, 6, 1, 0, 0, 0, TimeSpan.Zero));
        await using EphemeralPgDb pg = await EphemeralPgDb.CreateAsync(ct);
        await using PostgresQuotaGrantAuthority authority = new(
            pg.ConnectionString,
            new PostgresQuotaGrantAuthorityOptions { TimeProvider = fixedClock });
        await using SyntheticWorkloadServer server = await SyntheticWorkloadServer.StartAsync(ct: ct);

        ResourceScopeKey globalScope = new(ResourceScopeKind.Global, "global");
        ResourceScopeKey sourceScope = new(ResourceScopeKind.Source, "flaky-src");
        await authority.UpsertPolicyAsync(new ResourceQuotaPolicy(globalScope, new PolicyRevision(1), MaxConcurrency: 4, null, null), ct);
        await authority.UpsertPolicyAsync(new ResourceQuotaPolicy(sourceScope, new PolicyRevision(1), MaxConcurrency: 2, MaxRequestsPerSecond: 2.0, null), ct);

        WorkerIdentity worker = new(new WorkerId("worker-rate"), 1);
        await using ClusterResourceGovernor governor = new(worker, authority, new ClusterResourceGovernorOptions
        {
            GrantBatchSize = 1,
            TimeProvider = fixedClock,
        });

        using HttpTransport transport = new(new HttpTransportOptions(), new EndpointSecurityValidator(new EndpointSecurityPolicy
        {
            AllowedLoopbackAuthorities = new HashSet<string>([server.Authority], StringComparer.OrdinalIgnoreCase),
        }));

        RequestExecutor executor = new(governor, new InMemorySessionManager(), transport, options: new RequestExecutorOptions
        {
            DefaultBaseUri = server.BaseUri,
        });

        RequestTarget target = RequestTarget.ForSource("flaky-src", $"{server.BaseUri}api/flaky/rate-503?failures=1");
        RequestSpec spec = new(
            "GET",
            new Uri($"{server.BaseUri}api/flaky/rate-503?failures=1"),
            target,
            retryPolicy: new RetryPolicy(3, TimeSpan.FromMilliseconds(5), TimeSpan.FromMilliseconds(20)));

        RequestExecutionContext ctx = new(
            new TenantId("t-rate"),
            new SolutionId("s-rate"),
            new SpiderId("sp-rate"),
            new SpiderVersionId("Rate.Pkg", "1.0.0", "sha256:rate"),
            new RunId(1),
            new GlobalTaskId(1),
            new AttemptEpoch(1),
            worker,
            null,
            ct);

        await using (TransportResponse resp = await executor.ExecuteAsync(ctx, spec, ct))
        {
            Assert.Equal(200, resp.Metadata.StatusCode);
        }

        await governor.FlushSettlementsAsync(ct);

        // Concurrency released back to 2/2, while BOTH physical attempts (503 + 200) consumed 2 rate tokens with NO refund!
        Assert.Equal(2L, server.Stats.RequestsByPath["/api/flaky/rate-503"]);
        QuotaScopeOccupancy? occ = await authority.GetScopeOccupancyAsync(sourceScope, ct);
        Assert.NotNull(occ);
        Assert.Equal(0, occ.ActiveConcurrency);
        Assert.Equal(2, occ.AvailableConcurrency);
        Assert.Equal(0.0, occ.AvailableRateTokens);

        // Verify double-Dispose on permit AND double ReturnCreditsAsync never double-increment available concurrency.
        QuotaGrantReceipt manualGrant = await authority.TryAcquireGrantAsync(new QuotaGrantRequest(
            worker,
            [globalScope],
            RequestedCount: 1,
            ConsumeRateTokens: false), ct);
        Assert.Equal(1, manualGrant.GrantedCount);

        await authority.ReturnCreditsAsync(manualGrant.GrantId, worker, completedCount: 1, unusedReturnedCount: 0, ct);
        await authority.ReturnCreditsAsync(manualGrant.GrantId, worker, completedCount: 1, unusedReturnedCount: 0, ct);

        QuotaScopeOccupancy? globalOcc = await authority.GetScopeOccupancyAsync(globalScope, ct);
        Assert.Equal(0, globalOcc!.ActiveConcurrency);
        Assert.Equal(4, globalOcc.AvailableConcurrency);

        // Also verify double Dispose + DisposeAsync on governor-issued permit.
        IResourcePermit permit = await governor.AcquireHttpPermitAsync(new HttpAdmissionRequest(
            new TenantId("t-rate"),
            new SolutionId("s-rate"),
            new SpiderId("sp-rate"),
            new RunId(1),
            RequestTarget.ForSource("no-rate-src", $"{server.BaseUri}healthz"),
            worker,
            ConsumeRateToken: false), ct);
        permit.Dispose();
        permit.Dispose();
        await permit.DisposeAsync();
        await governor.FlushSettlementsAsync(ct);

        QuotaScopeOccupancy? afterDoubleDispose = await authority.GetScopeOccupancyAsync(globalScope, ct);
        Assert.Equal(0, afterDoubleDispose!.ActiveConcurrency);
        Assert.Equal(4, afterDoubleDispose.AvailableConcurrency);
    }

    [Fact]
    public async Task Q10_SharedContract_Postgres16_And_RedisQuotaAdapter_CumulativeSettlement_Parity()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        FixedTimeProvider clock = new(new DateTimeOffset(2026, 6, 1, 12, 0, 0, TimeSpan.Zero));

        await using EphemeralPgDb pg = await EphemeralPgDb.CreateAsync(ct);
        await using PostgresQuotaGrantAuthority pgAuthority = new(
            pg.ConnectionString,
            new PostgresQuotaGrantAuthorityOptions { TimeProvider = clock });

        ContractRedisQuotaDatabase redisDb = new();
        await using RedisQuotaAndCacheAdapter redisAuthority = new(
            redisDb,
            new RedisQuotaOptions { TimeProvider = clock });

        await RunCumulativeSettlementContractAsync(pgAuthority, clock, ct);
        await RunCumulativeSettlementContractAsync(redisAuthority, clock, ct);
    }

    private static async Task RunCumulativeSettlementContractAsync(
        IQuotaGrantAuthority authority,
        FixedTimeProvider clock,
        CancellationToken ct)
    {
        ResourceScopeKey globalScope = new(ResourceScopeKind.Global, "global");
        await authority.UpsertPolicyAsync(
            new ResourceQuotaPolicy(globalScope, new PolicyRevision(1), MaxConcurrency: 3, null, null),
            ct);

        WorkerIdentity worker1Inc1 = new(new WorkerId("worker-contract-1"), 1);
        WorkerIdentity worker1WrongInc = new(new WorkerId("worker-contract-1"), 2);
        WorkerIdentity worker2 = new(new WorkerId("worker-contract-2"), 1);

        // 1. Duplicate + out-of-order cumulative settlement: (1,0) -> (1,0) -> (2,0) -> (1,0)
        QuotaGrantReceipt g1 = await authority.TryAcquireGrantAsync(new QuotaGrantRequest(
            worker1Inc1,
            [globalScope],
            RequestedCount: 3,
            ConsumeRateTokens: false,
            GrantTtl: TimeSpan.FromSeconds(10)), ct);
        Assert.Equal(3, g1.GrantedCount);

        await authority.ReturnCreditsAsync(g1.GrantId, worker1Inc1, completedCount: 1, unusedReturnedCount: 0, ct);
        QuotaScopeOccupancy? occ = await authority.GetScopeOccupancyAsync(globalScope, ct);
        Assert.Equal(2, occ!.ActiveConcurrency);
        Assert.Equal(1, occ.AvailableConcurrency);

        await authority.ReturnCreditsAsync(g1.GrantId, worker1Inc1, completedCount: 1, unusedReturnedCount: 0, ct);
        occ = await authority.GetScopeOccupancyAsync(globalScope, ct);
        Assert.Equal(2, occ!.ActiveConcurrency);

        await authority.ReturnCreditsAsync(g1.GrantId, worker1Inc1, completedCount: 2, unusedReturnedCount: 0, ct);
        occ = await authority.GetScopeOccupancyAsync(globalScope, ct);
        Assert.Equal(1, occ!.ActiveConcurrency);

        await authority.ReturnCreditsAsync(g1.GrantId, worker1Inc1, completedCount: 1, unusedReturnedCount: 0, ct);
        occ = await authority.GetScopeOccupancyAsync(globalScope, ct);
        Assert.Equal(1, occ!.ActiveConcurrency);

        // 2. Wrong worker or wrong incarnation must be rejected
        await authority.ReturnCreditsAsync(g1.GrantId, worker2, completedCount: 3, unusedReturnedCount: 0, ct);
        await authority.ReturnCreditsAsync(g1.GrantId, worker1WrongInc, completedCount: 3, unusedReturnedCount: 0, ct);
        occ = await authority.GetScopeOccupancyAsync(globalScope, ct);
        Assert.Equal(1, occ!.ActiveConcurrency);

        // 3. Complete via unused credit (2, 1) and verify late duplicate is idempotent
        await authority.ReturnCreditsAsync(g1.GrantId, worker1Inc1, completedCount: 2, unusedReturnedCount: 1, ct);
        occ = await authority.GetScopeOccupancyAsync(globalScope, ct);
        Assert.Equal(0, occ!.ActiveConcurrency);
        Assert.Equal(3, occ.AvailableConcurrency);

        await authority.ReturnCreditsAsync(g1.GrantId, worker1Inc1, completedCount: 3, unusedReturnedCount: 0, ct);
        occ = await authority.GetScopeOccupancyAsync(globalScope, ct);
        Assert.Equal(0, occ!.ActiveConcurrency);
        Assert.Equal(3, occ.AvailableConcurrency);

        // 4. Freeze-then-return: sweep expired grant to FrozenInFlight, then settle cumulatively
        QuotaGrantReceipt g2 = await authority.TryAcquireGrantAsync(new QuotaGrantRequest(
            worker1Inc1,
            [globalScope],
            RequestedCount: 3,
            ConsumeRateTokens: false,
            GrantTtl: TimeSpan.FromMilliseconds(50)), ct);
        Assert.Equal(3, g2.GrantedCount);

        int swept = await authority.SweepExpiredGrantsAsync(clock.GetUtcNow().AddSeconds(1), ct);
        Assert.Equal(1, swept);

        occ = await authority.GetScopeOccupancyAsync(globalScope, ct);
        Assert.Equal(0, occ!.ActiveConcurrency);
        Assert.Equal(3, occ.FrozenConcurrency);
        Assert.Equal(0, occ.AvailableConcurrency);

        await authority.ReturnCreditsAsync(g2.GrantId, worker1Inc1, completedCount: 1, unusedReturnedCount: 0, ct);
        await authority.ReturnCreditsAsync(g2.GrantId, worker1Inc1, completedCount: 1, unusedReturnedCount: 0, ct);
        occ = await authority.GetScopeOccupancyAsync(globalScope, ct);
        Assert.Equal(2, occ!.FrozenConcurrency);
        Assert.Equal(1, occ.AvailableConcurrency);

        await authority.ReturnCreditsAsync(g2.GrantId, worker1Inc1, completedCount: 3, unusedReturnedCount: 0, ct);
        occ = await authority.GetScopeOccupancyAsync(globalScope, ct);
        Assert.Equal(0, occ!.FrozenConcurrency);
        Assert.Equal(3, occ.AvailableConcurrency);

        // 5. Incarnation fence reclaim + rejection of stale incarnation
        QuotaGrantReceipt g3 = await authority.TryAcquireGrantAsync(new QuotaGrantRequest(
            worker1Inc1,
            [globalScope],
            RequestedCount: 3,
            ConsumeRateTokens: false,
            GrantTtl: TimeSpan.FromSeconds(10)), ct);
        Assert.Equal(3, g3.GrantedCount);

        int reclaimed = await authority.ConfirmWorkerStoppedAsync(worker1Inc1, ct);
        Assert.True(reclaimed >= 1);

        occ = await authority.GetScopeOccupancyAsync(globalScope, ct);
        Assert.Equal(0, occ!.ActiveConcurrency);
        Assert.Equal(0, occ.FrozenConcurrency);
        Assert.Equal(3, occ.AvailableConcurrency);

        await authority.ReturnCreditsAsync(g3.GrantId, worker1Inc1, completedCount: 3, unusedReturnedCount: 0, ct);
        occ = await authority.GetScopeOccupancyAsync(globalScope, ct);
        Assert.Equal(0, occ!.ActiveConcurrency);
        Assert.Equal(3, occ.AvailableConcurrency);

        QuotaGrantReceipt fencedAcquire = await authority.TryAcquireGrantAsync(new QuotaGrantRequest(
            worker1Inc1,
            [globalScope],
            RequestedCount: 1,
            ConsumeRateTokens: false), ct);
        Assert.Equal(0, fencedAcquire.GrantedCount);
        Assert.Equal(ResourceWaitReason.GrantUnavailable, fencedAcquire.WaitReason);

        QuotaGrantReceipt w2Acquire = await authority.TryAcquireGrantAsync(new QuotaGrantRequest(
            worker2,
            [globalScope],
            RequestedCount: 1,
            ConsumeRateTokens: false), ct);
        Assert.Equal(1, w2Acquire.GrantedCount);
    }

    private sealed class ContractRedisQuotaDatabase : IRedisQuotaDatabase
    {
        private sealed class GrantRecord
        {
            public required WorkerIdentity Worker { get; init; }
            public required IReadOnlyList<ResourceScopeKey> Scopes { get; init; }
            public required int Granted { get; init; }
            public int CompletedSettled { get; set; }
            public int UnusedSettled { get; set; }
            public int Settled { get; set; }
            public required DateTimeOffset ExpiresAtUtc { get; init; }
            public int State { get; set; } // 0=Active, 1=Frozen, 2=Settled, 3=Reclaimed
        }

        private readonly Lock _gate = new();
        private bool _sentinelExists;
        private readonly Dictionary<ResourceScopeKey, (ResourceQuotaPolicy Policy, int Active, int Frozen)> _policies = new();
        private readonly Dictionary<string, GrantRecord> _grants = new(StringComparer.Ordinal);
        private readonly Dictionary<string, long> _fenced = new(StringComparer.Ordinal);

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
                    scope,
                    cur.Policy.Revision,
                    cur.Policy.MaxConcurrency,
                    cur.Policy.MaxRequestsPerSecond,
                    cur.Policy.MaxBufferedBytes,
                    cur.Policy.State,
                    cur.Active,
                    cur.Frozen,
                    Math.Max(0, cur.Policy.MaxConcurrency - cur.Active - cur.Frozen),
                    null));
            }
        }

        public ValueTask<RedisLuaAcquireResult> ExecuteAcquireLuaAsync(
            string domainTag,
            IReadOnlyList<string> singleSlotKeys,
            QuotaGrantRequest request,
            string grantId,
            DateTimeOffset utcNow,
            DateTimeOffset expiresAtUtc,
            CancellationToken ct = default)
        {
            RedisClusterHashSlotValidator.EnsureSingleHashSlot(singleSlotKeys);
            using (_gate.EnterScope())
            {
                if (_fenced.TryGetValue(request.Worker.WorkerId.Value, out long fencedInc) && request.Worker.Incarnation <= fencedInc)
                {
                    return ValueTask.FromResult(new RedisLuaAcquireResult(
                        false, 0, PolicyRevision.Zero, ResourceWaitReason.GrantUnavailable, QuotaGrantState.FrozenInFlight, null, null, "WORKER_FENCED"));
                }

                long minRev = long.MaxValue;
                foreach (ResourceScopeKey scope in request.Scopes)
                {
                    if (!_policies.TryGetValue(scope, out var cur))
                    {
                        return ValueTask.FromResult(new RedisLuaAcquireResult(
                            false, 0, PolicyRevision.Zero, ResourceWaitReason.GrantUnavailable, QuotaGrantState.Active, null, null, "POLICY_MISSING"));
                    }

                    minRev = Math.Min(minRev, cur.Policy.Revision.Value);
                    if (cur.Active + cur.Frozen + request.RequestedCount > cur.Policy.MaxConcurrency)
                    {
                        return ValueTask.FromResult(new RedisLuaAcquireResult(
                            false, 0, new PolicyRevision(minRev), ResourceWaitReason.SourceLimit, QuotaGrantState.Active, null, null, "CONCURRENCY_EXHAUSTED"));
                    }
                }

                foreach (ResourceScopeKey scope in request.Scopes)
                {
                    var cur = _policies[scope];
                    _policies[scope] = (cur.Policy, cur.Active + request.RequestedCount, cur.Frozen);
                }

                _grants[grantId] = new GrantRecord
                {
                    Worker = request.Worker,
                    Scopes = request.Scopes,
                    Granted = request.RequestedCount,
                    ExpiresAtUtc = expiresAtUtc,
                    State = 0,
                };

                return ValueTask.FromResult(new RedisLuaAcquireResult(
                    true, request.RequestedCount, new PolicyRevision(minRev), ResourceWaitReason.None, QuotaGrantState.Active, null, null, "OK"));
            }
        }

        public ValueTask ReturnCreditsAsync(
            string domainTag,
            string grantId,
            WorkerIdentity worker,
            int completedCount,
            int unusedReturnedCount,
            CancellationToken ct = default)
        {
            using (_gate.EnterScope())
            {
                if (!_grants.TryGetValue(grantId, out GrantRecord? g))
                {
                    return ValueTask.CompletedTask;
                }

                if (g.State is not (0 or 1))
                {
                    return ValueTask.CompletedTask;
                }

                if (!string.Equals(g.Worker.WorkerId.Value, worker.WorkerId.Value, StringComparison.Ordinal) ||
                    g.Worker.Incarnation != worker.Incarnation)
                {
                    return ValueTask.CompletedTask;
                }

                int newCompleted = Math.Max(g.CompletedSettled, Math.Max(0, completedCount));
                int newUnused = Math.Max(g.UnusedSettled, Math.Max(0, unusedReturnedCount));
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
                        _policies[scope] = g.State == 0
                            ? (cur.Policy, Math.Max(0, cur.Active - apply), cur.Frozen)
                            : (cur.Policy, cur.Active, Math.Max(0, cur.Frozen - apply));
                    }
                }

                g.CompletedSettled = newCompleted;
                g.UnusedSettled = newUnused;
                g.Settled = totalTarget;
                if (totalTarget >= g.Granted)
                {
                    g.State = 2;
                }

                return ValueTask.CompletedTask;
            }
        }

        public ValueTask<int> SweepExpiredToFrozenAsync(string domainTag, DateTimeOffset utcNow, CancellationToken ct = default)
        {
            using (_gate.EnterScope())
            {
                int count = 0;
                foreach (GrantRecord g in _grants.Values)
                {
                    if (g.State == 0 && g.ExpiresAtUtc <= utcNow)
                    {
                        int rem = Math.Max(0, g.Granted - g.Settled);
                        foreach (ResourceScopeKey scope in g.Scopes)
                        {
                            var cur = _policies[scope];
                            _policies[scope] = (cur.Policy, Math.Max(0, cur.Active - rem), cur.Frozen + rem);
                        }

                        g.State = 1;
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
                _fenced[stoppedWorker.WorkerId.Value] = _fenced.TryGetValue(stoppedWorker.WorkerId.Value, out long prev)
                    ? Math.Max(prev, stoppedWorker.Incarnation)
                    : stoppedWorker.Incarnation;

                int reclaimed = 0;
                foreach (GrantRecord g in _grants.Values)
                {
                    if (string.Equals(g.Worker.WorkerId.Value, stoppedWorker.WorkerId.Value, StringComparison.Ordinal) &&
                        g.Worker.Incarnation <= stoppedWorker.Incarnation &&
                        g.State is 0 or 1)
                    {
                        int rem = Math.Max(0, g.Granted - g.Settled);
                        foreach (ResourceScopeKey scope in g.Scopes)
                        {
                            var cur = _policies[scope];
                            _policies[scope] = g.State == 0
                                ? (cur.Policy, Math.Max(0, cur.Active - rem), cur.Frozen)
                                : (cur.Policy, cur.Active, Math.Max(0, cur.Frozen - rem));
                        }

                        g.Settled = g.Granted;
                        g.State = 3;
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

    private sealed class FaultyAuthorityWrapper(IQuotaGrantAuthority inner) : IQuotaGrantAuthority
    {
        public bool Partitioned { get; set; }

        public ValueTask<ResourcePolicySnapshot> UpsertPolicyAsync(ResourceQuotaPolicy policy, CancellationToken ct = default) =>
            Partitioned ? throw new TimeoutException("Simulated authority partition") : inner.UpsertPolicyAsync(policy, ct);

        public ValueTask<ResourcePolicySnapshot?> GetPolicySnapshotAsync(ResourceScopeKey scope, CancellationToken ct = default) =>
            Partitioned ? throw new TimeoutException("Simulated authority partition") : inner.GetPolicySnapshotAsync(scope, ct);

        public ValueTask<QuotaScopeOccupancy?> GetScopeOccupancyAsync(ResourceScopeKey scope, CancellationToken ct = default) =>
            Partitioned ? throw new TimeoutException("Simulated authority partition") : inner.GetScopeOccupancyAsync(scope, ct);

        public ValueTask<QuotaGrantReceipt> TryAcquireGrantAsync(QuotaGrantRequest request, CancellationToken ct = default) =>
            Partitioned ? throw new TimeoutException("Simulated authority partition") : inner.TryAcquireGrantAsync(request, ct);

        public ValueTask ReturnCreditsAsync(string grantId, WorkerIdentity worker, int completedCount, int unusedReturnedCount, CancellationToken ct = default) =>
            Partitioned ? throw new TimeoutException("Simulated authority partition") : inner.ReturnCreditsAsync(grantId, worker, completedCount, unusedReturnedCount, ct);

        public ValueTask<int> SweepExpiredGrantsAsync(DateTimeOffset utcNow, CancellationToken ct = default) =>
            Partitioned ? throw new TimeoutException("Simulated authority partition") : inner.SweepExpiredGrantsAsync(utcNow, ct);

        public ValueTask<int> ConfirmWorkerStoppedAsync(WorkerIdentity stoppedWorker, CancellationToken ct = default) =>
            Partitioned ? throw new TimeoutException("Simulated authority partition") : inner.ConfirmWorkerStoppedAsync(stoppedWorker, ct);
    }
}
