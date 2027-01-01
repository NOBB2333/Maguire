using System.Collections.Concurrent;
using System.Diagnostics;
using System.Text;
using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Models;
using Maguire.Abstractions.Observability;
using Maguire.Abstractions.Ports;
using Maguire.Coordination.Redis;
using Maguire.Runtime.Execution;
using Maguire.Runtime.Governance;
using Maguire.Runtime.Observability;
using Maguire.Runtime.Session;
using Maguire.Scheduling;
using Maguire.Transport.Http;
using Xunit;

namespace Maguire.Tests.Unit.Scheduling;

public sealed class ResourceGovernanceUnitTests
{
    private sealed class FakeTimeProvider(DateTimeOffset startUtc) : TimeProvider
    {
        public DateTimeOffset UtcNow { get; set; } = startUtc;
        public override DateTimeOffset GetUtcNow() => UtcNow;
    }

    [Fact]
    public async Task Zero_MaxConcurrency_Explicitly_Forbids_New_Admissions()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        InMemoryQuotaGrantAuthority authority = new();
        ResourceScopeKey sourceScope = new(ResourceScopeKind.Source, "blocked-source");

        await authority.UpsertPolicyAsync(new ResourceQuotaPolicy(
            sourceScope,
            new PolicyRevision(1),
            MaxConcurrency: 0,
            MaxRequestsPerSecond: null,
            MaxBufferedBytes: null), ct);

        QuotaGrantReceipt receipt = await authority.TryAcquireGrantAsync(new QuotaGrantRequest(
            new WorkerIdentity(new WorkerId("w1"), 1),
            [sourceScope],
            RequestedCount: 2,
            ConsumeRateTokens: false), ct);

        Assert.Equal(0, receipt.GrantedCount);
        Assert.Equal(ResourceWaitReason.SourceLimit, receipt.WaitReason);
    }

    [Fact]
    public async Task RateLimit_Update_Does_Not_Reset_Depleted_TokenBucket_To_Create_Burst()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        FakeTimeProvider clock = new(new DateTimeOffset(2026, 6, 1, 0, 0, 0, TimeSpan.Zero));
        InMemoryQuotaGrantAuthority authority = new(clock);
        ResourceScopeKey sourceScope = new(ResourceScopeKind.Source, "rate-source");
        WorkerIdentity worker = new(new WorkerId("w1"), 1);

        // 5 RPS => capacity 5 tokens.
        await authority.UpsertPolicyAsync(new ResourceQuotaPolicy(
            sourceScope,
            new PolicyRevision(1),
            MaxConcurrency: 100,
            MaxRequestsPerSecond: 5.0,
            MaxBufferedBytes: null), ct);

        // Drain all 5 tokens immediately.
        QuotaGrantReceipt g1 = await authority.TryAcquireGrantAsync(new QuotaGrantRequest(worker, [sourceScope], 5, true), ct);
        Assert.Equal(5, g1.GrantedCount);

        QuotaGrantReceipt g2 = await authority.TryAcquireGrantAsync(new QuotaGrantRequest(worker, [sourceScope], 1, true), ct);
        Assert.Equal(0, g2.GrantedCount);
        Assert.Equal(ResourceWaitReason.RateLimit, g2.WaitReason);

        // Update RPS from 5 -> 20 at same timestamp: MUST NOT refill depleted bucket to 20 tokens!
        await authority.UpsertPolicyAsync(new ResourceQuotaPolicy(
            sourceScope,
            new PolicyRevision(2),
            MaxConcurrency: 100,
            MaxRequestsPerSecond: 20.0,
            MaxBufferedBytes: null), ct);

        QuotaGrantReceipt g3 = await authority.TryAcquireGrantAsync(new QuotaGrantRequest(worker, [sourceScope], 1, true), ct);
        Assert.Equal(0, g3.GrantedCount);
        Assert.Equal(ResourceWaitReason.RateLimit, g3.WaitReason);

        // Advance 100ms at 20 RPS => 2 tokens refilled (not 20).
        clock.UtcNow = clock.UtcNow.AddMilliseconds(100);
        QuotaGrantReceipt g4 = await authority.TryAcquireGrantAsync(new QuotaGrantRequest(worker, [sourceScope], 5, true), ct);
        Assert.Equal(2, g4.GrantedCount);
    }

    [Fact]
    public void AutoThrottleController_Never_Exceeds_HardQuotaCeiling()
    {
        AutoThrottleController controller = new(new AutoThrottleOptions
        {
            Enabled = true,
            MinConcurrency = 2,
            MaxConcurrency = 50,
            TargetLatency = TimeSpan.FromMilliseconds(100),
            ErrorRateThreshold = 0.05,
        });

        for (int i = 0; i < 100; i++)
        {
            controller.RecordSample(TimeSpan.FromMilliseconds(10), isTransientThrottleOrError: false, hardQuotaCeiling: 12);
        }

        Assert.True(controller.GetEffectiveLimit(hardQuotaCeiling: 12) <= 12);
        Assert.Equal(0, controller.GetEffectiveLimit(hardQuotaCeiling: 0));

        // Transient throttle backs off concurrency.
        int beforeBackoff = controller.CurrentTarget;
        controller.RecordSample(TimeSpan.FromMilliseconds(500), isTransientThrottleOrError: true, hardQuotaCeiling: 12);
        Assert.True(controller.CurrentTarget < beforeBackoff);
    }

    [Fact]
    public async Task ClusterResourceGovernor_Recalls_Unused_Credits_On_Policy_Revision_And_Enforces_Worker_ByteBudget()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        InMemoryQuotaGrantAuthority authority = new();
        ResourceScopeKey globalScope = new(ResourceScopeKind.Global, "global");
        await authority.UpsertPolicyAsync(new ResourceQuotaPolicy(globalScope, new PolicyRevision(1), 16, null, null), ct);

        WorkerIdentity worker = new(new WorkerId("w1"), 1);
        await using ClusterResourceGovernor governor = new(worker, authority, new ClusterResourceGovernorOptions
        {
            GrantBatchSize = 6,
            ConcurrencyOptions = new MaguireConcurrencyOptions
            {
                Resource = new ResourceBudgetOptions { MaxBufferedBytesPerWorker = 1024 },
            },
        });

        HttpAdmissionRequest req = new(
            new TenantId("t1"),
            new SolutionId("s1"),
            new SpiderId("sp1"),
            new RunId(1),
            RequestTarget.ForSource("src-1", "http://127.0.0.1/ok"),
            worker,
            EstimatedResponseBytes: 512,
            ConsumeRateToken: true);

        IResourcePermit p1 = await governor.AcquireHttpPermitAsync(req, ct);
        // Batch size 6 acquired, 1 used => 5 cached unused locally.
        Assert.Equal(5, governor.CachedUnusedCreditCount);
        Assert.Equal(512, governor.CurrentWorkerBufferedBytes);

        // Second request reserves remaining 512 bytes (1024 total).
        IResourcePermit p2 = await governor.AcquireHttpPermitAsync(req, ct);
        Assert.Equal(1024, governor.CurrentWorkerBufferedBytes);

        // Synchronous TryReserveBytes must fail because worker byte budget 1024 is full.
        Assert.False(governor.TryReserveBytes(new ResourceScopeKey(ResourceScopeKind.Worker, "w1"), 64, out _));

        // Lower policy from 16 -> 1: triggers automatic recall of the 4 unused cached credits!
        ResourcePolicySnapshot snap = await governor.UpdatePolicyAsync(
            new ResourceQuotaPolicy(globalScope, new PolicyRevision(2), 1, null, null), ct);

        Assert.Equal(0, governor.CachedUnusedCreditCount);
        Assert.Equal(PolicyEnforcementState.Draining, snap.Policy.State);
        Assert.Equal(2, snap.CurrentInFlight);

        await p1.DisposeAsync();
        await p2.DisposeAsync();

        ResourcePolicySnapshot? satisfied = await governor.GetPolicySnapshotAsync(globalScope, ct);
        Assert.NotNull(satisfied);
        Assert.Equal(PolicyEnforcementState.Satisfied, satisfied.Policy.State);
        Assert.Equal(0, satisfied.CurrentInFlight);
        Assert.Equal(0, governor.CurrentWorkerBufferedBytes);
    }

    [Fact]
    public async Task Q09_GrantBatchSizeOne_16ConcurrentCallers_ZeroFalseExpiryErrors_And_StrictConcurrency()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        InMemoryQuotaGrantAuthority inner = new();
        ResourceScopeKey globalScope = new(ResourceScopeKind.Global, "global");
        await inner.UpsertPolicyAsync(new ResourceQuotaPolicy(globalScope, new PolicyRevision(1), 4, null, null), ct);

        YieldingGrantAuthorityWrapper yieldingAuth = new(inner);
        WorkerIdentity worker = new(new WorkerId("w-race"), 1);
        await using ClusterResourceGovernor governor = new(worker, yieldingAuth, new ClusterResourceGovernorOptions
        {
            GrantBatchSize = 1,
            GrantTtl = TimeSpan.FromSeconds(15),
        });

        int inFlight = 0;
        int maxObserved = 0;
        ConcurrentQueue<Exception> errors = new();
        using Barrier barrier = new(16);

        Task[] workers = Enumerable.Range(0, 16).Select(i => Task.Run(async () =>
        {
            try
            {
                barrier.SignalAndWait(ct);
                for (int round = 0; round < 10; round++)
                {
                    HttpAdmissionRequest req = new(
                        new TenantId("t-race"),
                        new SolutionId("s-race"),
                        new SpiderId("sp-race"),
                        new RunId(1),
                        RequestTarget.ForSource("src-race", "http://127.0.0.1/item"),
                        worker,
                        EstimatedResponseBytes: 0,
                        ConsumeRateToken: false);

                    await using IResourcePermit permit = await governor.AcquireHttpPermitAsync(req, ct);
                    int cur = Interlocked.Increment(ref inFlight);
                    int prevMax;
                    do
                    {
                        prevMax = Volatile.Read(ref maxObserved);
                        if (cur <= prevMax)
                        {
                            break;
                        }
                    }
                    while (Interlocked.CompareExchange(ref maxObserved, cur, prevMax) != prevMax);

                    await Task.Yield();
                    Interlocked.Decrement(ref inFlight);
                }
            }
            catch (Exception ex)
            {
                errors.Enqueue(ex);
            }
        }, ct)).ToArray();

        await Task.WhenAll(workers);
        await governor.FlushSettlementsAsync(ct);

        Assert.Empty(errors);
        Assert.InRange(maxObserved, 1, 4);
        ResourcePolicySnapshot? snap = await governor.GetPolicySnapshotAsync(globalScope, ct);
        Assert.NotNull(snap);
        Assert.Equal(0, snap.CurrentInFlight);
    }

    [Fact]
    public async Task Q09_SettlementFailure_And_EvictRunScope_Preserves_Counts_Until_AuthorityAcks()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        InMemoryQuotaGrantAuthority inner = new();
        ResourceScopeKey globalScope = new(ResourceScopeKind.Global, "global");
        await inner.UpsertPolicyAsync(new ResourceQuotaPolicy(globalScope, new PolicyRevision(1), 8, null, null), ct);

        FlakyReturnAuthorityWrapper flaky = new(inner) { FailReturns = true };
        WorkerIdentity worker = new(new WorkerId("w-evict"), 1);
        await using ClusterResourceGovernor governor = new(worker, flaky, new ClusterResourceGovernorOptions
        {
            GrantBatchSize = 4,
            GrantTtl = TimeSpan.FromSeconds(30),
        });

        HttpAdmissionRequest req = new(
            new TenantId("t-evict"),
            new SolutionId("s-evict"),
            new SpiderId("sp-evict"),
            new RunId(42),
            RequestTarget.ForSource("src-evict", "http://127.0.0.1/item"),
            worker,
            EstimatedResponseBytes: 0,
            ConsumeRateToken: true);

        IResourcePermit p1 = await governor.AcquireHttpPermitAsync(req, ct);
        IResourcePermit p2 = await governor.AcquireHttpPermitAsync(req, ct);
        Assert.Equal(2, governor.CachedUnusedCreditCount);

        // Synchronous Dispose while ReturnCreditsAsync is failing; bucket stays dirty.
        p1.Dispose();

        // Evict RunId(42) while p2 is STILL in-flight and p1 + 2 unused credits have not yet been acked!
        governor.EvictRunScope(new RunId(42));
        Assert.Equal(0, governor.CachedUnusedCreditCount);

        // Dispose p2 after eviction: must still preserve cumulative completed=2, unused=2!
        p2.Dispose();

        // Authority recovers -> FlushSettlementsAsync must idempotently settle all 4 units!
        flaky.FailReturns = false;
        await governor.FlushSettlementsAsync(ct);

        QuotaScopeOccupancy? occ = await inner.GetScopeOccupancyAsync(globalScope, ct);
        Assert.NotNull(occ);
        Assert.Equal(0, occ.ActiveConcurrency);
        Assert.Equal(8, occ.AvailableConcurrency);
    }

    [Fact]
    public async Task Q10_RedisLuaScript_IdempotentCumulativeSettlement_And_IncarnationFencing_RealLua54()
    {
        string? luaExe = File.Exists("/opt/homebrew/bin/lua")
            ? "/opt/homebrew/bin/lua"
            : null;
        if (luaExe is null)
        {
            return;
        }

        CancellationToken ct = TestContext.Current.CancellationToken;
        string testScript = $$"""
            local store = {}
            local zsets = {}
            local sets = {}
            local ttls = {}
            local mockNowMs = 1000

            local function getHash(k)
                if type(store[k]) ~= 'table' then store[k] = {} end
                return store[k]
            end

            redis = {}
            function redis.call(cmd, ...)
                local a = {...}
                cmd = string.upper(cmd)
                if cmd == 'TIME' then
                    local sec = math.floor(mockNowMs / 1000)
                    local usec = (mockNowMs % 1000) * 1000
                    return { tostring(sec), tostring(usec) }
                elseif cmd == 'GET' then
                    return store[a[1]]
                elseif cmd == 'SET' then
                    store[a[1]] = a[2]
                    return 'OK'
                elseif cmd == 'PERSIST' then
                    ttls[a[1]] = nil
                    return 1
                elseif cmd == 'PEXPIRE' then
                    ttls[a[1]] = tonumber(a[2])
                    return 1
                elseif cmd == 'HGET' then
                    local h = store[a[1]]
                    return h and h[a[2]] or nil
                elseif cmd == 'HSET' then
                    local h = getHash(a[1])
                    h[a[2]] = a[3]
                    return 1
                elseif cmd == 'HMSET' then
                    local h = getHash(a[1])
                    for i = 2, #a, 2 do
                        h[a[i]] = a[i + 1]
                    end
                    return 'OK'
                elseif cmd == 'HMGET' then
                    local h = store[a[1]] or {}
                    local res = {}
                    for i = 2, #a do
                        res[i - 1] = h[a[i]]
                    end
                    return res
                elseif cmd == 'HINCRBY' then
                    local h = getHash(a[1])
                    local cur = tonumber(h[a[2]]) or 0
                    cur = cur + tonumber(a[3])
                    h[a[2]] = tostring(cur)
                    return cur
                elseif cmd == 'ZADD' then
                    zsets[a[1]] = zsets[a[1]] or {}
                    zsets[a[1]][a[3]] = tonumber(a[2])
                    return 1
                elseif cmd == 'ZREM' then
                    if zsets[a[1]] then zsets[a[1]][a[2]] = nil end
                    return 1
                elseif cmd == 'SADD' then
                    sets[a[1]] = sets[a[1]] or {}
                    sets[a[1]][a[2]] = true
                    return 1
                elseif cmd == 'SREM' then
                    if sets[a[1]] then sets[a[1]][a[2]] = nil end
                    return 1
                end
                error('Unsupported redis command: ' .. cmd)
            end

            local acquireFn = assert(load([[{{StackExchangeRedisQuotaDatabase.AcquireLuaScript}}]]))
            local settleFn = assert(load([[{{StackExchangeRedisQuotaDatabase.SettleOrReclaimGrantLuaScript}}]]))

            local function evalScript(fn, keys, argv)
                KEYS = keys
                ARGV = argv
                return fn()
            end

            -- Seed sentinel and policy (max_conc = 3)
            store['{t}:sentinel'] = '1'
            store['{t}:policy:0:global'] = { rev = '1', max_conc = '3', active = '0', frozen = '0', max_rps = '0', state = '0' }

            local acq = evalScript(acquireFn,
                { '{t}:sentinel', '{t}:freeze', '{t}:fenced:w1', '{t}:grant:g1', '{t}:grants_active', '{t}:worker_grants:w1', '{t}:policy:0:global', '{t}:rate:0:global' },
                { '1000', '31000', 'w1', '1', '3', '0', 'g1', '1' })
            assert(acq[1] == 1 and acq[2] == 3)
            assert(store['{t}:policy:0:global'].active == '3')
            assert(store['{t}:grant:g1'].completed_settled == '0' and store['{t}:grant:g1'].unused_settled == '0')

            -- Cumulative out-of-order + duplicate returns: (1,0) -> (1,0) -> (2,0) -> (1,0)
            local r1 = evalScript(settleFn, { '{t}:grant:g1', '{t}:grants_active', '{t}:worker_grants:w1', '{t}:policy:0:global' }, { 'g1', 'return', '1', 'w1', '0', '1' })
            assert(r1 == 1 and store['{t}:policy:0:global'].active == '2', 'first (1,0) failed')
            local r2 = evalScript(settleFn, { '{t}:grant:g1', '{t}:grants_active', '{t}:worker_grants:w1', '{t}:policy:0:global' }, { 'g1', 'return', '1', 'w1', '0', '1' })
            assert(r2 == 0 and store['{t}:policy:0:global'].active == '2', 'duplicate (1,0) double-decremented')
            local r3 = evalScript(settleFn, { '{t}:grant:g1', '{t}:grants_active', '{t}:worker_grants:w1', '{t}:policy:0:global' }, { 'g1', 'return', '2', 'w1', '0', '1' })
            assert(r3 == 1 and store['{t}:policy:0:global'].active == '1', 'cumulative (2,0) failed')
            local r4 = evalScript(settleFn, { '{t}:grant:g1', '{t}:grants_active', '{t}:worker_grants:w1', '{t}:policy:0:global' }, { 'g1', 'return', '1', 'w1', '0', '1' })
            assert(r4 == 0 and store['{t}:policy:0:global'].active == '1', 'stale out-of-order (1,0) failed')

            -- Wrong worker or wrong incarnation rejected
            local badWorker = evalScript(settleFn, { '{t}:grant:g1', '{t}:grants_active', '{t}:worker_grants:w1', '{t}:policy:0:global' }, { 'g1', 'return', '3', 'w2', '0', '1' })
            assert(badWorker == 0 and store['{t}:policy:0:global'].active == '1')
            local badInc = evalScript(settleFn, { '{t}:grant:g1', '{t}:grants_active', '{t}:worker_grants:w1', '{t}:policy:0:global' }, { 'g1', 'return', '3', 'w1', '0', '2' })
            assert(badInc == 0 and store['{t}:policy:0:global'].active == '1')

            -- Unused credit completes grant (2 completed + 1 unused = 3)
            local r5 = evalScript(settleFn, { '{t}:grant:g1', '{t}:grants_active', '{t}:worker_grants:w1', '{t}:policy:0:global' }, { 'g1', 'return', '2', 'w1', '1', '1' })
            assert(r5 == 1 and store['{t}:policy:0:global'].active == '0')
            assert(store['{t}:grant:g1'].state == '2' and ttls['{t}:grant:g1'] == 300000)

            -- Late retry after state=2 is a no-op
            local r6 = evalScript(settleFn, { '{t}:grant:g1', '{t}:grants_active', '{t}:worker_grants:w1', '{t}:policy:0:global' }, { 'g1', 'return', '3', 'w1', '0', '1' })
            assert(r6 == 0 and store['{t}:policy:0:global'].active == '0')

            -- Freeze-then-return scenario
            mockNowMs = 2000
            local acq2 = evalScript(acquireFn,
                { '{t}:sentinel', '{t}:freeze', '{t}:fenced:w1', '{t}:grant:g2', '{t}:grants_active', '{t}:worker_grants:w1', '{t}:policy:0:global', '{t}:rate:0:global' },
                { '2000', '32000', 'w1', '1', '3', '0', 'g2', '1' })
            assert(acq2[1] == 1 and store['{t}:policy:0:global'].active == '3')
            local swPremature = evalScript(settleFn, { '{t}:grant:g2', '{t}:grants_active', '{t}:worker_grants:w1', '{t}:policy:0:global' }, { 'g2', 'sweep', '0', '', '0', '0' })
            assert(swPremature == 0 and store['{t}:policy:0:global'].active == '3' and store['{t}:policy:0:global'].frozen == '0')
            mockNowMs = 35000
            local sw = evalScript(settleFn, { '{t}:grant:g2', '{t}:grants_active', '{t}:worker_grants:w1', '{t}:policy:0:global' }, { 'g2', 'sweep', '0', '', '0', '0' })
            assert(sw == 1 and store['{t}:policy:0:global'].active == '0' and store['{t}:policy:0:global'].frozen == '3')
            local fr1 = evalScript(settleFn, { '{t}:grant:g2', '{t}:grants_active', '{t}:worker_grants:w1', '{t}:policy:0:global' }, { 'g2', 'return', '1', 'w1', '0', '1' })
            local fr2 = evalScript(settleFn, { '{t}:grant:g2', '{t}:grants_active', '{t}:worker_grants:w1', '{t}:policy:0:global' }, { 'g2', 'return', '1', 'w1', '0', '1' })
            assert(fr1 == 1 and fr2 == 0 and store['{t}:policy:0:global'].frozen == '2')
            local rec = evalScript(settleFn, { '{t}:grant:g2', '{t}:grants_active', '{t}:worker_grants:w1', '{t}:policy:0:global' }, { 'g2', 'reclaim', '1', 'w1', '0', '1' })
            assert(rec == 2 and store['{t}:policy:0:global'].frozen == '0' and store['{t}:grant:g2'].state == '3')
            """;

        string tempLua = Path.Combine(Path.GetTempPath(), $"maguire_q10_{Guid.NewGuid():N}.lua");
        await File.WriteAllTextAsync(tempLua, testScript, Encoding.UTF8, ct);
        try
        {
            ProcessStartInfo psi = new(luaExe, tempLua)
            {
                RedirectStandardOutput = true,
                RedirectStandardError = true,
                UseShellExecute = false,
                CreateNoWindow = true,
            };
            using Process proc = Process.Start(psi)!;
            string stdout = await proc.StandardOutput.ReadToEndAsync(ct);
            string stderr = await proc.StandardError.ReadToEndAsync(ct);
            await proc.WaitForExitAsync(ct);
            Assert.True(proc.ExitCode == 0, $"Lua 5.4 script verification failed (exit {proc.ExitCode}): {stdout}\n{stderr}");
        }
        finally
        {
            File.Delete(tempLua);
        }
    }

    [Fact]
    public async Task Q12_ExecutionEngine_Pairs_TaskAttempt_Telemetry_On_CommitException_And_Null_ResultPipeline()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        InMemoryQuotaGrantAuthority authority = new();
        WorkerIdentity worker = new(new WorkerId("w-exec"), 1);
        await using ClusterResourceGovernor governor = new(worker, authority);
        InMemorySessionManager sessions = new();
        using HttpTransport transport = new(new HttpTransportOptions(), new EndpointSecurityValidator(new EndpointSecurityPolicy()));
        RequestExecutor reqExec = new(governor, sessions, transport);
        RecordingAttemptObserver observer = new();

        ExecutionEngine engine = new(
            new FakeOperationExecutor(),
            reqExec,
            sessions,
            governor,
            resultPipeline: null,
            observer: observer,
            workerIdentity: worker);

        Assert.False(engine.HasResultPipeline);

        TaskSpec spec = new(
            TaskKind.Operation,
            new SpiderId("sp-exec"),
            new SpiderVersionId("Exec.Pkg", "1.0.0", "sha256:exec"),
            "op.test",
            "op.v1",
            ReadOnlyMemory<byte>.Empty,
            null,
            null,
            "bk-1",
            new TenantId("t-exec"),
            new SolutionId("s-exec"),
            "src-exec",
            "public");

        LeasedTask leased = new(
            new GlobalTaskId(99),
            new AttemptEpoch(1),
            spec,
            DateTimeOffset.UtcNow.AddSeconds(30),
            new RunId(10),
            RunGeneration.Initial);

        await Assert.ThrowsAsync<InvalidOperationException>(async () =>
            await engine.ExecuteWithCommitAsync(
                new RunId(10),
                leased,
                RunGeneration.Initial,
                (_, _) => ValueTask.FromException<CommitItemResult>(new InvalidOperationException("Simulated commit failure")),
                ct));

        ExecutionInfo started = Assert.Single(observer.Started);
        ExecutionOutcome completed = Assert.Single(observer.Completed);
        Assert.Equal(ExecutionStage.TaskAttempt, started.Stage);
        Assert.Equal(ExecutionStage.TaskAttempt, completed.Stage);
        Assert.Equal(ExecutionOutcomeKind.Failed, completed.Outcome);
        Assert.Equal(nameof(InvalidOperationException), completed.ErrorCategory);
    }

    [Fact]
    public async Task ClusterResourceGovernor_Degrades_To_Local_Credit_When_FlushSettlementsAsync_Throws()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        InMemoryQuotaGrantAuthority inner = new();
        ResourceScopeKey globalScope = new(ResourceScopeKind.Global, "global");
        await inner.UpsertPolicyAsync(new ResourceQuotaPolicy(globalScope, new PolicyRevision(1), 8, null, null), ct);

        FlakySettlementAndAcquireAuthority authority = new(inner);
        WorkerIdentity worker = new(new WorkerId("w-flush-degrade"), 1);
        await using ClusterResourceGovernor governor = new(worker, authority, new ClusterResourceGovernorOptions
        {
            GrantBatchSize = 4,
            GrantTtl = TimeSpan.FromSeconds(30),
        });

        HttpAdmissionRequest reqA = new(
            new TenantId("t1"), new SolutionId("s1"), new SpiderId("sp1"), new RunId(1),
            RequestTarget.ForSource("src-a", "http://127.0.0.1/a"),
            worker, EstimatedResponseBytes: 0, ConsumeRateToken: true);

        // First acquire grants 4 credits for src-a and consumes 1 (leaving 3 local unused credits).
        IResourcePermit p1 = await governor.AcquireHttpPermitAsync(reqA, ct);
        p1.Dispose(); // creates a pending settlement for src-a's bucket (Wait: bucket still has 3 unused!)

        // Acquire a different scope/grant or trigger another bucket settlement while authority fails BOTH Settle and Acquire!
        HttpAdmissionRequest reqB = new(
            new TenantId("t1"), new SolutionId("s1"), new SpiderId("sp1"), new RunId(2),
            RequestTarget.ForSource("src-b", "http://127.0.0.1/b"),
            worker, EstimatedResponseBytes: 0, ConsumeRateToken: true);
        IResourcePermit pB = await governor.AcquireHttpPermitAsync(reqB, ct);
        pB.Dispose();

        // Force authority outage (both ReturnCreditsAsync and TryAcquireGrantAsync throw).
        authority.Partitioned = true;

        // reqA still has 3 valid unexpired local credits, while FlushSettlementsAsync will fail on pending settlements!
        // Because FlushSettlementsAsync is inside try/catch, reqA MUST degrade to local credits instead of crashing!
        // Drain reqA's cached bucket to force entering the slow path where FlushSettlementsAsync runs:
        using IResourcePermit p2 = await governor.AcquireHttpPermitAsync(reqA, ct);
        using IResourcePermit p3 = await governor.AcquireHttpPermitAsync(reqA, ct);
        using IResourcePermit p4 = await governor.AcquireHttpPermitAsync(reqA, ct);

        // Once all local credits are exhausted, partitioned authority MUST fail closed with QuotaAdmissionException (not raw IOException from FlushSettlementsAsync!).
        await Assert.ThrowsAsync<QuotaAdmissionException>(() => governor.AcquireHttpPermitAsync(reqA, ct).AsTask());
    }

    [Fact]
    public async Task LocalResourceGovernor_Rejects_Stale_PolicyRevision_Under_Concurrent_Updates()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        using LocalResourceGovernor governor = new();
        ResourceScopeKey scope = new(ResourceScopeKind.Tenant, "t-race");

        await governor.UpdatePolicyAsync(new ResourceQuotaPolicy(scope, new PolicyRevision(10), 5, null, null), ct);

        Task[] updaters = Enumerable.Range(1, 20).Select(i => Task.Run(async () =>
        {
            long rev = i % 2 == 0 ? 11 + i : 5; // half are stale (< 10)
            try
            {
                await governor.UpdatePolicyAsync(new ResourceQuotaPolicy(scope, new PolicyRevision(rev), (int)rev, null, null), ct);
            }
            catch (InvalidOperationException)
            {
            }
        }, ct)).ToArray();

        await Task.WhenAll(updaters);
        ResourcePolicySnapshot? snap = await governor.GetPolicySnapshotAsync(scope, ct);
        Assert.NotNull(snap);
        Assert.True(snap.Policy.Revision.Value >= 10);
    }

    [Fact]
    public async Task RedisQuotaAndCacheAdapter_Does_Not_Freeze_On_POLICY_MISSING()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        FakeTimeProvider clock = new(new DateTimeOffset(2026, 12, 18, 12, 0, 0, TimeSpan.Zero));
        PolicyMissingRedisDb fakeDb = new();
        await using RedisQuotaAndCacheAdapter adapter = new(fakeDb, new RedisQuotaOptions { TimeProvider = clock });

        QuotaGrantRequest req = new(
            new WorkerIdentity(new WorkerId("w1"), 1),
            [new ResourceScopeKey(ResourceScopeKind.Global, "global")],
            RequestedCount: 2,
            ConsumeRateTokens: false);

        QuotaGrantReceipt r1 = await adapter.TryAcquireGrantAsync(req, ct);
        Assert.Equal(0, r1.GrantedCount);
        Assert.Equal(ResourceWaitReason.GrantUnavailable, r1.WaitReason);

        // Next request 10ms later must still invoke ExecuteAcquireLuaAsync (NOT short-circuit with 5s recovery freeze!).
        fakeDb.ReturnAcquiredOnNextCall = true;
        clock.UtcNow = clock.UtcNow.AddMilliseconds(10);
        QuotaGrantReceipt r2 = await adapter.TryAcquireGrantAsync(req, ct);
        Assert.Equal(2, r2.GrantedCount);
        Assert.Equal(2, fakeDb.AcquireCalls);
    }

    private sealed class FlakySettlementAndAcquireAuthority(IQuotaGrantAuthority inner) : IQuotaGrantAuthority
    {
        public bool Partitioned { get; set; }
        public ValueTask<ResourcePolicySnapshot> UpsertPolicyAsync(ResourceQuotaPolicy policy, CancellationToken ct = default) => inner.UpsertPolicyAsync(policy, ct);
        public ValueTask<ResourcePolicySnapshot?> GetPolicySnapshotAsync(ResourceScopeKey scope, CancellationToken ct = default) => inner.GetPolicySnapshotAsync(scope, ct);
        public ValueTask<QuotaScopeOccupancy?> GetScopeOccupancyAsync(ResourceScopeKey scope, CancellationToken ct = default) => inner.GetScopeOccupancyAsync(scope, ct);
        public ValueTask<QuotaGrantReceipt> TryAcquireGrantAsync(QuotaGrantRequest request, CancellationToken ct = default) =>
            Partitioned ? throw new IOException("Authority unreachable") : inner.TryAcquireGrantAsync(request, ct);
        public ValueTask ReturnCreditsAsync(string grantId, WorkerIdentity worker, int completedCount, int unusedReturnedCount, CancellationToken ct = default) =>
            Partitioned ? throw new IOException("Authority unreachable during settlement") : inner.ReturnCreditsAsync(grantId, worker, completedCount, unusedReturnedCount, ct);
        public ValueTask<int> SweepExpiredGrantsAsync(DateTimeOffset utcNow, CancellationToken ct = default) => inner.SweepExpiredGrantsAsync(utcNow, ct);
        public ValueTask<int> ConfirmWorkerStoppedAsync(WorkerIdentity stoppedWorker, CancellationToken ct = default) => inner.ConfirmWorkerStoppedAsync(stoppedWorker, ct);
    }

    private sealed class PolicyMissingRedisDb : IRedisQuotaDatabase
    {
        public int AcquireCalls { get; private set; }
        public bool ReturnAcquiredOnNextCall { get; set; }

        public ValueTask<bool> EnsureSentinelAndCheckRestartAsync(string domainTag, string sentinelKey, DateTimeOffset utcNow, CancellationToken ct = default) =>
            ValueTask.FromResult(true);
        public ValueTask<ResourcePolicySnapshot> UpsertPolicyAsync(string domainTag, ResourceQuotaPolicy policy, DateTimeOffset utcNow, CancellationToken ct = default) =>
            throw new NotSupportedException();
        public ValueTask<ResourcePolicySnapshot?> GetPolicySnapshotAsync(string domainTag, ResourceScopeKey scope, CancellationToken ct = default) =>
            ValueTask.FromResult<ResourcePolicySnapshot?>(null);
        public ValueTask<QuotaScopeOccupancy?> GetScopeOccupancyAsync(string domainTag, ResourceScopeKey scope, DateTimeOffset utcNow, CancellationToken ct = default) =>
            ValueTask.FromResult<QuotaScopeOccupancy?>(null);
        public ValueTask<RedisLuaAcquireResult> ExecuteAcquireLuaAsync(string domainTag, IReadOnlyList<string> singleSlotKeys, QuotaGrantRequest request, string grantId, DateTimeOffset utcNow, DateTimeOffset expiresAtUtc, CancellationToken ct = default)
        {
            AcquireCalls++;
            if (ReturnAcquiredOnNextCall)
            {
                return ValueTask.FromResult(new RedisLuaAcquireResult(true, request.RequestedCount, new PolicyRevision(1), ResourceWaitReason.None, QuotaGrantState.Active, null, null));
            }

            return ValueTask.FromResult(new RedisLuaAcquireResult(false, 0, PolicyRevision.Zero, ResourceWaitReason.GrantUnavailable, QuotaGrantState.Active, TimeSpan.FromMilliseconds(50), null, "POLICY_MISSING"));
        }
        public ValueTask ReturnCreditsAsync(string domainTag, string grantId, WorkerIdentity worker, int completedCount, int unusedReturnedCount, CancellationToken ct = default) => ValueTask.CompletedTask;
        public ValueTask<int> SweepExpiredToFrozenAsync(string domainTag, DateTimeOffset utcNow, CancellationToken ct = default) => ValueTask.FromResult(0);
        public ValueTask<int> ConfirmWorkerStoppedAsync(string domainTag, WorkerIdentity stoppedWorker, DateTimeOffset utcNow, CancellationToken ct = default) => ValueTask.FromResult(0);
        public ValueTask PublishPolicyUpdatedAsync(string channelName, ResourceScopeKey scope, PolicyRevision revision, CancellationToken ct = default) => ValueTask.CompletedTask;
        public ValueTask SubscribePolicyUpdatedAsync(string channelName, Action<ResourceScopeKey, PolicyRevision> handler, CancellationToken ct = default) => ValueTask.CompletedTask;
        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }

    private sealed class YieldingGrantAuthorityWrapper(IQuotaGrantAuthority inner) : IQuotaGrantAuthority
    {
        public ValueTask<ResourcePolicySnapshot> UpsertPolicyAsync(ResourceQuotaPolicy policy, CancellationToken ct = default) =>
            inner.UpsertPolicyAsync(policy, ct);
        public ValueTask<ResourcePolicySnapshot?> GetPolicySnapshotAsync(ResourceScopeKey scope, CancellationToken ct = default) =>
            inner.GetPolicySnapshotAsync(scope, ct);
        public ValueTask<QuotaScopeOccupancy?> GetScopeOccupancyAsync(ResourceScopeKey scope, CancellationToken ct = default) =>
            inner.GetScopeOccupancyAsync(scope, ct);
        public async ValueTask<QuotaGrantReceipt> TryAcquireGrantAsync(QuotaGrantRequest request, CancellationToken ct = default)
        {
            QuotaGrantReceipt receipt = await inner.TryAcquireGrantAsync(request, ct).ConfigureAwait(false);
            await Task.Yield();
            return receipt;
        }
        public ValueTask ReturnCreditsAsync(string grantId, WorkerIdentity worker, int completedCount, int unusedReturnedCount, CancellationToken ct = default) =>
            inner.ReturnCreditsAsync(grantId, worker, completedCount, unusedReturnedCount, ct);
        public ValueTask<int> SweepExpiredGrantsAsync(DateTimeOffset utcNow, CancellationToken ct = default) =>
            inner.SweepExpiredGrantsAsync(utcNow, ct);
        public ValueTask<int> ConfirmWorkerStoppedAsync(WorkerIdentity stoppedWorker, CancellationToken ct = default) =>
            inner.ConfirmWorkerStoppedAsync(stoppedWorker, ct);
    }

    private sealed class FlakyReturnAuthorityWrapper(IQuotaGrantAuthority inner) : IQuotaGrantAuthority
    {
        public bool FailReturns { get; set; }

        public ValueTask<ResourcePolicySnapshot> UpsertPolicyAsync(ResourceQuotaPolicy policy, CancellationToken ct = default) =>
            inner.UpsertPolicyAsync(policy, ct);
        public ValueTask<ResourcePolicySnapshot?> GetPolicySnapshotAsync(ResourceScopeKey scope, CancellationToken ct = default) =>
            inner.GetPolicySnapshotAsync(scope, ct);
        public ValueTask<QuotaScopeOccupancy?> GetScopeOccupancyAsync(ResourceScopeKey scope, CancellationToken ct = default) =>
            inner.GetScopeOccupancyAsync(scope, ct);
        public ValueTask<QuotaGrantReceipt> TryAcquireGrantAsync(QuotaGrantRequest request, CancellationToken ct = default) =>
            inner.TryAcquireGrantAsync(request, ct);
        public ValueTask ReturnCreditsAsync(string grantId, WorkerIdentity worker, int completedCount, int unusedReturnedCount, CancellationToken ct = default) =>
            FailReturns ? throw new IOException("Simulated settlement glitch") : inner.ReturnCreditsAsync(grantId, worker, completedCount, unusedReturnedCount, ct);
        public ValueTask<int> SweepExpiredGrantsAsync(DateTimeOffset utcNow, CancellationToken ct = default) =>
            inner.SweepExpiredGrantsAsync(utcNow, ct);
        public ValueTask<int> ConfirmWorkerStoppedAsync(WorkerIdentity stoppedWorker, CancellationToken ct = default) =>
            inner.ConfirmWorkerStoppedAsync(stoppedWorker, ct);
    }

    private sealed class FakeOperationExecutor : ISpiderPackageExecutor
    {
        public async IAsyncEnumerable<RequestSpec> SeedAsync(
            SpiderSeedExecutionRequest request,
            [System.Runtime.CompilerServices.EnumeratorCancellation] CancellationToken ct = default)
        {
            await Task.CompletedTask;
            yield break;
        }

        public bool IsOperationRetryable(SpiderVersionId version, SpiderId spiderId, string operationId) => false;

        public ValueTask<SpiderExecutionResult> ExecuteOperationAsync(SpiderExecutionRequest request, CancellationToken ct = default)
        {
            TaskEffects effects = new(
                [new ResultEffect("op.v1", Encoding.UTF8.GetBytes("{\"ok\":true}"), "bk-1", "res-1")],
                [],
                [],
                [],
                [],
                []);
            return ValueTask.FromResult(new SpiderExecutionResult(effects));
        }

        public ValueTask<TaskEffects> ExecuteHandlerAsync(SpiderExecutionRequest request, TransportResponse response, CancellationToken ct = default) =>
            ValueTask.FromResult(TaskEffects.Empty);
    }

    private sealed class RecordingAttemptObserver : IExecutionObserver
    {
        public List<ExecutionInfo> Started { get; } = [];
        public List<ExecutionOutcome> Completed { get; } = [];

        public void OnStarted(in ExecutionInfo info) => Started.Add(info);
        public void OnCompleted(in ExecutionOutcome outcome) => Completed.Add(outcome);
    }

    [Fact]
    public async Task RateLimit_Wait_Honors_Long_RetryDelay_Shares_Cooldown_And_Wakes_On_Policy_Change()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        WorkerIdentity worker = new(new WorkerId("w-rate"), 1);
        CountingRateLimitAuthority authority = new(TimeSpan.FromSeconds(2));
        await using ClusterResourceGovernor governor = new(
            worker,
            authority,
            new ClusterResourceGovernorOptions
            {
                GrantBatchSize = 1,
                GrantTtl = TimeSpan.FromSeconds(5),
                TimeProvider = TimeProvider.System,
            });

        HttpAdmissionRequest MakeReq() => new(
            new TenantId("default"),
            new SolutionId("default"),
            new SpiderId("slow-spider"),
            new RunId(101),
            RequestTarget.ForSource("src", "https://example.com/item", "s1", "scope"),
            worker,
            EstimatedResponseBytes: 1024,
            ConsumeRateToken: true);

        Task<IResourcePermit>[] waiters = Enumerable.Range(0, 4)
            .Select(_ => governor.AcquireHttpPermitAsync(MakeReq(), ct).AsTask())
            .ToArray();

        await Task.Delay(TimeSpan.FromMilliseconds(350), ct);
        Assert.Equal(1, Volatile.Read(ref authority.AcquireCalls));

        // Trigger a real _stateChanged byte-release notification (TryReserveBytes + Dispose) — must NOT wake rate-limit waiters.
        ResourceScopeKey workerScope = new(ResourceScopeKind.Worker, worker.WorkerId.Value);
        Assert.True(governor.TryReserveBytes(workerScope, 4096, out IResourcePermit? bytePermit));
        bytePermit!.Dispose();
        await Task.Delay(TimeSpan.FromMilliseconds(150), ct);
        Assert.Equal(1, Volatile.Read(ref authority.AcquireCalls));

        // Policy update clears shared cooldown and wakes all waiting callers immediately (assert < 500ms, well below 2s cooldown).
        authority.GrantImmediately = true;
        Stopwatch sw = Stopwatch.StartNew();
        await governor.UpdatePolicyAsync(
            new ResourceQuotaPolicy(
                new ResourceScopeKey(ResourceScopeKind.Spider, "slow-spider"),
                new PolicyRevision(2),
                MaxConcurrency: 8,
                MaxRequestsPerSecond: 10,
                MaxBufferedBytes: null),
            ct);

        using CancellationTokenSource doneCts = CancellationTokenSource.CreateLinkedTokenSource(ct);
        doneCts.CancelAfter(TimeSpan.FromMilliseconds(500));
        IResourcePermit[] permits = await Task.WhenAll(waiters).WaitAsync(doneCts.Token);
        sw.Stop();
        Assert.True(sw.Elapsed < TimeSpan.FromMilliseconds(500), $"Expected instant policy wakeup, got {sw.Elapsed}.");
        foreach (IResourcePermit permit in permits)
        {
            await permit.DisposeAsync();
        }
    }

    [Fact]
    public async Task RateLimit_AsyncAuthority_PublishesCooldownBeforeNextWaiterCallsAuthority()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        WorkerIdentity worker = new(new WorkerId("w-async"), 1);
        CountingRateLimitAuthority authority = new(TimeSpan.FromSeconds(2)) { YieldBeforeReturn = true };
        await using ClusterResourceGovernor governor = new(
            worker,
            authority,
            new ClusterResourceGovernorOptions
            {
                GrantBatchSize = 1,
                GrantTtl = TimeSpan.FromSeconds(5),
                TimeProvider = TimeProvider.System,
            });

        HttpAdmissionRequest req = new(
            new TenantId("default"),
            new SolutionId("default"),
            new SpiderId("slow-async"),
            new RunId(102),
            RequestTarget.ForSource("src", "https://example.com/async", "s2", "scope"),
            worker,
            EstimatedResponseBytes: 1024,
            ConsumeRateToken: true);

        Task<IResourcePermit>[] waiters = Enumerable.Range(0, 6)
            .Select(_ => governor.AcquireHttpPermitAsync(req, ct).AsTask())
            .ToArray();

        await Task.Delay(TimeSpan.FromMilliseconds(250), ct);
        Assert.Equal(1, Volatile.Read(ref authority.AcquireCalls));

        // Dispose must wake blocked waiters immediately without hanging until the 2s cooldown expires.
        Stopwatch disposeSw = Stopwatch.StartNew();
        await governor.DisposeAsync();
        disposeSw.Stop();
        Assert.True(disposeSw.Elapsed < TimeSpan.FromMilliseconds(500), $"DisposeAsync took {disposeSw.Elapsed}.");

        foreach (Task<IResourcePermit> waiter in waiters)
        {
            await Assert.ThrowsAsync<ObjectDisposedException>(() => waiter.WaitAsync(TimeSpan.FromMilliseconds(500), ct));
        }
    }

    private sealed class CountingRateLimitAuthority(TimeSpan retryDelay) : IQuotaGrantAuthority
    {
        public int AcquireCalls;
        public bool YieldBeforeReturn { get; set; }
        private bool _grantImmediately;
        public bool GrantImmediately
        {
            get => Volatile.Read(ref _grantImmediately);
            set => Volatile.Write(ref _grantImmediately, value);
        }

        public ValueTask<ResourcePolicySnapshot> UpsertPolicyAsync(ResourceQuotaPolicy policy, CancellationToken ct = default) =>
            ValueTask.FromResult(new ResourcePolicySnapshot(
                policy,
                CurrentInFlight: 0,
                AvailableConcurrency: policy.MaxConcurrency,
                CurrentBufferedBytes: 0,
                PrimaryWaitReason: ResourceWaitReason.None));

        public ValueTask<ResourcePolicySnapshot?> GetPolicySnapshotAsync(ResourceScopeKey scope, CancellationToken ct = default) =>
            ValueTask.FromResult<ResourcePolicySnapshot?>(null);

        public ValueTask<QuotaScopeOccupancy?> GetScopeOccupancyAsync(ResourceScopeKey scope, CancellationToken ct = default) =>
            ValueTask.FromResult<QuotaScopeOccupancy?>(null);

        public async ValueTask<QuotaGrantReceipt> TryAcquireGrantAsync(QuotaGrantRequest request, CancellationToken ct = default)
        {
            int call = Interlocked.Increment(ref AcquireCalls);
            if (YieldBeforeReturn)
            {
                await Task.Delay(TimeSpan.FromMilliseconds(25), ct).ConfigureAwait(false);
            }

            DateTimeOffset expires = DateTimeOffset.UtcNow.Add(request.GrantTtl ?? TimeSpan.FromSeconds(5));
            if (!Volatile.Read(ref _grantImmediately))
            {
                return new QuotaGrantReceipt(
                    $"g-deny-{call}",
                    0,
                    new PolicyRevision(1),
                    ResourceWaitReason.RateLimit,
                    expires,
                    QuotaGrantState.Active,
                    retryDelay,
                    new Dictionary<ResourceScopeKey, PolicyRevision>());
            }

            return new QuotaGrantReceipt(
                $"g-ok-{call}",
                request.RequestedCount,
                new PolicyRevision(2),
                ResourceWaitReason.None,
                expires,
                QuotaGrantState.Active,
                null,
                new Dictionary<ResourceScopeKey, PolicyRevision>());
        }

        public ValueTask ReturnCreditsAsync(string grantId, WorkerIdentity worker, int completedCount, int unusedReturnedCount, CancellationToken ct = default) =>
            ValueTask.CompletedTask;

        public ValueTask<int> SweepExpiredGrantsAsync(DateTimeOffset utcNow, CancellationToken ct = default) => ValueTask.FromResult(0);

        public ValueTask<int> ConfirmWorkerStoppedAsync(WorkerIdentity stoppedWorker, CancellationToken ct = default) => ValueTask.FromResult(0);
    }
}
