using System.Globalization;
using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Observability;
using Maguire.Abstractions.Ports;
using StackExchange.Redis;

namespace Maguire.Coordination.Redis;

/// <summary>
/// Result of executing an atomic multi-scope Redis Lua quota acquisition evaluation.
/// </summary>
public sealed record RedisLuaAcquireResult(
    bool Acquired,
    int GrantedCount,
    PolicyRevision EffectiveMinRevision,
    ResourceWaitReason WaitReason,
    QuotaGrantState State,
    TimeSpan? SuggestedRetryDelay,
    IReadOnlyDictionary<ResourceScopeKey, PolicyRevision>? ScopeRevisions,
    string? DiagnosticCode = null);

/// <summary>
/// Abstraction over Redis Lua script execution, key state, and Pub/Sub notifications
/// allowing real <see cref="IConnectionMultiplexer"/> execution and deterministic contract verification.
/// </summary>
public interface IRedisQuotaDatabase : IAsyncDisposable
{
    /// <summary>
    /// Ensures the cluster hash-slot sentinel key is initialized, returning <see langword="false"/> if a Redis restart cleared state.
    /// </summary>
    ValueTask<bool> EnsureSentinelAndCheckRestartAsync(string domainTag, string sentinelKey, DateTimeOffset utcNow, CancellationToken ct = default);

    /// <summary>
    /// Atomically upserts a versioned policy under the single hash-slot tag.
    /// </summary>
    ValueTask<ResourcePolicySnapshot> UpsertPolicyAsync(
        string domainTag,
        ResourceQuotaPolicy policy,
        DateTimeOffset utcNow,
        CancellationToken ct = default);

    /// <summary>
    /// Reads policy snapshot for <paramref name="scope"/>.
    /// </summary>
    ValueTask<ResourcePolicySnapshot?> GetPolicySnapshotAsync(
        string domainTag,
        ResourceScopeKey scope,
        CancellationToken ct = default);

    /// <summary>
    /// Reads detailed occupancy (active vs frozen concurrency and rate tokens) for <paramref name="scope"/>.
    /// </summary>
    ValueTask<QuotaScopeOccupancy?> GetScopeOccupancyAsync(
        string domainTag,
        ResourceScopeKey scope,
        DateTimeOffset utcNow,
        CancellationToken ct = default);

    /// <summary>
    /// Lists read-only occupancy snapshots for indexed quota scopes under <paramref name="domainTag"/> (<c>F03</c>).
    /// </summary>
    ValueTask<IReadOnlyList<QuotaScopeOccupancy>> ListScopeOccupanciesAsync(
        string domainTag,
        ResourceScopeKind? kind,
        DateTimeOffset utcNow,
        CancellationToken ct = default) =>
        ValueTask.FromResult<IReadOnlyList<QuotaScopeOccupancy>>([]);

    /// <summary>
    /// Executes an atomic single-slot multi-scope Lua script checking worker fencing, recovery freeze,
    /// concurrency limits, and non-refundable rate token buckets together.
    /// </summary>
    ValueTask<RedisLuaAcquireResult> ExecuteAcquireLuaAsync(
        string domainTag,
        IReadOnlyList<string> singleSlotKeys,
        QuotaGrantRequest request,
        string grantId,
        DateTimeOffset utcNow,
        DateTimeOffset expiresAtUtc,
        CancellationToken ct = default);

    /// <summary>
    /// Idempotently returns completed and unused concurrency slots for <paramref name="grantId"/>.
    /// </summary>
    ValueTask ReturnCreditsAsync(
        string domainTag,
        string grantId,
        WorkerIdentity worker,
        int completedCount,
        int unusedReturnedCount,
        CancellationToken ct = default);

    /// <summary>
    /// Sweeps expired active grants to <see cref="QuotaGrantState.FrozenInFlight"/> WITHOUT freeing slots.
    /// </summary>
    ValueTask<int> SweepExpiredToFrozenAsync(
        string domainTag,
        DateTimeOffset utcNow,
        CancellationToken ct = default);

    /// <summary>
    /// Fences a stopped worker incarnation and safely reclaims active + frozen slots held by that incarnation.
    /// </summary>
    ValueTask<int> ConfirmWorkerStoppedAsync(
        string domainTag,
        WorkerIdentity stoppedWorker,
        DateTimeOffset utcNow,
        CancellationToken ct = default);

    /// <summary>
    /// Publishes a policy revision change wakeup via Redis Pub/Sub.
    /// </summary>
    ValueTask PublishPolicyUpdatedAsync(
        string channelName,
        ResourceScopeKey scope,
        PolicyRevision revision,
        CancellationToken ct = default);

    /// <summary>
    /// Subscribes to policy revision change notifications.
    /// </summary>
    ValueTask SubscribePolicyUpdatedAsync(
        string channelName,
        Action<ResourceScopeKey, PolicyRevision> handler,
        CancellationToken ct = default);
}

/// <summary>
/// Production <see cref="IRedisQuotaDatabase"/> backed by <see cref="IConnectionMultiplexer"/> (<c>StackExchange.Redis</c>)
/// executing atomic single-slot Lua scripts on Redis / Garnet.
/// </summary>
public sealed class StackExchangeRedisQuotaDatabase : IRedisQuotaDatabase
{
    /// <summary>
    /// Atomic single-slot multi-scope Redis Lua script evaluating worker fencing, recovery freeze,
    /// concurrency limits, and non-refundable rate token buckets together.
    /// </summary>
    public const string AcquireLuaScript = """
        -- KEYS[1]: sentinel, KEYS[2]: freeze_until, KEYS[3]: fenced worker, KEYS[4]: grant, KEYS[5]: active_zset, KEYS[6]: worker_grants_set
        -- Remaining KEYS: interleaved policy keys and rate keys
        local nowMs = tonumber(ARGV[1])
        local expiresMs = tonumber(ARGV[2])
        local workerId = ARGV[3]
        local workerInc = tonumber(ARGV[4])
        local requested = tonumber(ARGV[5])
        local consumeRate = tonumber(ARGV[6])
        local grantId = ARGV[7]
        local scopeCount = tonumber(ARGV[8])

        local sentinel = redis.call('GET', KEYS[1])
        if not sentinel then
            return { 0, 0, 0, 3, 2, 'RESTART_FREEZE' }
        end

        local freezeUntil = redis.call('GET', KEYS[2])
        if freezeUntil and tonumber(freezeUntil) > nowMs then
            return { 0, 0, 0, 3, 2, 'RECOVERY_FREEZE' }
        end

        local fencedInc = redis.call('GET', KEYS[3])
        if fencedInc and workerInc <= tonumber(fencedInc) then
            return { 0, 0, 0, 4, 2, 'WORKER_FENCED' }
        end

        local minRev = 0
        for i = 1, scopeCount do
            local pKey = KEYS[6 + (i - 1) * 2 + 1]
            local rKey = KEYS[6 + (i - 1) * 2 + 2]
            local pData = redis.call('HMGET', pKey, 'rev', 'max_conc', 'active', 'frozen', 'max_rps', 'state')
            if not pData[1] then
                return { 0, 0, 0, 3, 0, 'POLICY_MISSING' }
            end
            local rev = tonumber(pData[1])
            if minRev == 0 or rev < minRev then minRev = rev end
            local maxConc = tonumber(pData[2])
            local active = tonumber(pData[3]) or 0
            local frozen = tonumber(pData[4]) or 0
            if maxConc <= 0 or (active + frozen + requested) > maxConc then
                return { 0, 0, minRev, 1, 0, 'CONCURRENCY_EXHAUSTED' }
            end
            if consumeRate == 1 and pData[5] and tonumber(pData[5]) > 0 then
                local rData = redis.call('HMGET', rKey, 'tokens', 'last_ms', 'cap', 'refill')
                local tokens = tonumber(rData[1]) or tonumber(pData[5])
                local lastMs = tonumber(rData[2]) or nowMs
                local cap = tonumber(rData[3]) or tonumber(pData[5])
                local refill = tonumber(rData[4]) or tonumber(pData[5])
                local elapsed = math.max(0, (nowMs - lastMs) / 1000.0)
                tokens = math.min(cap, tokens + elapsed * refill)
                if tokens < requested then
                    return { 0, 0, minRev, 2, 0, 'RATE_LIMITED' }
                end
            end
        end

        local scopeKeysCsv = ''
        for i = 1, scopeCount do
            local pKey = KEYS[6 + (i - 1) * 2 + 1]
            local rKey = KEYS[6 + (i - 1) * 2 + 2]
            if i == 1 then
                scopeKeysCsv = pKey
            else
                scopeKeysCsv = scopeKeysCsv .. ',' .. pKey
            end
            redis.call('HINCRBY', pKey, 'active', requested)
            if consumeRate == 1 then
                local maxRps = redis.call('HGET', pKey, 'max_rps')
                if maxRps and tonumber(maxRps) > 0 then
                    local rData = redis.call('HMGET', rKey, 'tokens', 'last_ms', 'cap', 'refill')
                    local tokens = tonumber(rData[1]) or tonumber(maxRps)
                    local lastMs = tonumber(rData[2]) or nowMs
                    local cap = tonumber(rData[3]) or tonumber(maxRps)
                    local refill = tonumber(rData[4]) or tonumber(maxRps)
                    local elapsed = math.max(0, (nowMs - lastMs) / 1000.0)
                    tokens = math.min(cap, tokens + elapsed * refill) - requested
                    redis.call('HMSET', rKey, 'tokens', tostring(tokens), 'last_ms', tostring(nowMs), 'cap', tostring(cap), 'refill', tostring(refill))
                end
            end
        end

        redis.call('PERSIST', KEYS[4])
        redis.call('HMSET', KEYS[4], 'worker_id', workerId, 'worker_inc', tostring(workerInc), 'granted', tostring(requested), 'settled', '0', 'completed_settled', '0', 'unused_settled', '0', 'state', '0', 'expires_ms', tostring(expiresMs), 'scopes', scopeKeysCsv)
        redis.call('ZADD', KEYS[5], expiresMs, grantId)
        redis.call('SADD', KEYS[6], grantId)
        return { 1, requested, minRev, 0, 0, 'OK' }
        """;

    /// <summary>
    /// Atomic single-slot Redis Lua script for idempotent cumulative grant settlement (<c>return</c>),
    /// TTL freeze (<c>sweep</c>), and worker-incarnation fenced reclaim (<c>reclaim</c>).
    /// </summary>
    public const string SettleOrReclaimGrantLuaScript = """
        -- KEYS[1]: grantKey, KEYS[2]: activeZSet, KEYS[3]: workerGrantsSet
        -- Remaining KEYS: policy keys belonging to this grant
        -- ARGV[1]: grantId, ARGV[2]: mode ('return' | 'sweep' | 'reclaim'),
        -- ARGV[3]: completedCount ('return') or stoppedInc ('reclaim'),
        -- ARGV[4]: expectedWorkerId,
        -- ARGV[5]: unusedReturnedCount ('return'),
        -- ARGV[6]: expectedWorkerInc ('return')
        local gData = redis.call('HMGET', KEYS[1], 'worker_id', 'worker_inc', 'granted', 'settled', 'state', 'completed_settled', 'unused_settled')
        if not gData[1] then return 0 end
        local gWorker = gData[1]
        local gInc = tonumber(gData[2]) or 0
        local granted = tonumber(gData[3]) or 0
        local settled = tonumber(gData[4]) or 0
        local state = tonumber(gData[5]) or 0
        local prevCompleted = tonumber(gData[6]) or 0
        local prevUnused = tonumber(gData[7]) or 0
        local remaining = math.max(0, granted - settled)
        local mode = ARGV[2]

        local function refreshDrainState(pKey)
            local pVals = redis.call('HMGET', pKey, 'max_conc', 'active', 'frozen', 'state')
            if pVals[1] then
                local maxConc = tonumber(pVals[1]) or 0
                local act = math.max(0, tonumber(pVals[2]) or 0)
                local frz = math.max(0, tonumber(pVals[3]) or 0)
                local st = tonumber(pVals[4]) or 0
                if st == 1 and (act + frz) <= maxConc then
                    redis.call('HSET', pKey, 'state', '2')
                end
            end
        end

        if mode == 'return' then
            if state ~= 0 and state ~= 1 then return 0 end
            local reqWorker = ARGV[4] or ''
            local reqInc = tonumber(ARGV[6])
            if reqWorker == '' or gWorker ~= reqWorker then return 0 end
            if not reqInc or gInc ~= reqInc then return 0 end
            local reqCompleted = math.max(0, tonumber(ARGV[3]) or 0)
            local reqUnused = math.max(0, tonumber(ARGV[5]) or 0)
            local newCompleted = math.max(prevCompleted, reqCompleted)
            local newUnused = math.max(prevUnused, reqUnused)
            if (newCompleted + newUnused) > granted then
                newUnused = math.max(prevUnused, math.min(newUnused, granted - newCompleted))
                newCompleted = math.min(newCompleted, granted - newUnused)
            end
            local totalTarget = math.min(granted, newCompleted + newUnused)
            local apply = math.max(0, totalTarget - settled)
            if apply > 0 then
                local field = (state == 0) and 'active' or 'frozen'
                for i = 4, #KEYS do
                    local cur = tonumber(redis.call('HGET', KEYS[i], field)) or 0
                    redis.call('HSET', KEYS[i], field, tostring(math.max(0, cur - apply)))
                    refreshDrainState(KEYS[i])
                end
            end
            if newCompleted ~= prevCompleted or newUnused ~= prevUnused or totalTarget ~= settled then
                redis.call('HMSET', KEYS[1], 'completed_settled', tostring(newCompleted), 'unused_settled', tostring(newUnused), 'settled', tostring(totalTarget))
            end
            if totalTarget >= granted then
                redis.call('HSET', KEYS[1], 'state', '2')
                redis.call('ZREM', KEYS[2], ARGV[1])
                redis.call('SREM', KEYS[3], ARGV[1])
                redis.call('PEXPIRE', KEYS[1], 300000)
            end
            return apply
        elseif mode == 'sweep' then
            if state ~= 0 then return 0 end
            if remaining > 0 then
                for i = 4, #KEYS do
                    local act = tonumber(redis.call('HGET', KEYS[i], 'active')) or 0
                    local frz = tonumber(redis.call('HGET', KEYS[i], 'frozen')) or 0
                    redis.call('HMSET', KEYS[i], 'active', tostring(math.max(0, act - remaining)), 'frozen', tostring(frz + remaining))
                end
            end
            redis.call('HSET', KEYS[1], 'state', '1')
            redis.call('ZREM', KEYS[2], ARGV[1])
            return 1
        elseif mode == 'reclaim' then
            local stoppedInc = tonumber(ARGV[3]) or 0
            if gWorker ~= ARGV[4] or gInc > stoppedInc then return 0 end
            if state ~= 0 and state ~= 1 then return 0 end
            if remaining > 0 then
                local field = (state == 0) and 'active' or 'frozen'
                for i = 4, #KEYS do
                    local cur = tonumber(redis.call('HGET', KEYS[i], field)) or 0
                    redis.call('HSET', KEYS[i], field, tostring(math.max(0, cur - remaining)))
                    refreshDrainState(KEYS[i])
                end
            end
            redis.call('HMSET', KEYS[1], 'settled', tostring(granted), 'state', '3')
            redis.call('ZREM', KEYS[2], ARGV[1])
            redis.call('SREM', KEYS[3], ARGV[1])
            redis.call('PEXPIRE', KEYS[1], 300000)
            return remaining
        end
        return 0
        """;

    private readonly IConnectionMultiplexer _mux;
    private readonly bool _ownsMux;
    private bool _disposed;

    /// <summary>
    /// Initializes a new <see cref="StackExchangeRedisQuotaDatabase"/> wrapping an existing <see cref="IConnectionMultiplexer"/>.
    /// </summary>
    public StackExchangeRedisQuotaDatabase(IConnectionMultiplexer multiplexer, bool ownsMultiplexer = false)
    {
        ArgumentNullException.ThrowIfNull(multiplexer);
        _mux = multiplexer;
        _ownsMux = ownsMultiplexer;
    }

    /// <inheritdoc />
    public async ValueTask<bool> EnsureSentinelAndCheckRestartAsync(
        string domainTag,
        string sentinelKey,
        DateTimeOffset utcNow,
        CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        IDatabase db = _mux.GetDatabase();
        bool existed = await db.KeyExistsAsync(sentinelKey).ConfigureAwait(false);
        if (!existed)
        {
            await db.StringSetAsync(sentinelKey, utcNow.ToUnixTimeMilliseconds().ToString()).ConfigureAwait(false);
            return false;
        }

        return true;
    }

    /// <inheritdoc />
    public async ValueTask<ResourcePolicySnapshot> UpsertPolicyAsync(
        string domainTag,
        ResourceQuotaPolicy policy,
        DateTimeOffset utcNow,
        CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        IDatabase db = _mux.GetDatabase();
        string pKey = $"{{{domainTag}}}:policy:{(int)policy.Scope.Kind}:{policy.Scope.ScopeId}";
        string rKey = $"{{{domainTag}}}:rate:{(int)policy.Scope.Kind}:{policy.Scope.ScopeId}";

        RedisValue[] existing = await db.HashGetAsync(pKey, ["rev", "active", "frozen"]).ConfigureAwait(false);
        long active = existing[1].HasValue ? (long)existing[1] : 0;
        long frozen = existing[2].HasValue ? (long)existing[2] : 0;
        long occupied = active + frozen;

        PolicyEnforcementState effectiveState = occupied > policy.MaxConcurrency
            ? PolicyEnforcementState.Draining
            : (policy.State == PolicyEnforcementState.Draining ? PolicyEnforcementState.Satisfied : policy.State);

        await db.HashSetAsync(pKey,
        [
            new HashEntry("rev", policy.Revision.Value),
            new HashEntry("max_conc", policy.MaxConcurrency),
            new HashEntry("max_rps", policy.MaxRequestsPerSecond.HasValue ? policy.MaxRequestsPerSecond.Value : 0d),
            new HashEntry("max_bytes", policy.MaxBufferedBytes.HasValue ? policy.MaxBufferedBytes.Value : -1L),
            new HashEntry("state", (int)effectiveState),
        ]).ConfigureAwait(false);
        await db.SetAddAsync($"{{{domainTag}}}:policy_index", $"{(int)policy.Scope.Kind}:{policy.Scope.ScopeId}").ConfigureAwait(false);

        if (policy.MaxRequestsPerSecond.HasValue)
        {
            double rps = policy.MaxRequestsPerSecond.Value;
            await db.HashSetAsync(rKey,
            [
                new HashEntry("cap", rps),
                new HashEntry("refill", rps),
                new HashEntry("last_ms", utcNow.ToUnixTimeMilliseconds()),
            ]).ConfigureAwait(false);
        }

        ResourceQuotaPolicy effectivePolicy = new(
            policy.Scope,
            policy.Revision,
            policy.MaxConcurrency,
            policy.MaxRequestsPerSecond,
            policy.MaxBufferedBytes,
            effectiveState);

        return new ResourcePolicySnapshot(
            effectivePolicy,
            (int)occupied,
            Math.Max(0, policy.MaxConcurrency - (int)occupied),
            0,
            ResourceWaitReason.None);
    }

    /// <inheritdoc />
    public async ValueTask<ResourcePolicySnapshot?> GetPolicySnapshotAsync(
        string domainTag,
        ResourceScopeKey scope,
        CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        IDatabase db = _mux.GetDatabase();
        string pKey = $"{{{domainTag}}}:policy:{(int)scope.Kind}:{scope.ScopeId}";
        HashEntry[] entries = await db.HashGetAllAsync(pKey).ConfigureAwait(false);
        if (entries.Length == 0)
        {
            return null;
        }

        Dictionary<string, RedisValue> map = entries.ToDictionary(static e => e.Name.ToString(), static e => e.Value);
        long rev = (long)map["rev"];
        int maxConc = (int)map["max_conc"];
        long active = map.TryGetValue("active", out RedisValue actVal) && actVal.HasValue ? (long)actVal : 0;
        long frozen = map.TryGetValue("frozen", out RedisValue frzVal) && frzVal.HasValue ? (long)frzVal : 0;
        double maxRps = map.TryGetValue("max_rps", out RedisValue rpsVal) && rpsVal.HasValue ? (double)rpsVal : 0;
        long maxBytes = map.TryGetValue("max_bytes", out RedisValue bytesVal) && bytesVal.HasValue ? (long)bytesVal : -1;
        PolicyEnforcementState state = (PolicyEnforcementState)(int)map["state"];

        ResourceQuotaPolicy effectivePolicy = new(
            scope,
            new PolicyRevision(rev),
            maxConc,
            maxRps > 0 ? maxRps : null,
            maxBytes >= 0 ? maxBytes : null,
            state);
        int occupied = checked((int)(active + frozen));

        return new ResourcePolicySnapshot(
            effectivePolicy,
            occupied,
            Math.Max(0, maxConc - occupied),
            0,
            ResourceWaitReason.None);
    }

    /// <inheritdoc />
    public async ValueTask<QuotaScopeOccupancy?> GetScopeOccupancyAsync(
        string domainTag,
        ResourceScopeKey scope,
        DateTimeOffset utcNow,
        CancellationToken ct = default)
    {
        ResourcePolicySnapshot? snap = await GetPolicySnapshotAsync(domainTag, scope, ct).ConfigureAwait(false);
        if (snap is null)
        {
            return null;
        }

        IDatabase db = _mux.GetDatabase();
        string pKey = $"{{{domainTag}}}:policy:{(int)scope.Kind}:{scope.ScopeId}";
        string rKey = $"{{{domainTag}}}:rate:{(int)scope.Kind}:{scope.ScopeId}";
        RedisValue[] counts = await db.HashGetAsync(pKey, ["active", "frozen"]).ConfigureAwait(false);
        int active = counts[0].HasValue ? (int)counts[0] : 0;
        int frozen = counts[1].HasValue ? (int)counts[1] : 0;
        RedisValue tok = await db.HashGetAsync(rKey, "tokens").ConfigureAwait(false);
        double? tokens = tok.HasValue ? (double)tok : snap.Policy.MaxRequestsPerSecond;

        return new QuotaScopeOccupancy(
            scope,
            snap.Policy.Revision,
            snap.Policy.MaxConcurrency,
            snap.Policy.MaxRequestsPerSecond,
            snap.Policy.MaxBufferedBytes,
            snap.Policy.State,
            active,
            frozen,
            Math.Max(0, snap.Policy.MaxConcurrency - active - frozen),
            tokens);
    }

    /// <inheritdoc />
    public async ValueTask<IReadOnlyList<QuotaScopeOccupancy>> ListScopeOccupanciesAsync(
        string domainTag,
        ResourceScopeKind? kind,
        DateTimeOffset utcNow,
        CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        IDatabase db = _mux.GetDatabase();
        RedisValue[] members = await db.SetMembersAsync($"{{{domainTag}}}:policy_index").ConfigureAwait(false);
        if (members.Length == 0)
        {
            return [];
        }

        List<QuotaScopeOccupancy> results = new(members.Length);
        foreach (RedisValue member in members)
        {
            string raw = member.ToString();
            int colon = raw.IndexOf(':', StringComparison.Ordinal);
            if (colon <= 0 || !int.TryParse(raw[..colon], NumberStyles.Integer, CultureInfo.InvariantCulture, out int kindInt))
            {
                continue;
            }

            ResourceScopeKind memberKind = (ResourceScopeKind)kindInt;
            if (!Enum.IsDefined(memberKind) || (kind.HasValue && memberKind != kind.Value))
            {
                continue;
            }

            ResourceScopeKey scope = new(memberKind, raw[(colon + 1)..]);
            QuotaScopeOccupancy? occ = await GetScopeOccupancyAsync(domainTag, scope, utcNow, ct).ConfigureAwait(false);
            if (occ is not null)
            {
                results.Add(occ);
            }
        }

        results.Sort(static (a, b) =>
        {
            int cmp = a.Scope.Kind.CompareTo(b.Scope.Kind);
            return cmp != 0 ? cmp : StringComparer.Ordinal.Compare(a.Scope.ScopeId, b.Scope.ScopeId);
        });
        return results;
    }

    /// <inheritdoc />
    public async ValueTask<RedisLuaAcquireResult> ExecuteAcquireLuaAsync(
        string domainTag,
        IReadOnlyList<string> singleSlotKeys,
        QuotaGrantRequest request,
        string grantId,
        DateTimeOffset utcNow,
        DateTimeOffset expiresAtUtc,
        CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        RedisClusterHashSlotValidator.EnsureSingleHashSlot(singleSlotKeys);

        IDatabase db = _mux.GetDatabase();
        RedisKey[] redisKeys = singleSlotKeys.Select(static k => (RedisKey)k).ToArray();
        RedisValue[] args =
        [
            utcNow.ToUnixTimeMilliseconds(),
            expiresAtUtc.ToUnixTimeMilliseconds(),
            request.Worker.WorkerId.Value,
            request.Worker.Incarnation,
            request.RequestedCount,
            request.ConsumeRateTokens ? 1 : 0,
            grantId,
            request.Scopes.Count,
        ];

        RedisResult raw = await db.ScriptEvaluateAsync(AcquireLuaScript, redisKeys, args).ConfigureAwait(false);
        RedisResult[] arr = (RedisResult[])raw!;
        bool acquired = (int)arr[0] == 1;
        int granted = (int)arr[1];
        long minRev = (long)arr[2];
        ResourceWaitReason reason = (int)arr[3] switch
        {
            1 => ResourceWaitReason.SourceLimit,
            2 => ResourceWaitReason.RateLimit,
            3 => ResourceWaitReason.GrantUnavailable,
            4 => ResourceWaitReason.GrantUnavailable,
            _ => ResourceWaitReason.None,
        };
        QuotaGrantState state = (QuotaGrantState)(int)arr[4];
        string? diagCode = arr.Length > 5 ? (string?)arr[5] : null;

        return new RedisLuaAcquireResult(
            acquired,
            granted,
            new PolicyRevision(minRev),
            reason,
            state,
            reason == ResourceWaitReason.RateLimit ? TimeSpan.FromMilliseconds(50) : null,
            null,
            diagCode);
    }

    /// <inheritdoc />
    public async ValueTask ReturnCreditsAsync(
        string domainTag,
        string grantId,
        WorkerIdentity worker,
        int completedCount,
        int unusedReturnedCount,
        CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        ArgumentOutOfRangeException.ThrowIfNegative(completedCount);
        ArgumentOutOfRangeException.ThrowIfNegative(unusedReturnedCount);
        if (completedCount == 0 && unusedReturnedCount == 0)
        {
            return;
        }

        IDatabase db = _mux.GetDatabase();
        IReadOnlyList<string>? grantKeys = await BuildGrantLifecycleKeysAsync(db, domainTag, grantId, worker.WorkerId.Value).ConfigureAwait(false);
        if (grantKeys is null)
        {
            return;
        }

        RedisKey[] redisKeys = grantKeys.Select(static k => (RedisKey)k).ToArray();
        RedisValue[] args =
        [
            grantId,
            "return",
            completedCount,
            worker.WorkerId.Value,
            unusedReturnedCount,
            worker.Incarnation,
        ];
        await db.ScriptEvaluateAsync(SettleOrReclaimGrantLuaScript, redisKeys, args).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async ValueTask<int> SweepExpiredToFrozenAsync(
        string domainTag,
        DateTimeOffset utcNow,
        CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        IDatabase db = _mux.GetDatabase();
        string zKey = $"{{{domainTag}}}:grants_active";
        RedisValue[] expired = await db.SortedSetRangeByScoreAsync(zKey, double.NegativeInfinity, utcNow.ToUnixTimeMilliseconds()).ConfigureAwait(false);
        int count = 0;
        foreach (RedisValue val in expired)
        {
            string grantId = val.ToString();
            IReadOnlyList<string>? grantKeys = await BuildGrantLifecycleKeysAsync(db, domainTag, grantId, fallbackWorkerId: null).ConfigureAwait(false);
            if (grantKeys is null)
            {
                await db.SortedSetRemoveAsync(zKey, grantId).ConfigureAwait(false);
                continue;
            }

            RedisKey[] redisKeys = grantKeys.Select(static k => (RedisKey)k).ToArray();
            RedisValue[] args = [grantId, "sweep", 0, string.Empty, 0, 0];
            RedisResult swept = await db.ScriptEvaluateAsync(SettleOrReclaimGrantLuaScript, redisKeys, args).ConfigureAwait(false);
            if ((int)swept == 1)
            {
                count++;
            }
        }

        return count;
    }

    /// <inheritdoc />
    public async ValueTask<int> ConfirmWorkerStoppedAsync(
        string domainTag,
        WorkerIdentity stoppedWorker,
        DateTimeOffset utcNow,
        CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        IDatabase db = _mux.GetDatabase();
        string fKey = $"{{{domainTag}}}:fenced:{stoppedWorker.WorkerId.Value}";
        RedisValue prevFence = await db.StringGetAsync(fKey).ConfigureAwait(false);
        long nextFence = prevFence.HasValue ? Math.Max((long)prevFence, stoppedWorker.Incarnation) : stoppedWorker.Incarnation;
        await db.StringSetAsync(fKey, nextFence).ConfigureAwait(false);

        string wSetKey = $"{{{domainTag}}}:worker_grants:{stoppedWorker.WorkerId.Value}";
        RedisValue[] grantIds = await db.SetMembersAsync(wSetKey).ConfigureAwait(false);
        int reclaimedTotal = 0;

        foreach (RedisValue val in grantIds)
        {
            string grantId = val.ToString();
            IReadOnlyList<string>? grantKeys = await BuildGrantLifecycleKeysAsync(db, domainTag, grantId, stoppedWorker.WorkerId.Value).ConfigureAwait(false);
            if (grantKeys is null)
            {
                await db.SetRemoveAsync(wSetKey, grantId).ConfigureAwait(false);
                continue;
            }

            RedisKey[] redisKeys = grantKeys.Select(static k => (RedisKey)k).ToArray();
            RedisValue[] args = [grantId, "reclaim", stoppedWorker.Incarnation, stoppedWorker.WorkerId.Value, 0, stoppedWorker.Incarnation];
            RedisResult res = await db.ScriptEvaluateAsync(SettleOrReclaimGrantLuaScript, redisKeys, args).ConfigureAwait(false);
            reclaimedTotal += Math.Max(0, (int)res);
        }

        return reclaimedTotal;
    }

    private static async ValueTask<IReadOnlyList<string>?> BuildGrantLifecycleKeysAsync(
        IDatabase db,
        string domainTag,
        string grantId,
        string? fallbackWorkerId)
    {
        string gKey = $"{{{domainTag}}}:grant:{grantId}";
        RedisValue[] meta = await db.HashGetAsync(gKey, ["worker_id", "scopes"]).ConfigureAwait(false);
        if (!meta[0].HasValue)
        {
            return null;
        }

        string workerId = meta[0].ToString();
        if (string.IsNullOrWhiteSpace(workerId))
        {
            workerId = fallbackWorkerId ?? "unknown";
        }

        List<string> keys =
        [
            gKey,
            $"{{{domainTag}}}:grants_active",
            $"{{{domainTag}}}:worker_grants:{workerId}",
        ];

        if (meta[1].HasValue)
        {
            string scopesCsv = meta[1].ToString();
            if (!string.IsNullOrWhiteSpace(scopesCsv))
            {
                foreach (string scopeKey in scopesCsv.Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries))
                {
                    keys.Add(scopeKey);
                }
            }
        }

        RedisClusterHashSlotValidator.EnsureSingleHashSlot(keys);
        return keys;
    }

    /// <inheritdoc />
    public async ValueTask PublishPolicyUpdatedAsync(
        string channelName,
        ResourceScopeKey scope,
        PolicyRevision revision,
        CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        ISubscriber sub = _mux.GetSubscriber();
        string payload = $"{(int)scope.Kind}|{scope.ScopeId}|{revision.Value}";
        await sub.PublishAsync(RedisChannel.Literal(channelName), payload).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async ValueTask SubscribePolicyUpdatedAsync(
        string channelName,
        Action<ResourceScopeKey, PolicyRevision> handler,
        CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        ISubscriber sub = _mux.GetSubscriber();
        await sub.SubscribeAsync(RedisChannel.Literal(channelName), (_, message) =>
        {
            string raw = message.ToString();
            string[] parts = raw.Split('|', 3);
            if (parts.Length == 3 &&
                int.TryParse(parts[0], out int kindInt) &&
                long.TryParse(parts[2], out long rev))
            {
                handler(new ResourceScopeKey((ResourceScopeKind)kindInt, parts[1]), new PolicyRevision(rev));
            }
        }).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async ValueTask DisposeAsync()
    {
        if (_disposed)
        {
            return;
        }

        _disposed = true;
        if (_ownsMux)
        {
            await _mux.DisposeAsync().ConfigureAwait(false);
        }
    }
}
