using System.Globalization;
using System.Text.Json;
using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Observability;
using Maguire.Abstractions.Ports;
using Npgsql;
using NpgsqlTypes;

namespace Maguire.Persistence.PostgreSql;

/// <summary>
/// Options configuring <see cref="PostgresQuotaGrantAuthority"/>.
/// </summary>
public sealed class PostgresQuotaGrantAuthorityOptions
{
    /// <summary>
    /// Gets or sets the <see cref="System.TimeProvider"/> used for grant TTLs and rate-bucket refills.
    /// When left at <see cref="TimeProvider.System"/> (production default), authoritative PostgreSQL
    /// <c>clock_timestamp()</c> is used directly inside transactions to eliminate worker clock skew.
    /// </summary>
    public TimeProvider TimeProvider { get; init; } = TimeProvider.System;

    /// <summary>
    /// Gets or sets whether PostgreSQL <c>LISTEN/NOTIFY</c> policy-update notifications are enabled
    /// when subscribers attach to <see cref="IQuotaPolicyChangeNotifier.PolicyUpdated"/>.
    /// </summary>
    public bool EnablePolicyNotifications { get; init; } = true;
}

/// <summary>
/// Authoritative PostgreSQL 16 implementation of <see cref="IQuotaGrantAuthority"/>
/// (<c>TECHNICAL-SPEC.md</c> §12.3.4, <c>08-CONCURRENCY-OPTIONS.md</c> §4.1, <c>A01</c>, <c>A05</c>, <c>A08</c>).
/// Enforces deterministic <c>(scope_kind ASC, scope_id COLLATE "C" ASC)</c> row locking and
/// <c>ORDER BY hashtextextended(...)</c> advisory locking, PostgreSQL <c>clock_timestamp()</c> rate-bucket refills
/// with monotonic <c>GREATEST(last_refill_at, @now)</c> guard, wildcard (<c>"*"</c>) default policy inheritance
/// with rollback-on-denial materialization, dynamic propagation, and idle pruning, persistent
/// <c>cluster.fenced_worker</c> incarnation fencing, and PostgreSQL <c>LISTEN/NOTIFY</c> policy updates.
/// </summary>
public sealed class PostgresQuotaGrantAuthority : IQuotaGrantAuthority, IQuotaPolicyChangeNotifier, IQuotaScopeInspector, IAsyncDisposable
{
    private const string NotifyChannel = "maguire_quota_policy";
    private const string WildcardScopeId = "*";
    private const string WildcardAdvisoryPrefix = "maguire_quota_wildcard_default:";
    private const string ScopeAdvisoryPrefix = "maguire_quota_scope:";

    private readonly NpgsqlDataSource _dataSource;
    private readonly bool _ownsDataSource;
    private readonly PostgresQuotaGrantAuthorityOptions _options;
    private readonly bool _useServerClock;
    private readonly Lock _listenerLock = new();
    private CancellationTokenSource? _listenerCts;
    private Task? _listenerTask;
    private Action<ResourceScopeKey, PolicyRevision>? _policyUpdated;
    private int _disposed;

    /// <summary>
    /// Initializes a new <see cref="PostgresQuotaGrantAuthority"/> creating an owned <see cref="NpgsqlDataSource"/>.
    /// </summary>
    public PostgresQuotaGrantAuthority(string connectionString, PostgresQuotaGrantAuthorityOptions? options = null)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(connectionString);
        _dataSource = NpgsqlDataSource.Create(connectionString);
        _ownsDataSource = true;
        _options = options ?? new PostgresQuotaGrantAuthorityOptions();
        _useServerClock = ReferenceEquals(_options.TimeProvider, TimeProvider.System);
    }

    /// <summary>
    /// Initializes a new <see cref="PostgresQuotaGrantAuthority"/> wrapping an existing <see cref="NpgsqlDataSource"/>.
    /// </summary>
    public PostgresQuotaGrantAuthority(NpgsqlDataSource dataSource, PostgresQuotaGrantAuthorityOptions? options = null)
    {
        ArgumentNullException.ThrowIfNull(dataSource);
        _dataSource = dataSource;
        _ownsDataSource = false;
        _options = options ?? new PostgresQuotaGrantAuthorityOptions();
        _useServerClock = ReferenceEquals(_options.TimeProvider, TimeProvider.System);
    }

    /// <inheritdoc />
    public event Action<ResourceScopeKey, PolicyRevision>? PolicyUpdated
    {
        add
        {
            _policyUpdated += value;
            EnsurePolicyListenerStarted();
        }
        remove
        {
            _policyUpdated -= value;
        }
    }

    /// <summary>
    /// Applies idempotent multi-schema DDL migrations to the target PostgreSQL database.
    /// </summary>
    public ValueTask InitializeAsync(CancellationToken ct = default) =>
        PostgresDatabaseMigrator.MigrateAsync(_dataSource, ct);

    /// <inheritdoc />
    public async ValueTask<ResourcePolicySnapshot> UpsertPolicyAsync(
        ResourceQuotaPolicy policy,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(policy);
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        ValidatePolicy(policy);

        bool isWildcard = IsWildcardScope(policy.Scope);

        await using NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using NpgsqlTransaction tx = await conn.BeginTransactionAsync(ct).ConfigureAwait(false);

        // Level 0b: wildcard "*" upserts take an exclusive per-kind advisory lock (blocking concurrent shared readers
        // materializing from "*"); explicit concrete scope upserts take the concrete scope advisory lock so they never
        // race with speculative materialization.
        if (isWildcard)
        {
            await AcquireAdvisoryLocksAsync(
                conn,
                tx,
                [$"{WildcardAdvisoryPrefix}{(int)policy.Scope.Kind}"],
                shared: false,
                ct).ConfigureAwait(false);
        }
        else if (policy.Scope.Kind != ResourceScopeKind.Global)
        {
            await AcquireAdvisoryLocksAsync(
                conn,
                tx,
                [$"{ScopeAdvisoryPrefix}{(int)policy.Scope.Kind}:{policy.Scope.ScopeId}"],
                shared: false,
                ct).ConfigureAwait(false);
        }

        DateTimeOffset now = await GetAuthoritativeNowAsync(conn, tx, ct).ConfigureAwait(false);

        int existingActive = 0;
        int existingFrozen = 0;
        await using (NpgsqlCommand selectCmd = new("""
            SELECT policy_revision, active_concurrency, frozen_concurrency
            FROM cluster.resource_policy
            WHERE scope_kind = @kind AND scope_id = @id
            FOR UPDATE;
            """, conn, tx))
        {
            selectCmd.Parameters.AddWithValue("@kind", (int)policy.Scope.Kind);
            selectCmd.Parameters.AddWithValue("@id", policy.Scope.ScopeId);

            await using NpgsqlDataReader reader = await selectCmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
            if (await reader.ReadAsync(ct).ConfigureAwait(false))
            {
                long currentRevision = reader.GetInt64(0);
                if (policy.Revision.Value < currentRevision)
                {
                    throw new InvalidOperationException(
                        $"Cannot apply stale policy revision {policy.Revision} < {currentRevision} for scope {policy.Scope}.");
                }

                existingActive = reader.GetInt32(1);
                existingFrozen = reader.GetInt32(2);
            }
        }

        int totalOccupied = existingActive + existingFrozen;
        PolicyEnforcementState effectiveState = totalOccupied > policy.MaxConcurrency
            ? PolicyEnforcementState.Draining
            : (policy.State == PolicyEnforcementState.Draining
                ? PolicyEnforcementState.Satisfied
                : policy.State);

        await using (NpgsqlCommand upsertCmd = new("""
            INSERT INTO cluster.resource_policy (
                scope_kind, scope_id, policy_revision, max_concurrency, max_rps, max_buffered_bytes,
                enforcement_state, active_concurrency, frozen_concurrency, is_inherited_default, updated_at)
            VALUES (
                @kind, @id, @revision, @max_concurrency, @max_rps, @max_buffered_bytes,
                @state, 0, 0, FALSE, @now)
            ON CONFLICT (scope_kind, scope_id) DO UPDATE
                SET policy_revision = EXCLUDED.policy_revision,
                    max_concurrency = EXCLUDED.max_concurrency,
                    max_rps = EXCLUDED.max_rps,
                    max_buffered_bytes = EXCLUDED.max_buffered_bytes,
                    enforcement_state = EXCLUDED.enforcement_state,
                    is_inherited_default = FALSE,
                    updated_at = EXCLUDED.updated_at;
            """, conn, tx))
        {
            upsertCmd.Parameters.AddWithValue("@kind", (int)policy.Scope.Kind);
            upsertCmd.Parameters.AddWithValue("@id", policy.Scope.ScopeId);
            upsertCmd.Parameters.AddWithValue("@revision", policy.Revision.Value);
            upsertCmd.Parameters.AddWithValue("@max_concurrency", policy.MaxConcurrency);
            upsertCmd.Parameters.Add(new NpgsqlParameter("@max_rps", NpgsqlDbType.Double)
            {
                Value = policy.MaxRequestsPerSecond.HasValue ? policy.MaxRequestsPerSecond.Value : DBNull.Value,
            });
            upsertCmd.Parameters.Add(new NpgsqlParameter("@max_buffered_bytes", NpgsqlDbType.Bigint)
            {
                Value = policy.MaxBufferedBytes.HasValue ? policy.MaxBufferedBytes.Value : DBNull.Value,
            });
            upsertCmd.Parameters.AddWithValue("@state", (int)effectiveState);
            upsertCmd.Parameters.Add(new NpgsqlParameter("@now", NpgsqlDbType.TimestampTz) { Value = now });
            await upsertCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        }

        await UpsertRateBucketInTxAsync(conn, tx, policy.Scope, policy.MaxRequestsPerSecond, now, ct).ConfigureAwait(false);

        List<ResourceScopeKey> notifiedScopes = [policy.Scope];
        if (isWildcard)
        {
            // Propagate wildcard "*" default policy changes to all active inherited concrete rows of the same kind
            // and prune idle inherited rows in canonical COLLATE "C" order.
            List<(string ScopeId, int Active, int Frozen)> inheritedRows = [];
            await using (NpgsqlCommand inhSelect = new("""
                SELECT scope_id, active_concurrency, frozen_concurrency
                FROM cluster.resource_policy
                WHERE scope_kind = @kind
                  AND is_inherited_default = TRUE
                ORDER BY scope_id COLLATE "C" ASC
                FOR UPDATE;
                """, conn, tx))
            {
                inhSelect.Parameters.AddWithValue("@kind", (int)policy.Scope.Kind);
                await using NpgsqlDataReader reader = await inhSelect.ExecuteReaderAsync(ct).ConfigureAwait(false);
                while (await reader.ReadAsync(ct).ConfigureAwait(false))
                {
                    inheritedRows.Add((reader.GetString(0), reader.GetInt32(1), reader.GetInt32(2)));
                }
            }

            foreach ((string childScopeId, int childActive, int childFrozen) in inheritedRows)
            {
                ResourceScopeKey childScope = new(policy.Scope.Kind, childScopeId);
                int childOccupied = childActive + childFrozen;
                if (childOccupied == 0 && await CanPruneIdleInheritedRateBucketAsync(conn, tx, childScope, now, ct).ConfigureAwait(false))
                {
                    await DeleteInheritedRowInTxAsync(conn, tx, childScope, ct).ConfigureAwait(false);
                    notifiedScopes.Add(childScope);
                    continue;
                }

                PolicyEnforcementState childState = childOccupied > policy.MaxConcurrency
                    ? PolicyEnforcementState.Draining
                    : (policy.State == PolicyEnforcementState.Draining
                        ? PolicyEnforcementState.Satisfied
                        : policy.State);

                await using (NpgsqlCommand propCmd = new("""
                    UPDATE cluster.resource_policy
                    SET policy_revision = GREATEST(policy_revision, @revision),
                        max_concurrency = @max_concurrency,
                        max_rps = @max_rps,
                        max_buffered_bytes = @max_buffered_bytes,
                        enforcement_state = @state,
                        updated_at = @now
                    WHERE scope_kind = @kind
                      AND scope_id = @id
                      AND is_inherited_default = TRUE;
                    """, conn, tx))
                {
                    propCmd.Parameters.AddWithValue("@revision", policy.Revision.Value);
                    propCmd.Parameters.AddWithValue("@max_concurrency", policy.MaxConcurrency);
                    propCmd.Parameters.Add(new NpgsqlParameter("@max_rps", NpgsqlDbType.Double)
                    {
                        Value = policy.MaxRequestsPerSecond.HasValue ? policy.MaxRequestsPerSecond.Value : DBNull.Value,
                    });
                    propCmd.Parameters.Add(new NpgsqlParameter("@max_buffered_bytes", NpgsqlDbType.Bigint)
                    {
                        Value = policy.MaxBufferedBytes.HasValue ? policy.MaxBufferedBytes.Value : DBNull.Value,
                    });
                    propCmd.Parameters.AddWithValue("@state", (int)childState);
                    propCmd.Parameters.Add(new NpgsqlParameter("@now", NpgsqlDbType.TimestampTz) { Value = now });
                    propCmd.Parameters.AddWithValue("@kind", (int)childScope.Kind);
                    propCmd.Parameters.AddWithValue("@id", childScope.ScopeId);
                    await propCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
                }

                await UpsertRateBucketInTxAsync(conn, tx, childScope, policy.MaxRequestsPerSecond, now, ct).ConfigureAwait(false);
                notifiedScopes.Add(childScope);
            }
        }

        await using (NpgsqlBatch notifyBatch = new(conn, tx))
        {
            foreach (ResourceScopeKey notified in notifiedScopes)
            {
                NpgsqlBatchCommand notifyCmd = new("SELECT pg_notify(@channel, @payload);");
                notifyCmd.Parameters.AddWithValue("@channel", NotifyChannel);
                notifyCmd.Parameters.AddWithValue("@payload", $"{(int)notified.Kind}|{policy.Revision.Value}|{notified.ScopeId}");
                notifyBatch.BatchCommands.Add(notifyCmd);
            }

            await notifyBatch.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        }

        await tx.CommitAsync(ct).ConfigureAwait(false);

        foreach (ResourceScopeKey notified in notifiedScopes)
        {
            _policyUpdated?.Invoke(notified, policy.Revision);
        }

        ResourceQuotaPolicy effectivePolicy = policy with { State = effectiveState };
        int available = Math.Max(0, policy.MaxConcurrency - totalOccupied);
        ResourceWaitReason waitReason = available == 0 ? MapLimitWaitReason(policy.Scope.Kind) : ResourceWaitReason.None;
        return new ResourcePolicySnapshot(effectivePolicy, totalOccupied, available, 0, waitReason);
    }

    /// <inheritdoc />
    public async ValueTask<ResourcePolicySnapshot?> GetPolicySnapshotAsync(
        ResourceScopeKey scope,
        CancellationToken ct = default)
    {
        QuotaScopeOccupancy? occupancy = await GetScopeOccupancyAsync(scope, ct).ConfigureAwait(false);
        if (occupancy is null)
        {
            return null;
        }

        ResourceQuotaPolicy policy = new(
            occupancy.Scope,
            occupancy.PolicyRevision,
            occupancy.MaxConcurrency,
            occupancy.MaxRequestsPerSecond,
            occupancy.MaxBufferedBytes,
            occupancy.EnforcementState);

        int occupied = occupancy.ActiveConcurrency + occupancy.FrozenConcurrency;
        ResourceWaitReason waitReason = occupancy.AvailableConcurrency == 0
            ? MapLimitWaitReason(scope.Kind)
            : ResourceWaitReason.None;

        return new ResourcePolicySnapshot(policy, occupied, occupancy.AvailableConcurrency, 0, waitReason);
    }

    /// <inheritdoc />
    public async ValueTask<QuotaScopeOccupancy?> GetScopeOccupancyAsync(
        ResourceScopeKey scope,
        CancellationToken ct = default)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);

        await using NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        DateTimeOffset now = await GetAuthoritativeNowAsync(conn, tx: null, ct).ConfigureAwait(false);

        await using NpgsqlCommand cmd = new("""
            SELECT p.policy_revision, p.max_concurrency, p.max_rps, p.max_buffered_bytes,
                   p.enforcement_state, p.active_concurrency, p.frozen_concurrency,
                   b.available_tokens, b.last_refill_at, b.capacity, b.refill_per_sec
            FROM cluster.resource_policy p
            LEFT JOIN cluster.rate_bucket b
                ON b.scope_kind = p.scope_kind AND b.scope_id = p.scope_id
            WHERE p.scope_kind = @kind AND p.scope_id = @id;
            """, conn);
        cmd.Parameters.AddWithValue("@kind", (int)scope.Kind);
        cmd.Parameters.AddWithValue("@id", scope.ScopeId);

        await using NpgsqlDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        if (!await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            return null;
        }

        PolicyRevision revision = new(reader.GetInt64(0));
        int maxConcurrency = reader.GetInt32(1);
        double? maxRps = reader.IsDBNull(2) ? null : reader.GetDouble(2);
        long? maxBufferedBytes = reader.IsDBNull(3) ? null : reader.GetInt64(3);
        PolicyEnforcementState state = (PolicyEnforcementState)reader.GetInt32(4);
        int active = reader.GetInt32(5);
        int frozen = reader.GetInt32(6);

        double? availableTokens = null;
        if (!reader.IsDBNull(7))
        {
            double stored = reader.GetDouble(7);
            DateTimeOffset lastRefill = reader.GetFieldValue<DateTimeOffset>(8).ToUniversalTime();
            double capacity = reader.GetDouble(9);
            double refill = reader.GetDouble(10);
            double elapsedSec = Math.Max(0.0, (now - lastRefill).TotalSeconds);
            availableTokens = Math.Min(capacity, stored + (elapsedSec * refill));
        }

        int availableConcurrency = Math.Max(0, maxConcurrency - (active + frozen));
        return new QuotaScopeOccupancy(
            scope,
            revision,
            maxConcurrency,
            maxRps,
            maxBufferedBytes,
            state,
            active,
            frozen,
            availableConcurrency,
            availableTokens);
    }

    /// <inheritdoc />
    public async ValueTask<IReadOnlyList<QuotaScopeOccupancy>> ListScopeOccupanciesAsync(
        ResourceScopeKind? kind = null,
        CancellationToken ct = default)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);

        await using NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        DateTimeOffset now = await GetAuthoritativeNowAsync(conn, tx: null, ct).ConfigureAwait(false);

        await using NpgsqlCommand cmd = new("""
            SELECT p.scope_kind, p.scope_id, p.policy_revision, p.max_concurrency, p.max_rps, p.max_buffered_bytes,
                   p.enforcement_state, p.active_concurrency, p.frozen_concurrency,
                   b.available_tokens, b.last_refill_at, b.capacity, b.refill_per_sec
            FROM cluster.resource_policy p
            LEFT JOIN cluster.rate_bucket b
                ON b.scope_kind = p.scope_kind AND b.scope_id = p.scope_id
            WHERE (@kind IS NULL OR p.scope_kind = @kind)
            ORDER BY p.scope_kind ASC, p.scope_id COLLATE "C" ASC;
            """, conn);
        cmd.Parameters.Add(new NpgsqlParameter("@kind", NpgsqlDbType.Integer)
        {
            Value = kind.HasValue ? (int)kind.Value : DBNull.Value,
        });

        List<QuotaScopeOccupancy> list = [];
        await using NpgsqlDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        while (await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            ResourceScopeKey scope = new((ResourceScopeKind)reader.GetInt32(0), reader.GetString(1));
            PolicyRevision revision = new(reader.GetInt64(2));
            int maxConcurrency = reader.GetInt32(3);
            double? maxRps = reader.IsDBNull(4) ? null : reader.GetDouble(4);
            long? maxBufferedBytes = reader.IsDBNull(5) ? null : reader.GetInt64(5);
            PolicyEnforcementState state = (PolicyEnforcementState)reader.GetInt32(6);
            int active = reader.GetInt32(7);
            int frozen = reader.GetInt32(8);

            double? availableTokens = null;
            if (!reader.IsDBNull(9))
            {
                double stored = reader.GetDouble(9);
                DateTimeOffset lastRefill = reader.GetFieldValue<DateTimeOffset>(10).ToUniversalTime();
                double capacity = reader.GetDouble(11);
                double refill = reader.GetDouble(12);
                double elapsedSec = Math.Max(0.0, (now - lastRefill).TotalSeconds);
                availableTokens = Math.Min(capacity, stored + (elapsedSec * refill));
            }

            int availableConcurrency = Math.Max(0, maxConcurrency - (active + frozen));
            list.Add(new QuotaScopeOccupancy(
                scope,
                revision,
                maxConcurrency,
                maxRps,
                maxBufferedBytes,
                state,
                active,
                frozen,
                availableConcurrency,
                availableTokens));
        }

        return list;
    }

    /// <inheritdoc />
    public async ValueTask<QuotaGrantReceipt> TryAcquireGrantAsync(
        QuotaGrantRequest request,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(request.RequestedCount);

        List<ResourceScopeKey> canonicalScopes = CanonicalizeScopes(request.Scopes);
        TimeSpan ttl = request.GrantTtl ?? TimeSpan.FromSeconds(30);
        if (ttl <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(request), "GrantTtl must be positive.");
        }

        string grantId = string.IsNullOrWhiteSpace(request.GrantId)
            ? $"grant-{Guid.NewGuid():N}"
            : request.GrantId.Trim();

        int[] kinds = canonicalScopes.Select(static s => (int)s.Kind).ToArray();
        string[] ids = canonicalScopes.Select(static s => s.ScopeId).ToArray();

        List<ResourceScopeKey> wildcardEligibleScopes = [];
        HashSet<int> wildcardEligibleKinds = [];
        foreach (ResourceScopeKey s in canonicalScopes)
        {
            if (s.Kind != ResourceScopeKind.Global && !string.Equals(s.ScopeId, WildcardScopeId, StringComparison.Ordinal))
            {
                wildcardEligibleScopes.Add(s);
                wildcardEligibleKinds.Add((int)s.Kind);
            }
        }

        await using NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using NpgsqlTransaction tx = await conn.BeginTransactionAsync(ct).ConfigureAwait(false);

        // Level 0a: Reject grants from any fenced worker incarnation.
        await using (NpgsqlCommand fenceCmd = new("""
            SELECT max_fenced_incarnation
            FROM cluster.fenced_worker
            WHERE worker_id = @worker_id
            FOR SHARE;
            """, conn, tx))
        {
            fenceCmd.Parameters.AddWithValue("@worker_id", request.Worker.WorkerId.Value);
            object? scalar = await fenceCmd.ExecuteScalarAsync(ct).ConfigureAwait(false);
            if (scalar is long maxFenced && request.Worker.Incarnation <= maxFenced)
            {
                DateTimeOffset fencedNow = await GetAuthoritativeNowAsync(conn, tx, ct).ConfigureAwait(false);
                await tx.RollbackAsync(ct).ConfigureAwait(false);
                return new QuotaGrantReceipt(
                    grantId,
                    0,
                    PolicyRevision.Zero,
                    ResourceWaitReason.GrantUnavailable,
                    fencedNow.Add(ttl),
                    QuotaGrantState.ReclaimedAfterFence);
            }
        }

        // Level 0b: Acquire SHARED advisory locks on wildcard-eligible scope kinds in ORDER BY hashtextextended(...) order
        // so wildcard "*" updates cannot race with speculative concrete materialization.
        if (wildcardEligibleKinds.Count > 0)
        {
            string[] wildcardLockKeys = wildcardEligibleKinds
                .Select(static k => $"{WildcardAdvisoryPrefix}{k.ToString(CultureInfo.InvariantCulture)}")
                .ToArray();
            await AcquireAdvisoryLocksAsync(conn, tx, wildcardLockKeys, shared: true, ct).ConfigureAwait(false);
        }

        // Read authoritative clock AFTER Level 0 locks.
        DateTimeOffset now = await GetAuthoritativeNowAsync(conn, tx, ct).ConfigureAwait(false);
        DateTimeOffset expiresAt = now.Add(ttl);

        // Speculatively materialize missing concrete scopes from matching wildcard "*" default policies.
        // Because this happens inside the uncommitted transaction, ANY grant denial rolls back cleanly leaving 0 orphan rows!
        Dictionary<ResourceScopeKind, WildcardPolicyTemplate>? wildcardTemplates = null;
        List<ResourceScopeKey> candidateMaterialize = [];
        if (wildcardEligibleKinds.Count > 0)
        {
            wildcardTemplates = await ReadWildcardTemplatesInTxAsync(
                conn,
                tx,
                wildcardEligibleKinds.ToArray(),
                ct).ConfigureAwait(false);

            if (wildcardTemplates.Count > 0)
            {
                foreach (ResourceScopeKey scope in wildcardEligibleScopes)
                {
                    if (wildcardTemplates.ContainsKey(scope.Kind))
                    {
                        candidateMaterialize.Add(scope);
                    }
                }

                if (candidateMaterialize.Count > 0)
                {
                    // Acquire deterministic per-concrete-scope advisory locks via ORDER BY hashtextextended(...)
                    // to serialize concurrent materializations and idle pruning of the same concrete scope without deadlocks.
                    string[] scopeLockKeys = candidateMaterialize
                        .Select(static s => $"{ScopeAdvisoryPrefix}{(int)s.Kind}:{s.ScopeId}")
                        .ToArray();
                    await AcquireAdvisoryLocksAsync(conn, tx, scopeLockKeys, shared: false, ct).ConfigureAwait(false);

                    // Re-read authoritative clock AFTER acquiring advisory locks.
                    now = await GetAuthoritativeNowAsync(conn, tx, ct).ConfigureAwait(false);
                    expiresAt = now.Add(ttl);

                    await MaterializeCandidateScopesInTxAsync(conn, tx, candidateMaterialize, wildcardTemplates, now, ct)
                        .ConfigureAwait(false);
                }
            }
        }

        // Level 1: Lock all matching policy rows in canonical (scope_kind ASC, scope_id COLLATE "C" ASC) order.
        // Verify every wildcard-eligible materialized scope is present in lockedPolicies; if a concurrent pruner
        // deleted a row just before advisory lock acquisition, re-materialize while holding the exclusive scope advisory lock!
        List<LockedPolicyRow> lockedPolicies = [];
        if (canonicalScopes.Count > 0)
        {
            const int maxLockMaterializeAttempts = 4;
            for (int attempt = 0; attempt < maxLockMaterializeAttempts; attempt++)
            {
                lockedPolicies.Clear();
                await using (NpgsqlCommand policyCmd = new("""
                    SELECT p.scope_kind, p.scope_id, p.policy_revision, p.max_concurrency,
                           p.active_concurrency, p.frozen_concurrency
                    FROM cluster.resource_policy p
                    INNER JOIN UNNEST(@kinds, @ids) AS req(k, i)
                        ON p.scope_kind = req.k AND p.scope_id = req.i
                    ORDER BY p.scope_kind ASC, p.scope_id COLLATE "C" ASC
                    FOR UPDATE OF p;
                    """, conn, tx))
                {
                    policyCmd.Parameters.Add(new NpgsqlParameter("@kinds", NpgsqlDbType.Array | NpgsqlDbType.Integer) { Value = kinds });
                    policyCmd.Parameters.Add(new NpgsqlParameter("@ids", NpgsqlDbType.Array | NpgsqlDbType.Text) { Value = ids });

                    await using NpgsqlDataReader reader = await policyCmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
                    while (await reader.ReadAsync(ct).ConfigureAwait(false))
                    {
                        lockedPolicies.Add(new LockedPolicyRow(
                            new ResourceScopeKey((ResourceScopeKind)reader.GetInt32(0), reader.GetString(1)),
                            new PolicyRevision(reader.GetInt64(2)),
                            reader.GetInt32(3),
                            reader.GetInt32(4),
                            reader.GetInt32(5)));
                    }
                }

                if (candidateMaterialize.Count == 0 || wildcardTemplates is null)
                {
                    break;
                }

                List<ResourceScopeKey>? missingMaterialized = null;
                foreach (ResourceScopeKey requiredScope in candidateMaterialize)
                {
                    bool found = false;
                    for (int i = 0; i < lockedPolicies.Count; i++)
                    {
                        if (lockedPolicies[i].Scope.Equals(requiredScope))
                        {
                            found = true;
                            break;
                        }
                    }

                    if (!found)
                    {
                        missingMaterialized ??= [];
                        missingMaterialized.Add(requiredScope);
                    }
                }

                if (missingMaterialized is null)
                {
                    break;
                }

                if (attempt + 1 >= maxLockMaterializeAttempts)
                {
                    await tx.RollbackAsync(ct).ConfigureAwait(false);
                    return new QuotaGrantReceipt(
                        grantId,
                        0,
                        PolicyRevision.Zero,
                        ResourceWaitReason.GrantUnavailable,
                        expiresAt,
                        QuotaGrantState.Active,
                        TimeSpan.FromMilliseconds(20));
                }

                now = await GetAuthoritativeNowAsync(conn, tx, ct).ConfigureAwait(false);
                expiresAt = now.Add(ttl);
                await MaterializeCandidateScopesInTxAsync(conn, tx, missingMaterialized, wildcardTemplates, now, ct)
                    .ConfigureAwait(false);
            }
        }

        // Re-read authoritative clock AFTER row locks have been acquired.
        now = await GetAuthoritativeNowAsync(conn, tx, ct).ConfigureAwait(false);
        expiresAt = now.Add(ttl);

        int grantedCount = request.RequestedCount;
        long minRevision = long.MaxValue;
        Dictionary<ResourceScopeKey, PolicyRevision> scopeRevisions = new(lockedPolicies.Count);

        foreach (LockedPolicyRow row in lockedPolicies)
        {
            if (row.Revision.Value < minRevision)
            {
                minRevision = row.Revision.Value;
            }

            scopeRevisions[row.Scope] = row.Revision;
            int occupied = row.ActiveConcurrency + row.FrozenConcurrency;
            int available = row.MaxConcurrency - occupied;
            if (row.MaxConcurrency == 0 || available <= 0)
            {
                await tx.RollbackAsync(ct).ConfigureAwait(false);
                return new QuotaGrantReceipt(
                    grantId,
                    0,
                    new PolicyRevision(minRevision == long.MaxValue ? 0 : minRevision),
                    MapLimitWaitReason(row.Scope.Kind),
                    expiresAt,
                    QuotaGrantState.Active,
                    TimeSpan.FromMilliseconds(20),
                    scopeRevisions);
            }

            grantedCount = Math.Min(grantedCount, available);
        }

        PolicyRevision effectiveMinRevision = minRevision == long.MaxValue
            ? PolicyRevision.Zero
            : new PolicyRevision(minRevision);

        // Level 2: Lock all matching rate buckets in the same canonical COLLATE "C" order if rate tokens are consumed.
        List<LockedRateBucket> lockedBuckets = [];
        if (request.ConsumeRateTokens && canonicalScopes.Count > 0)
        {
            await using (NpgsqlCommand rateCmd = new("""
                SELECT b.scope_kind, b.scope_id, b.available_tokens, b.last_refill_at, b.capacity, b.refill_per_sec
                FROM cluster.rate_bucket b
                INNER JOIN UNNEST(@kinds, @ids) AS req(k, i)
                    ON b.scope_kind = req.k AND b.scope_id = req.i
                ORDER BY b.scope_kind ASC, b.scope_id COLLATE "C" ASC
                FOR UPDATE OF b;
                """, conn, tx))
            {
                rateCmd.Parameters.Add(new NpgsqlParameter("@kinds", NpgsqlDbType.Array | NpgsqlDbType.Integer) { Value = kinds });
                rateCmd.Parameters.Add(new NpgsqlParameter("@ids", NpgsqlDbType.Array | NpgsqlDbType.Text) { Value = ids });

                await using NpgsqlDataReader reader = await rateCmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
                while (await reader.ReadAsync(ct).ConfigureAwait(false))
                {
                    double stored = reader.GetDouble(2);
                    DateTimeOffset lastRefill = reader.GetFieldValue<DateTimeOffset>(3).ToUniversalTime();
                    double capacity = reader.GetDouble(4);
                    double refill = reader.GetDouble(5);
                    double elapsedSec = Math.Max(0.0, (now - lastRefill).TotalSeconds);
                    double refilled = Math.Min(capacity, stored + (elapsedSec * refill));
                    int wholeTokens = (int)Math.Floor(refilled + 1e-9);

                    lockedBuckets.Add(new LockedRateBucket(
                        (ResourceScopeKind)reader.GetInt32(0),
                        reader.GetString(1),
                        refilled,
                        wholeTokens,
                        refill));
                }
            }

            TimeSpan? maxRateRetryDelay = null;
            foreach (LockedRateBucket bucket in lockedBuckets)
            {
                if (bucket.WholeTokens <= 0)
                {
                    double waitSeconds = bucket.RefillPerSec > 0
                        ? Math.Clamp((1.0 - bucket.RefilledTokens) / bucket.RefillPerSec, 0.005, 3600.0)
                        : 0.050;
                    TimeSpan retryDelay = TimeSpan.FromSeconds(waitSeconds);

                    if (!maxRateRetryDelay.HasValue || retryDelay > maxRateRetryDelay.Value)
                    {
                        maxRateRetryDelay = retryDelay;
                    }

                    continue;
                }

                grantedCount = Math.Min(grantedCount, bucket.WholeTokens);
            }

            if (maxRateRetryDelay.HasValue)
            {
                await tx.RollbackAsync(ct).ConfigureAwait(false);
                return new QuotaGrantReceipt(
                    grantId,
                    0,
                    effectiveMinRevision,
                    ResourceWaitReason.RateLimit,
                    expiresAt,
                    QuotaGrantState.Active,
                    maxRateRetryDelay.Value,
                    scopeRevisions);
            }
        }

        // Level 3: Atomically deduct concurrency and rate tokens across all locked scopes.
        if (lockedPolicies.Count > 0)
        {
            int[] policyKinds = lockedPolicies.Select(static p => (int)p.Scope.Kind).ToArray();
            string[] policyIds = lockedPolicies.Select(static p => p.Scope.ScopeId).ToArray();

            await using NpgsqlCommand updatePolicies = new("""
                UPDATE cluster.resource_policy p
                SET active_concurrency = p.active_concurrency + @granted,
                    updated_at = @now
                FROM UNNEST(@kinds, @ids) AS req(k, i)
                WHERE p.scope_kind = req.k AND p.scope_id = req.i;
                """, conn, tx);
            updatePolicies.Parameters.AddWithValue("@granted", grantedCount);
            updatePolicies.Parameters.Add(new NpgsqlParameter("@now", NpgsqlDbType.TimestampTz) { Value = now });
            updatePolicies.Parameters.Add(new NpgsqlParameter("@kinds", NpgsqlDbType.Array | NpgsqlDbType.Integer) { Value = policyKinds });
            updatePolicies.Parameters.Add(new NpgsqlParameter("@ids", NpgsqlDbType.Array | NpgsqlDbType.Text) { Value = policyIds });
            await updatePolicies.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        }

        if (lockedBuckets.Count > 0)
        {
            int[] bucketKinds = lockedBuckets.Select(static b => (int)b.Kind).ToArray();
            string[] bucketIds = lockedBuckets.Select(static b => b.ScopeId).ToArray();
            double[] remainingTokens = lockedBuckets.Select(b => Math.Max(0.0, b.RefilledTokens - grantedCount)).ToArray();

            await using NpgsqlCommand updateRates = new("""
                UPDATE cluster.rate_bucket b
                SET available_tokens = req.tokens,
                    last_refill_at = GREATEST(b.last_refill_at, @now)
                FROM UNNEST(@kinds, @ids, @tokens) AS req(k, i, tokens)
                WHERE b.scope_kind = req.k AND b.scope_id = req.i;
                """, conn, tx);
            updateRates.Parameters.Add(new NpgsqlParameter("@now", NpgsqlDbType.TimestampTz) { Value = now });
            updateRates.Parameters.Add(new NpgsqlParameter("@kinds", NpgsqlDbType.Array | NpgsqlDbType.Integer) { Value = bucketKinds });
            updateRates.Parameters.Add(new NpgsqlParameter("@ids", NpgsqlDbType.Array | NpgsqlDbType.Text) { Value = bucketIds });
            updateRates.Parameters.Add(new NpgsqlParameter("@tokens", NpgsqlDbType.Array | NpgsqlDbType.Double) { Value = remainingTokens });
            await updateRates.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        }

        List<ResourceScopeKey> policyScopes = lockedPolicies.Select(static p => p.Scope).ToList();
        string scopeKeysJson = SerializeScopes(policyScopes);
        string scopeVectorRef = policyScopes.Count == 0
            ? "unconstrained"
            : string.Join('|', policyScopes.Select(static s => $"{(int)s.Kind}:{s.ScopeId}"));

        await using (NpgsqlCommand insertGrant = new("""
            INSERT INTO cluster.quota_grant (
                grant_id, resource_kind, scope_vector_ref, window_id, worker_id, worker_incarnation,
                policy_revision, quota_epoch, granted, consumed_or_returned, expires_at,
                safe_reclaim_state, returned_unused, completed, scope_keys_json)
            VALUES (
                @grant_id, 'http', @scope_ref, 'default', @worker_id, @incarnation,
                @policy_rev, @policy_rev, @granted, 0, @expires_at,
                0, 0, 0, @scope_keys_json);
            """, conn, tx))
        {
            insertGrant.Parameters.AddWithValue("@grant_id", grantId);
            insertGrant.Parameters.AddWithValue("@scope_ref", scopeVectorRef);
            insertGrant.Parameters.AddWithValue("@worker_id", request.Worker.WorkerId.Value);
            insertGrant.Parameters.AddWithValue("@incarnation", request.Worker.Incarnation);
            insertGrant.Parameters.AddWithValue("@policy_rev", effectiveMinRevision.Value);
            insertGrant.Parameters.AddWithValue("@granted", (long)grantedCount);
            insertGrant.Parameters.Add(new NpgsqlParameter("@expires_at", NpgsqlDbType.TimestampTz) { Value = expiresAt });
            insertGrant.Parameters.AddWithValue("@scope_keys_json", scopeKeysJson);
            await insertGrant.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        }

        await tx.CommitAsync(ct).ConfigureAwait(false);

        return new QuotaGrantReceipt(
            grantId,
            grantedCount,
            effectiveMinRevision,
            ResourceWaitReason.None,
            expiresAt,
            QuotaGrantState.Active,
            null,
            scopeRevisions);
    }

    /// <inheritdoc />
    public async ValueTask ReturnCreditsAsync(
        string grantId,
        WorkerIdentity worker,
        int completedCount,
        int unusedReturnedCount,
        CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(grantId);
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        ArgumentOutOfRangeException.ThrowIfNegative(completedCount);
        ArgumentOutOfRangeException.ThrowIfNegative(unusedReturnedCount);

        await using NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using NpgsqlTransaction tx = await conn.BeginTransactionAsync(ct).ConfigureAwait(false);

        await using (NpgsqlCommand fenceCmd = new("""
            SELECT max_fenced_incarnation
            FROM cluster.fenced_worker
            WHERE worker_id = @worker_id
            FOR SHARE;
            """, conn, tx))
        {
            fenceCmd.Parameters.AddWithValue("@worker_id", worker.WorkerId.Value);
            object? scalar = await fenceCmd.ExecuteScalarAsync(ct).ConfigureAwait(false);
            if (scalar is long maxFenced && worker.Incarnation <= maxFenced)
            {
                await tx.RollbackAsync(ct).ConfigureAwait(false);
                return;
            }
        }

        string? dbWorkerId = null;
        long dbIncarnation = 0;
        long granted = 0;
        long oldCompleted = 0;
        long oldUnused = 0;
        int oldState = 0;
        string scopeKeysJson = "[]";

        await using (NpgsqlCommand selectGrant = new("""
            SELECT worker_id, worker_incarnation, granted, completed, returned_unused, safe_reclaim_state, scope_keys_json
            FROM cluster.quota_grant
            WHERE grant_id = @grant_id
            FOR UPDATE;
            """, conn, tx))
        {
            selectGrant.Parameters.AddWithValue("@grant_id", grantId.Trim());
            await using NpgsqlDataReader reader = await selectGrant.ExecuteReaderAsync(ct).ConfigureAwait(false);
            if (!await reader.ReadAsync(ct).ConfigureAwait(false))
            {
                await reader.CloseAsync().ConfigureAwait(false);
                await tx.RollbackAsync(ct).ConfigureAwait(false);
                return;
            }

            dbWorkerId = reader.GetString(0);
            dbIncarnation = reader.GetInt64(1);
            granted = reader.GetInt64(2);
            oldCompleted = reader.GetInt64(3);
            oldUnused = reader.GetInt64(4);
            oldState = reader.GetInt32(5);
            scopeKeysJson = reader.GetString(6);
        }

        if (!string.Equals(dbWorkerId, worker.WorkerId.Value, StringComparison.Ordinal) ||
            dbIncarnation != worker.Incarnation ||
            oldState is (int)QuotaGrantState.ReclaimedAfterFence or (int)QuotaGrantState.Completed)
        {
            await tx.RollbackAsync(ct).ConfigureAwait(false);
            return;
        }

        long oldSettled = oldCompleted + oldUnused;
        long newCompleted = Math.Max(oldCompleted, completedCount);
        long newUnused = Math.Max(oldUnused, unusedReturnedCount);

        if (newCompleted + newUnused > granted)
        {
            newUnused = Math.Max(oldUnused, Math.Min(newUnused, granted - newCompleted));
            newCompleted = Math.Min(newCompleted, granted - newUnused);
        }

        long newSettled = newCompleted + newUnused;
        int delta = (int)(newSettled - oldSettled);
        int newState = newSettled >= granted ? (int)QuotaGrantState.Completed : oldState;

        if (delta == 0 && newState == oldState)
        {
            await tx.RollbackAsync(ct).ConfigureAwait(false);
            return;
        }

        DateTimeOffset now = await GetAuthoritativeNowAsync(conn, tx, ct).ConfigureAwait(false);

        if (delta > 0)
        {
            List<ResourceScopeKey> scopes = DeserializeScopes(scopeKeysJson);
            if (scopes.Count > 0)
            {
                int[] kinds = scopes.Select(static s => (int)s.Kind).ToArray();
                string[] ids = scopes.Select(static s => s.ScopeId).ToArray();

                // Lock scopes in canonical COLLATE "C" order before adjusting occupancy & Draining->Satisfied state.
                await using NpgsqlCommand lockPolicies = new("""
                    SELECT p.scope_kind, p.scope_id
                    FROM cluster.resource_policy p
                    INNER JOIN UNNEST(@kinds, @ids) AS req(k, i)
                        ON p.scope_kind = req.k AND p.scope_id = req.i
                    ORDER BY p.scope_kind ASC, p.scope_id COLLATE "C" ASC
                    FOR UPDATE OF p;
                    """, conn, tx);
                lockPolicies.Parameters.Add(new NpgsqlParameter("@kinds", NpgsqlDbType.Array | NpgsqlDbType.Integer) { Value = kinds });
                lockPolicies.Parameters.Add(new NpgsqlParameter("@ids", NpgsqlDbType.Array | NpgsqlDbType.Text) { Value = ids });
                await using (NpgsqlDataReader r = await lockPolicies.ExecuteReaderAsync(ct).ConfigureAwait(false))
                {
                    while (await r.ReadAsync(ct).ConfigureAwait(false))
                    {
                    }
                }

                bool wasFrozen = oldState == (int)QuotaGrantState.FrozenInFlight;
                string updateSql = wasFrozen
                    ? """
                      UPDATE cluster.resource_policy p
                      SET frozen_concurrency = GREATEST(0, p.frozen_concurrency - @delta),
                          enforcement_state = CASE
                              WHEN p.enforcement_state = 1 AND (p.active_concurrency + GREATEST(0, p.frozen_concurrency - @delta)) <= p.max_concurrency THEN 2
                              ELSE p.enforcement_state
                          END,
                          updated_at = @now
                      FROM UNNEST(@kinds, @ids) AS req(k, i)
                      WHERE p.scope_kind = req.k AND p.scope_id = req.i;
                      """
                    : """
                      UPDATE cluster.resource_policy p
                      SET active_concurrency = GREATEST(0, p.active_concurrency - @delta),
                          enforcement_state = CASE
                              WHEN p.enforcement_state = 1 AND (GREATEST(0, p.active_concurrency - @delta) + p.frozen_concurrency) <= p.max_concurrency THEN 2
                              ELSE p.enforcement_state
                          END,
                          updated_at = @now
                      FROM UNNEST(@kinds, @ids) AS req(k, i)
                      WHERE p.scope_kind = req.k AND p.scope_id = req.i;
                      """;

                await using NpgsqlCommand updatePolicies = new(updateSql, conn, tx);
                updatePolicies.Parameters.AddWithValue("@delta", delta);
                updatePolicies.Parameters.Add(new NpgsqlParameter("@now", NpgsqlDbType.TimestampTz) { Value = now });
                updatePolicies.Parameters.Add(new NpgsqlParameter("@kinds", NpgsqlDbType.Array | NpgsqlDbType.Integer) { Value = kinds });
                updatePolicies.Parameters.Add(new NpgsqlParameter("@ids", NpgsqlDbType.Array | NpgsqlDbType.Text) { Value = ids });
                await updatePolicies.ExecuteNonQueryAsync(ct).ConfigureAwait(false);

                // Prune any now-idle inherited rows (active=0, frozen=0, and no depleted rate bucket).
                await PruneIdleInheritedScopesInTxAsync(conn, tx, kinds, ids, now, ct).ConfigureAwait(false);
            }
        }

        await using (NpgsqlCommand updateGrant = new("""
            UPDATE cluster.quota_grant
            SET completed = @completed,
                returned_unused = @returned_unused,
                consumed_or_returned = @total_settled,
                safe_reclaim_state = @new_state
            WHERE grant_id = @grant_id;
            """, conn, tx))
        {
            updateGrant.Parameters.AddWithValue("@grant_id", grantId.Trim());
            updateGrant.Parameters.AddWithValue("@completed", newCompleted);
            updateGrant.Parameters.AddWithValue("@returned_unused", newUnused);
            updateGrant.Parameters.AddWithValue("@total_settled", newSettled);
            updateGrant.Parameters.AddWithValue("@new_state", newState);
            await updateGrant.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        }

        await tx.CommitAsync(ct).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async ValueTask<int> SweepExpiredGrantsAsync(DateTimeOffset utcNow, CancellationToken ct = default)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        DateTimeOffset callerUtc = utcNow.ToUniversalTime();

        await using NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using NpgsqlTransaction tx = await conn.BeginTransactionAsync(ct).ConfigureAwait(false);

        DateTimeOffset effectiveNow = _useServerClock
            ? await ReadMaxClockAsync(conn, tx, callerUtc, ct).ConfigureAwait(false)
            : callerUtc;

        List<(string GrantId, int Unreturned, List<ResourceScopeKey> Scopes)> expired = [];
        await using (NpgsqlCommand selectCmd = new("""
            SELECT grant_id, granted, completed, returned_unused, scope_keys_json
            FROM cluster.quota_grant
            WHERE safe_reclaim_state = 0 AND expires_at <= @utc_now
            ORDER BY grant_id COLLATE "C" ASC
            FOR UPDATE;
            """, conn, tx))
        {
            selectCmd.Parameters.Add(new NpgsqlParameter("@utc_now", NpgsqlDbType.TimestampTz) { Value = effectiveNow });
            await using NpgsqlDataReader reader = await selectCmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
            while (await reader.ReadAsync(ct).ConfigureAwait(false))
            {
                string grantId = reader.GetString(0);
                long granted = reader.GetInt64(1);
                long completed = reader.GetInt64(2);
                long unused = reader.GetInt64(3);
                int unreturned = (int)Math.Max(0, granted - (completed + unused));
                List<ResourceScopeKey> scopes = DeserializeScopes(reader.GetString(4));
                expired.Add((grantId, unreturned, scopes));
            }
        }

        if (expired.Count == 0)
        {
            await tx.CommitAsync(ct).ConfigureAwait(false);
            return 0;
        }

        int frozenGrantCount = 0;
        Dictionary<ResourceScopeKey, int> freezeByScope = new();
        List<string> completedIds = [];
        List<string> frozenIds = [];

        foreach ((string grantId, int unreturned, List<ResourceScopeKey> scopes) in expired)
        {
            if (unreturned <= 0)
            {
                completedIds.Add(grantId);
                continue;
            }

            frozenIds.Add(grantId);
            frozenGrantCount++;
            foreach (ResourceScopeKey scope in scopes)
            {
                freezeByScope[scope] = freezeByScope.TryGetValue(scope, out int acc) ? acc + unreturned : unreturned;
            }
        }

        if (completedIds.Count > 0)
        {
            await using NpgsqlCommand completeCmd = new("""
                UPDATE cluster.quota_grant
                SET safe_reclaim_state = 1
                WHERE grant_id = ANY(@ids);
                """, conn, tx);
            completeCmd.Parameters.Add(new NpgsqlParameter("@ids", NpgsqlDbType.Array | NpgsqlDbType.Text) { Value = completedIds.ToArray() });
            await completeCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        }

        if (frozenIds.Count > 0)
        {
            await using NpgsqlCommand freezeCmd = new("""
                UPDATE cluster.quota_grant
                SET safe_reclaim_state = 2
                WHERE grant_id = ANY(@ids);
                """, conn, tx);
            freezeCmd.Parameters.Add(new NpgsqlParameter("@ids", NpgsqlDbType.Array | NpgsqlDbType.Text) { Value = frozenIds.ToArray() });
            await freezeCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        }

        if (freezeByScope.Count > 0)
        {
            List<KeyValuePair<ResourceScopeKey, int>> ordered = freezeByScope
                .OrderBy(static kv => kv.Key.Kind)
                .ThenBy(static kv => kv.Key.ScopeId, StringComparer.Ordinal)
                .ToList();

            int[] kinds = ordered.Select(static kv => (int)kv.Key.Kind).ToArray();
            string[] ids = ordered.Select(static kv => kv.Key.ScopeId).ToArray();
            int[] deltas = ordered.Select(static kv => kv.Value).ToArray();

            await using NpgsqlCommand lockPolicies = new("""
                SELECT p.scope_kind, p.scope_id
                FROM cluster.resource_policy p
                INNER JOIN UNNEST(@kinds, @ids) AS req(k, i)
                    ON p.scope_kind = req.k AND p.scope_id = req.i
                ORDER BY p.scope_kind ASC, p.scope_id COLLATE "C" ASC
                FOR UPDATE OF p;
                """, conn, tx);
            lockPolicies.Parameters.Add(new NpgsqlParameter("@kinds", NpgsqlDbType.Array | NpgsqlDbType.Integer) { Value = kinds });
            lockPolicies.Parameters.Add(new NpgsqlParameter("@ids", NpgsqlDbType.Array | NpgsqlDbType.Text) { Value = ids });
            await using (NpgsqlDataReader r = await lockPolicies.ExecuteReaderAsync(ct).ConfigureAwait(false))
            {
                while (await r.ReadAsync(ct).ConfigureAwait(false))
                {
                }
            }

            // Move active -> frozen concurrency so total occupied remains unchanged (A01 invariant).
            await using NpgsqlCommand moveCmd = new("""
                UPDATE cluster.resource_policy p
                SET active_concurrency = GREATEST(0, p.active_concurrency - req.delta),
                    frozen_concurrency = p.frozen_concurrency + req.delta,
                    updated_at = @now
                FROM UNNEST(@kinds, @ids, @deltas) AS req(k, i, delta)
                WHERE p.scope_kind = req.k AND p.scope_id = req.i;
                """, conn, tx);
            moveCmd.Parameters.Add(new NpgsqlParameter("@now", NpgsqlDbType.TimestampTz) { Value = effectiveNow });
            moveCmd.Parameters.Add(new NpgsqlParameter("@kinds", NpgsqlDbType.Array | NpgsqlDbType.Integer) { Value = kinds });
            moveCmd.Parameters.Add(new NpgsqlParameter("@ids", NpgsqlDbType.Array | NpgsqlDbType.Text) { Value = ids });
            moveCmd.Parameters.Add(new NpgsqlParameter("@deltas", NpgsqlDbType.Array | NpgsqlDbType.Integer) { Value = deltas });
            await moveCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        }

        await tx.CommitAsync(ct).ConfigureAwait(false);
        return frozenGrantCount;
    }

    /// <inheritdoc />
    public async ValueTask<int> ConfirmWorkerStoppedAsync(WorkerIdentity stoppedWorker, CancellationToken ct = default)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);

        await using NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using NpgsqlTransaction tx = await conn.BeginTransactionAsync(ct).ConfigureAwait(false);

        DateTimeOffset now = await GetAuthoritativeNowAsync(conn, tx, ct).ConfigureAwait(false);

        await using (NpgsqlCommand upsertFence = new("""
            INSERT INTO cluster.fenced_worker (worker_id, max_fenced_incarnation, fenced_at)
            VALUES (@worker_id, @incarnation, @now)
            ON CONFLICT (worker_id) DO UPDATE
                SET max_fenced_incarnation = GREATEST(cluster.fenced_worker.max_fenced_incarnation, EXCLUDED.max_fenced_incarnation),
                    fenced_at = EXCLUDED.fenced_at;
            """, conn, tx))
        {
            upsertFence.Parameters.AddWithValue("@worker_id", stoppedWorker.WorkerId.Value);
            upsertFence.Parameters.AddWithValue("@incarnation", stoppedWorker.Incarnation);
            upsertFence.Parameters.Add(new NpgsqlParameter("@now", NpgsqlDbType.TimestampTz) { Value = now });
            await upsertFence.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        }

        List<(string GrantId, int Unreturned, int State, List<ResourceScopeKey> Scopes)> toReclaim = [];
        await using (NpgsqlCommand selectGrants = new("""
            SELECT grant_id, granted, completed, returned_unused, safe_reclaim_state, scope_keys_json
            FROM cluster.quota_grant
            WHERE worker_id = @worker_id
              AND worker_incarnation <= @incarnation
              AND safe_reclaim_state IN (0, 2)
            ORDER BY grant_id COLLATE "C" ASC
            FOR UPDATE;
            """, conn, tx))
        {
            selectGrants.Parameters.AddWithValue("@worker_id", stoppedWorker.WorkerId.Value);
            selectGrants.Parameters.AddWithValue("@incarnation", stoppedWorker.Incarnation);

            await using NpgsqlDataReader reader = await selectGrants.ExecuteReaderAsync(ct).ConfigureAwait(false);
            while (await reader.ReadAsync(ct).ConfigureAwait(false))
            {
                string grantId = reader.GetString(0);
                long granted = reader.GetInt64(1);
                long completed = reader.GetInt64(2);
                long unused = reader.GetInt64(3);
                int state = reader.GetInt32(4);
                int unreturned = (int)Math.Max(0, granted - (completed + unused));
                List<ResourceScopeKey> scopes = DeserializeScopes(reader.GetString(5));
                toReclaim.Add((grantId, unreturned, state, scopes));
            }
        }

        if (toReclaim.Count == 0)
        {
            await tx.CommitAsync(ct).ConfigureAwait(false);
            return 0;
        }

        Dictionary<ResourceScopeKey, (int ActiveDelta, int FrozenDelta)> releaseByScope = new();
        List<string> reclaimIds = new(toReclaim.Count);

        foreach ((string grantId, int unreturned, int state, List<ResourceScopeKey> scopes) in toReclaim)
        {
            reclaimIds.Add(grantId);
            if (unreturned <= 0)
            {
                continue;
            }

            foreach (ResourceScopeKey scope in scopes)
            {
                (int act, int frz) = releaseByScope.TryGetValue(scope, out (int, int) existing) ? existing : (0, 0);
                if (state == (int)QuotaGrantState.FrozenInFlight)
                {
                    frz += unreturned;
                }
                else
                {
                    act += unreturned;
                }

                releaseByScope[scope] = (act, frz);
            }
        }

        await using (NpgsqlCommand markReclaimed = new("""
            UPDATE cluster.quota_grant
            SET safe_reclaim_state = 3
            WHERE grant_id = ANY(@ids);
            """, conn, tx))
        {
            markReclaimed.Parameters.Add(new NpgsqlParameter("@ids", NpgsqlDbType.Array | NpgsqlDbType.Text) { Value = reclaimIds.ToArray() });
            await markReclaimed.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        }

        if (releaseByScope.Count > 0)
        {
            List<KeyValuePair<ResourceScopeKey, (int ActiveDelta, int FrozenDelta)>> ordered = releaseByScope
                .OrderBy(static kv => kv.Key.Kind)
                .ThenBy(static kv => kv.Key.ScopeId, StringComparer.Ordinal)
                .ToList();

            int[] kinds = ordered.Select(static kv => (int)kv.Key.Kind).ToArray();
            string[] ids = ordered.Select(static kv => kv.Key.ScopeId).ToArray();
            int[] activeDeltas = ordered.Select(static kv => kv.Value.ActiveDelta).ToArray();
            int[] frozenDeltas = ordered.Select(static kv => kv.Value.FrozenDelta).ToArray();

            await using NpgsqlCommand lockPolicies = new("""
                SELECT p.scope_kind, p.scope_id
                FROM cluster.resource_policy p
                INNER JOIN UNNEST(@kinds, @ids) AS req(k, i)
                    ON p.scope_kind = req.k AND p.scope_id = req.i
                ORDER BY p.scope_kind ASC, p.scope_id COLLATE "C" ASC
                FOR UPDATE OF p;
                """, conn, tx);
            lockPolicies.Parameters.Add(new NpgsqlParameter("@kinds", NpgsqlDbType.Array | NpgsqlDbType.Integer) { Value = kinds });
            lockPolicies.Parameters.Add(new NpgsqlParameter("@ids", NpgsqlDbType.Array | NpgsqlDbType.Text) { Value = ids });
            await using (NpgsqlDataReader r = await lockPolicies.ExecuteReaderAsync(ct).ConfigureAwait(false))
            {
                while (await r.ReadAsync(ct).ConfigureAwait(false))
                {
                }
            }

            await using NpgsqlCommand releaseCmd = new("""
                UPDATE cluster.resource_policy p
                SET active_concurrency = GREATEST(0, p.active_concurrency - req.act_delta),
                    frozen_concurrency = GREATEST(0, p.frozen_concurrency - req.frz_delta),
                    enforcement_state = CASE
                        WHEN p.enforcement_state = 1
                         AND (GREATEST(0, p.active_concurrency - req.act_delta) + GREATEST(0, p.frozen_concurrency - req.frz_delta)) <= p.max_concurrency
                        THEN 2
                        ELSE p.enforcement_state
                    END,
                    updated_at = @now
                FROM UNNEST(@kinds, @ids, @act_deltas, @frz_deltas) AS req(k, i, act_delta, frz_delta)
                WHERE p.scope_kind = req.k AND p.scope_id = req.i;
                """, conn, tx);
            releaseCmd.Parameters.Add(new NpgsqlParameter("@now", NpgsqlDbType.TimestampTz) { Value = now });
            releaseCmd.Parameters.Add(new NpgsqlParameter("@kinds", NpgsqlDbType.Array | NpgsqlDbType.Integer) { Value = kinds });
            releaseCmd.Parameters.Add(new NpgsqlParameter("@ids", NpgsqlDbType.Array | NpgsqlDbType.Text) { Value = ids });
            releaseCmd.Parameters.Add(new NpgsqlParameter("@act_deltas", NpgsqlDbType.Array | NpgsqlDbType.Integer) { Value = activeDeltas });
            releaseCmd.Parameters.Add(new NpgsqlParameter("@frz_deltas", NpgsqlDbType.Array | NpgsqlDbType.Integer) { Value = frozenDeltas });
            await releaseCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);

            await PruneIdleInheritedScopesInTxAsync(conn, tx, kinds, ids, now, ct).ConfigureAwait(false);
        }

        await tx.CommitAsync(ct).ConfigureAwait(false);
        return reclaimIds.Count;
    }

    /// <inheritdoc />
    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
        {
            return;
        }

        CancellationTokenSource? cts;
        Task? listenerTask;
        lock (_listenerLock)
        {
            cts = _listenerCts;
            listenerTask = _listenerTask;
            _listenerCts = null;
            _listenerTask = null;
        }

        if (cts is not null)
        {
            await cts.CancelAsync().ConfigureAwait(false);
            if (listenerTask is not null)
            {
                try
                {
                    await listenerTask.ConfigureAwait(false);
                }
                catch (OperationCanceledException)
                {
                }
                catch
                {
                }
            }

            cts.Dispose();
        }

        if (_ownsDataSource)
        {
            await _dataSource.DisposeAsync().ConfigureAwait(false);
        }
    }

    private async ValueTask<DateTimeOffset> GetAuthoritativeNowAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction? tx,
        CancellationToken ct)
    {
        if (!_useServerClock)
        {
            return _options.TimeProvider.GetUtcNow().ToUniversalTime();
        }

        await using NpgsqlCommand cmd = new("SELECT clock_timestamp();", conn, tx);
        await using NpgsqlDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        if (!await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            throw new InvalidOperationException("Failed to read PostgreSQL clock_timestamp().");
        }

        return reader.GetFieldValue<DateTimeOffset>(0).ToUniversalTime();
    }

    private static async ValueTask<DateTimeOffset> ReadMaxClockAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        DateTimeOffset callerUtc,
        CancellationToken ct)
    {
        await using NpgsqlCommand cmd = new("SELECT GREATEST(clock_timestamp(), @caller);", conn, tx);
        cmd.Parameters.Add(new NpgsqlParameter("@caller", NpgsqlDbType.TimestampTz) { Value = callerUtc });
        await using NpgsqlDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        await reader.ReadAsync(ct).ConfigureAwait(false);
        return reader.GetFieldValue<DateTimeOffset>(0).ToUniversalTime();
    }

    private static async ValueTask AcquireAdvisoryLocksAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        string[] lockKeys,
        bool shared,
        CancellationToken ct)
    {
        string fn = shared ? "pg_advisory_xact_lock_shared" : "pg_advisory_xact_lock";
        await using NpgsqlCommand cmd = new($"""
            WITH ordered AS MATERIALIZED (
                SELECT DISTINCT hashtextextended(k, 0) AS lk
                FROM unnest(@lock_keys) AS u(k)
                ORDER BY lk ASC
            )
            SELECT {fn}(lk)
            FROM ordered;
            """, conn, tx);
        cmd.Parameters.Add(new NpgsqlParameter("@lock_keys", NpgsqlDbType.Array | NpgsqlDbType.Text) { Value = lockKeys });
        await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
    }

    private static async ValueTask<Dictionary<ResourceScopeKind, WildcardPolicyTemplate>> ReadWildcardTemplatesInTxAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        int[] scopeKinds,
        CancellationToken ct)
    {
        Dictionary<ResourceScopeKind, WildcardPolicyTemplate> templates = new();
        await using NpgsqlCommand cmd = new("""
            SELECT scope_kind, policy_revision, max_concurrency, max_rps, max_buffered_bytes
            FROM cluster.resource_policy
            WHERE scope_kind = ANY(@kinds)
              AND scope_id = '*'
            ORDER BY scope_kind ASC;
            """, conn, tx);
        cmd.Parameters.Add(new NpgsqlParameter("@kinds", NpgsqlDbType.Array | NpgsqlDbType.Integer) { Value = scopeKinds });

        await using NpgsqlDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        while (await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            ResourceScopeKind k = (ResourceScopeKind)reader.GetInt32(0);
            templates[k] = new WildcardPolicyTemplate(
                new PolicyRevision(reader.GetInt64(1)),
                reader.GetInt32(2),
                reader.IsDBNull(3) ? null : reader.GetDouble(3),
                reader.IsDBNull(4) ? null : reader.GetInt64(4));
        }

        return templates;
    }

    private static async ValueTask UpsertRateBucketInTxAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        ResourceScopeKey scope,
        double? maxRequestsPerSecond,
        DateTimeOffset now,
        CancellationToken ct)
    {
        if (maxRequestsPerSecond is double newRps)
        {
            double newCapacity = Math.Max(1.0, newRps);
            bool hasBucket = false;
            double oldTokens = 0;
            DateTimeOffset lastRefill = now;
            double oldCapacity = 0;
            double oldRps = 0;

            await using (NpgsqlCommand bucketSelect = new("""
                SELECT available_tokens, last_refill_at, capacity, refill_per_sec
                FROM cluster.rate_bucket
                WHERE scope_kind = @kind AND scope_id = @id
                FOR UPDATE;
                """, conn, tx))
            {
                bucketSelect.Parameters.AddWithValue("@kind", (int)scope.Kind);
                bucketSelect.Parameters.AddWithValue("@id", scope.ScopeId);
                await using NpgsqlDataReader reader = await bucketSelect.ExecuteReaderAsync(ct).ConfigureAwait(false);
                if (await reader.ReadAsync(ct).ConfigureAwait(false))
                {
                    hasBucket = true;
                    oldTokens = reader.GetDouble(0);
                    lastRefill = reader.GetFieldValue<DateTimeOffset>(1).ToUniversalTime();
                    oldCapacity = reader.GetDouble(2);
                    oldRps = reader.GetDouble(3);
                }
            }

            if (hasBucket)
            {
                // Preserve depleted bucket state without resetting to full capacity on rate updates.
                double elapsedSec = Math.Max(0.0, (now - lastRefill).TotalSeconds);
                double refilled = Math.Min(oldCapacity, oldTokens + (elapsedSec * oldRps));
                double clampedTokens = Math.Min(newCapacity, refilled);

                await using NpgsqlCommand updateBucket = new("""
                    UPDATE cluster.rate_bucket
                    SET available_tokens = @tokens,
                        last_refill_at = GREATEST(last_refill_at, @now),
                        capacity = @capacity,
                        refill_per_sec = @rps
                    WHERE scope_kind = @kind AND scope_id = @id;
                    """, conn, tx);
                updateBucket.Parameters.AddWithValue("@kind", (int)scope.Kind);
                updateBucket.Parameters.AddWithValue("@id", scope.ScopeId);
                updateBucket.Parameters.AddWithValue("@tokens", clampedTokens);
                updateBucket.Parameters.Add(new NpgsqlParameter("@now", NpgsqlDbType.TimestampTz) { Value = now });
                updateBucket.Parameters.AddWithValue("@capacity", newCapacity);
                updateBucket.Parameters.AddWithValue("@rps", newRps);
                await updateBucket.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            }
            else
            {
                await using NpgsqlCommand insertBucket = new("""
                    INSERT INTO cluster.rate_bucket (scope_kind, scope_id, available_tokens, last_refill_at, capacity, refill_per_sec)
                    VALUES (@kind, @id, @tokens, @now, @capacity, @rps);
                    """, conn, tx);
                insertBucket.Parameters.AddWithValue("@kind", (int)scope.Kind);
                insertBucket.Parameters.AddWithValue("@id", scope.ScopeId);
                insertBucket.Parameters.AddWithValue("@tokens", newCapacity);
                insertBucket.Parameters.Add(new NpgsqlParameter("@now", NpgsqlDbType.TimestampTz) { Value = now });
                insertBucket.Parameters.AddWithValue("@capacity", newCapacity);
                insertBucket.Parameters.AddWithValue("@rps", newRps);
                await insertBucket.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            }
        }
        else
        {
            await using NpgsqlCommand deleteBucket = new("""
                DELETE FROM cluster.rate_bucket
                WHERE scope_kind = @kind AND scope_id = @id;
                """, conn, tx);
            deleteBucket.Parameters.AddWithValue("@kind", (int)scope.Kind);
            deleteBucket.Parameters.AddWithValue("@id", scope.ScopeId);
            await deleteBucket.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        }
    }

    private static async ValueTask<bool> CanPruneIdleInheritedRateBucketAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        ResourceScopeKey scope,
        DateTimeOffset now,
        CancellationToken ct)
    {
        await using NpgsqlCommand cmd = new("""
            SELECT available_tokens, last_refill_at, capacity, refill_per_sec
            FROM cluster.rate_bucket
            WHERE scope_kind = @kind AND scope_id = @id
            FOR UPDATE;
            """, conn, tx);
        cmd.Parameters.AddWithValue("@kind", (int)scope.Kind);
        cmd.Parameters.AddWithValue("@id", scope.ScopeId);
        await using NpgsqlDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        if (!await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            return true;
        }

        double stored = reader.GetDouble(0);
        DateTimeOffset lastRefill = reader.GetFieldValue<DateTimeOffset>(1).ToUniversalTime();
        double capacity = reader.GetDouble(2);
        double refill = reader.GetDouble(3);
        double elapsed = Math.Max(0.0, (now - lastRefill).TotalSeconds);
        double effective = Math.Min(capacity, stored + (elapsed * refill));
        return effective >= capacity - 1e-6;
    }

    private static async ValueTask MaterializeCandidateScopesInTxAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        IReadOnlyList<ResourceScopeKey> scopes,
        Dictionary<ResourceScopeKind, WildcardPolicyTemplate> wildcardTemplates,
        DateTimeOffset now,
        CancellationToken ct)
    {
        await using NpgsqlBatch matBatch = new(conn, tx);
        foreach (ResourceScopeKey scope in scopes)
        {
            WildcardPolicyTemplate tpl = wildcardTemplates[scope.Kind];
            NpgsqlBatchCommand insPol = new("""
                INSERT INTO cluster.resource_policy (
                    scope_kind, scope_id, policy_revision, max_concurrency, max_rps, max_buffered_bytes,
                    enforcement_state, active_concurrency, frozen_concurrency, is_inherited_default, updated_at)
                VALUES (
                    @kind, @id, @rev, @max_c, @max_rps, @max_bytes,
                    0, 0, 0, TRUE, @now)
                ON CONFLICT (scope_kind, scope_id) DO NOTHING;
                """);
            insPol.Parameters.AddWithValue("@kind", (int)scope.Kind);
            insPol.Parameters.AddWithValue("@id", scope.ScopeId);
            insPol.Parameters.AddWithValue("@rev", tpl.Revision.Value);
            insPol.Parameters.AddWithValue("@max_c", tpl.MaxConcurrency);
            insPol.Parameters.Add(new NpgsqlParameter("@max_rps", NpgsqlDbType.Double)
            {
                Value = tpl.MaxRps.HasValue ? tpl.MaxRps.Value : DBNull.Value,
            });
            insPol.Parameters.Add(new NpgsqlParameter("@max_bytes", NpgsqlDbType.Bigint)
            {
                Value = tpl.MaxBufferedBytes.HasValue ? tpl.MaxBufferedBytes.Value : DBNull.Value,
            });
            insPol.Parameters.Add(new NpgsqlParameter("@now", NpgsqlDbType.TimestampTz) { Value = now });
            matBatch.BatchCommands.Add(insPol);

            if (tpl.MaxRps is double tplRps)
            {
                double cap = Math.Max(1.0, tplRps);
                NpgsqlBatchCommand insRate = new("""
                    INSERT INTO cluster.rate_bucket (scope_kind, scope_id, available_tokens, last_refill_at, capacity, refill_per_sec)
                    SELECT @kind, @id, @cap, @now, @cap, @rps
                    WHERE EXISTS (
                        SELECT 1 FROM cluster.resource_policy p
                        WHERE p.scope_kind = @kind AND p.scope_id = @id AND p.is_inherited_default = TRUE
                    )
                    ON CONFLICT (scope_kind, scope_id) DO NOTHING;
                    """);
                insRate.Parameters.AddWithValue("@kind", (int)scope.Kind);
                insRate.Parameters.AddWithValue("@id", scope.ScopeId);
                insRate.Parameters.AddWithValue("@cap", cap);
                insRate.Parameters.Add(new NpgsqlParameter("@now", NpgsqlDbType.TimestampTz) { Value = now });
                insRate.Parameters.AddWithValue("@rps", tplRps);
                matBatch.BatchCommands.Add(insRate);
            }
        }

        await matBatch.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
    }

    private static async ValueTask DeleteInheritedRowInTxAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        ResourceScopeKey scope,
        CancellationToken ct)
    {
        await using (NpgsqlCommand delBucket = new("""
            DELETE FROM cluster.rate_bucket
            WHERE scope_kind = @kind AND scope_id = @id;
            """, conn, tx))
        {
            delBucket.Parameters.AddWithValue("@kind", (int)scope.Kind);
            delBucket.Parameters.AddWithValue("@id", scope.ScopeId);
            await delBucket.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        }

        await using (NpgsqlCommand delPol = new("""
            DELETE FROM cluster.resource_policy
            WHERE scope_kind = @kind
              AND scope_id = @id
              AND is_inherited_default = TRUE
              AND active_concurrency = 0
              AND frozen_concurrency = 0;
            """, conn, tx))
        {
            delPol.Parameters.AddWithValue("@kind", (int)scope.Kind);
            delPol.Parameters.AddWithValue("@id", scope.ScopeId);
            await delPol.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        }
    }

    private static async ValueTask PruneIdleInheritedScopesInTxAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        int[] kinds,
        string[] ids,
        DateTimeOffset now,
        CancellationToken ct)
    {
        List<ResourceScopeKey> idleInherited = [];
        await using (NpgsqlCommand findCmd = new("""
            SELECT p.scope_kind, p.scope_id
            FROM cluster.resource_policy p
            INNER JOIN UNNEST(@kinds, @ids) AS req(k, i)
                ON p.scope_kind = req.k AND p.scope_id = req.i
            WHERE p.is_inherited_default = TRUE
              AND p.active_concurrency = 0
              AND p.frozen_concurrency = 0
            ORDER BY p.scope_kind ASC, p.scope_id COLLATE "C" ASC;
            """, conn, tx))
        {
            findCmd.Parameters.Add(new NpgsqlParameter("@kinds", NpgsqlDbType.Array | NpgsqlDbType.Integer) { Value = kinds });
            findCmd.Parameters.Add(new NpgsqlParameter("@ids", NpgsqlDbType.Array | NpgsqlDbType.Text) { Value = ids });
            await using NpgsqlDataReader reader = await findCmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
            while (await reader.ReadAsync(ct).ConfigureAwait(false))
            {
                idleInherited.Add(new ResourceScopeKey((ResourceScopeKind)reader.GetInt32(0), reader.GetString(1)));
            }
        }

        foreach (ResourceScopeKey scope in idleInherited)
        {
            // Non-blocking advisory lock check prevents racing with concurrent TryAcquireGrantAsync materialization
            // while avoiding any deadlock against callers acquiring advisory lock -> row lock.
            string scopeLockKey = $"{ScopeAdvisoryPrefix}{(int)scope.Kind}:{scope.ScopeId}";
            bool locked = false;
            await using (NpgsqlCommand tryLock = new("SELECT pg_try_advisory_xact_lock(hashtextextended(@lock_key, 0));", conn, tx))
            {
                tryLock.Parameters.AddWithValue("@lock_key", scopeLockKey);
                object? res = await tryLock.ExecuteScalarAsync(ct).ConfigureAwait(false);
                locked = res is true;
            }

            if (!locked)
            {
                continue;
            }

            if (await CanPruneIdleInheritedRateBucketAsync(conn, tx, scope, now, ct).ConfigureAwait(false))
            {
                await DeleteInheritedRowInTxAsync(conn, tx, scope, ct).ConfigureAwait(false);
            }
        }
    }

    private static bool IsWildcardScope(ResourceScopeKey scope) =>
        scope.Kind != ResourceScopeKind.Global &&
        string.Equals(scope.ScopeId, WildcardScopeId, StringComparison.Ordinal);

    private void EnsurePolicyListenerStarted()
    {
        if (!_options.EnablePolicyNotifications || Volatile.Read(ref _disposed) != 0)
        {
            return;
        }

        lock (_listenerLock)
        {
            if (_listenerTask is not null || Volatile.Read(ref _disposed) != 0)
            {
                return;
            }

            _listenerCts = new CancellationTokenSource();
            _listenerTask = Task.Run(() => RunPolicyListenerLoopAsync(_listenerCts.Token));
        }
    }

    private async Task RunPolicyListenerLoopAsync(CancellationToken ct)
    {
        while (!ct.IsCancellationRequested)
        {
            try
            {
                await using NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
                conn.Notification += (_, args) =>
                {
                    if (TryParseNotification(args.Payload, out ResourceScopeKey scope, out PolicyRevision revision))
                    {
                        _policyUpdated?.Invoke(scope, revision);
                    }
                };

                await using (NpgsqlCommand listenCmd = new($"LISTEN {NotifyChannel};", conn))
                {
                    await listenCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
                }

                while (!ct.IsCancellationRequested)
                {
                    await conn.WaitAsync(ct).ConfigureAwait(false);
                }
            }
            catch (OperationCanceledException)
            {
                break;
            }
            catch
            {
                try
                {
                    await Task.Delay(100, ct).ConfigureAwait(false);
                }
                catch (OperationCanceledException)
                {
                    break;
                }
            }
        }
    }

    private static bool TryParseNotification(string payload, out ResourceScopeKey scope, out PolicyRevision revision)
    {
        scope = default;
        revision = default;
        if (string.IsNullOrWhiteSpace(payload))
        {
            return false;
        }

        int firstSep = payload.IndexOf('|');
        if (firstSep <= 0)
        {
            return false;
        }

        int secondSep = payload.IndexOf('|', firstSep + 1);
        if (secondSep <= firstSep + 1)
        {
            return false;
        }

        if (!int.TryParse(payload.AsSpan(0, firstSep), NumberStyles.Integer, CultureInfo.InvariantCulture, out int kindInt) ||
            !Enum.IsDefined((ResourceScopeKind)kindInt) ||
            !long.TryParse(payload.AsSpan(firstSep + 1, secondSep - firstSep - 1), NumberStyles.Integer, CultureInfo.InvariantCulture, out long rev))
        {
            return false;
        }

        string scopeId = payload[(secondSep + 1)..];
        scope = new ResourceScopeKey((ResourceScopeKind)kindInt, scopeId);
        revision = new PolicyRevision(rev);
        return true;
    }

    private static void ValidatePolicy(ResourceQuotaPolicy policy)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(policy.MaxConcurrency);
        if (policy.MaxRequestsPerSecond is <= 0)
        {
            throw new ArgumentOutOfRangeException(nameof(policy), "MaxRequestsPerSecond must be positive when specified.");
        }

        if (policy.MaxBufferedBytes is < 0)
        {
            throw new ArgumentOutOfRangeException(nameof(policy), "MaxBufferedBytes cannot be negative.");
        }
    }

    private static List<ResourceScopeKey> CanonicalizeScopes(IReadOnlyList<ResourceScopeKey> scopes)
    {
        List<ResourceScopeKey> list = new(scopes.Count);
        foreach (ResourceScopeKey scope in scopes)
        {
            list.Add(scope);
        }

        list.Sort(static (a, b) =>
        {
            int kindCmp = a.Kind.CompareTo(b.Kind);
            return kindCmp != 0 ? kindCmp : StringComparer.Ordinal.Compare(a.ScopeId, b.ScopeId);
        });

        for (int i = list.Count - 1; i > 0; i--)
        {
            if (list[i] == list[i - 1])
            {
                list.RemoveAt(i);
            }
        }

        return list;
    }

    private static string SerializeScopes(IReadOnlyList<ResourceScopeKey> scopes)
    {
        if (scopes.Count == 0)
        {
            return "[]";
        }

        List<SerializedScope> dto = new(scopes.Count);
        foreach (ResourceScopeKey s in scopes)
        {
            dto.Add(new SerializedScope((int)s.Kind, s.ScopeId));
        }

        return JsonSerializer.Serialize(dto);
    }

    private static List<ResourceScopeKey> DeserializeScopes(string json)
    {
        if (string.IsNullOrWhiteSpace(json) || json == "[]")
        {
            return [];
        }

        List<SerializedScope>? items = JsonSerializer.Deserialize<List<SerializedScope>>(json);
        if (items is null || items.Count == 0)
        {
            return [];
        }

        List<ResourceScopeKey> result = new(items.Count);
        foreach (SerializedScope item in items)
        {
            result.Add(new ResourceScopeKey((ResourceScopeKind)item.K, item.I));
        }

        result.Sort(static (a, b) =>
        {
            int kindCmp = a.Kind.CompareTo(b.Kind);
            return kindCmp != 0 ? kindCmp : StringComparer.Ordinal.Compare(a.ScopeId, b.ScopeId);
        });
        return result;
    }

    private static ResourceWaitReason MapLimitWaitReason(ResourceScopeKind kind) => kind switch
    {
        ResourceScopeKind.Global => ResourceWaitReason.GlobalLimit,
        ResourceScopeKind.Tenant => ResourceWaitReason.TenantLimit,
        ResourceScopeKind.Solution => ResourceWaitReason.SolutionLimit,
        ResourceScopeKind.Spider => ResourceWaitReason.SpiderLimit,
        ResourceScopeKind.Run => ResourceWaitReason.RunLimit,
        ResourceScopeKind.Source => ResourceWaitReason.SourceLimit,
        ResourceScopeKind.Domain => ResourceWaitReason.DomainLimit,
        ResourceScopeKind.Ip => ResourceWaitReason.IpLimit,
        ResourceScopeKind.Worker => ResourceWaitReason.WorkerCapacity,
        _ => ResourceWaitReason.WorkerCapacity,
    };

    private readonly record struct SerializedScope(int K, string I);

    private readonly record struct WildcardPolicyTemplate(
        PolicyRevision Revision,
        int MaxConcurrency,
        double? MaxRps,
        long? MaxBufferedBytes);

    private readonly record struct LockedPolicyRow(
        ResourceScopeKey Scope,
        PolicyRevision Revision,
        int MaxConcurrency,
        int ActiveConcurrency,
        int FrozenConcurrency);

    private readonly record struct LockedRateBucket(
        ResourceScopeKind Kind,
        string ScopeId,
        double RefilledTokens,
        int WholeTokens,
        double RefillPerSec);
}
