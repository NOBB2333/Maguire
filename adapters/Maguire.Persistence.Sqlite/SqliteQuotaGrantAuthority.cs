using System.Data;
using System.Globalization;
using System.Text.Json;
using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Observability;
using Maguire.Abstractions.Ports;
using Microsoft.Data.Sqlite;

namespace Maguire.Persistence.Sqlite;

/// <summary>
/// Options configuring <see cref="SqliteQuotaGrantAuthority"/>.
/// </summary>
public sealed class SqliteQuotaGrantAuthorityOptions
{
    /// <summary>
    /// Gets or sets the <see cref="System.TimeProvider"/> used for grant TTLs and rate-bucket refills.
    /// </summary>
    public TimeProvider TimeProvider { get; init; } = TimeProvider.System;
}

/// <summary>
/// Embedded single-node authoritative SQLite WAL implementation of <see cref="IQuotaGrantAuthority"/>
/// (<c>TECHNICAL-SPEC.md</c> §11.3, §12.3.4, <c>08-CONCURRENCY-OPTIONS.md</c> §4.1).
/// Uses <c>BEGIN IMMEDIATE</c> transactions, persistent <c>cluster_fenced_worker</c> incarnation fencing,
/// wildcard (<c>"*"</c>) default policy inheritance with rollback-on-denial materialization, dynamic propagation,
/// idle pruning, and monotonic rate-bucket refills.
/// </summary>
public sealed class SqliteQuotaGrantAuthority : IQuotaGrantAuthority, IQuotaPolicyChangeNotifier, IQuotaScopeInspector, IAsyncDisposable
{
    private const string WildcardScopeId = "*";

    private readonly string _connectionString;
    private readonly SqliteQuotaGrantAuthorityOptions _options;
    private readonly SemaphoreSlim _writeGate = new(1, 1);
    private int _disposed;

    /// <summary>
    /// Initializes a new <see cref="SqliteQuotaGrantAuthority"/>.
    /// </summary>
    public SqliteQuotaGrantAuthority(string connectionString, SqliteQuotaGrantAuthorityOptions? options = null)
    {
        _connectionString = SqliteDatabaseMigrator.NormalizeWalConnectionString(connectionString);
        _options = options ?? new SqliteQuotaGrantAuthorityOptions();
    }

    /// <inheritdoc />
    public event Action<ResourceScopeKey, PolicyRevision>? PolicyUpdated;

    /// <summary>
    /// Applies idempotent SQLite schema migrations.
    /// </summary>
    public ValueTask InitializeAsync(CancellationToken ct = default) =>
        SqliteDatabaseMigrator.MigrateAsync(_connectionString, ct);

    /// <inheritdoc />
    public async ValueTask<ResourcePolicySnapshot> UpsertPolicyAsync(
        ResourceQuotaPolicy policy,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(policy);
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        ValidatePolicy(policy);

        DateTimeOffset now = _options.TimeProvider.GetUtcNow().ToUniversalTime();
        string nowIso = FormatIso(now);
        bool isWildcard = IsWildcardScope(policy.Scope);
        List<ResourceScopeKey> notifiedScopes = [policy.Scope];
        ResourcePolicySnapshot snapshot;

        await _writeGate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            await using SqliteConnection conn = await OpenConfiguredConnectionAsync(ct).ConfigureAwait(false);
            await using SqliteTransaction tx = conn.BeginTransaction(IsolationLevel.Unspecified, deferred: false);

            int existingActive = 0;
            int existingFrozen = 0;
            await using (SqliteCommand selectCmd = conn.CreateCommand())
            {
                selectCmd.Transaction = tx;
                selectCmd.CommandText = """
                    SELECT policy_revision, active_concurrency, frozen_concurrency
                    FROM cluster_resource_policy
                    WHERE scope_kind = @kind AND scope_id = @id;
                    """;
                selectCmd.Parameters.AddWithValue("@kind", (int)policy.Scope.Kind);
                selectCmd.Parameters.AddWithValue("@id", policy.Scope.ScopeId);

                await using SqliteDataReader reader = await selectCmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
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

            await using (SqliteCommand upsertCmd = conn.CreateCommand())
            {
                upsertCmd.Transaction = tx;
                upsertCmd.CommandText = """
                    INSERT INTO cluster_resource_policy (
                        scope_kind, scope_id, policy_revision, max_concurrency, max_rps, max_buffered_bytes,
                        enforcement_state, active_concurrency, frozen_concurrency, is_inherited_default, updated_at_utc)
                    VALUES (
                        @kind, @id, @revision, @max_concurrency, @max_rps, @max_buffered_bytes,
                        @state, 0, 0, 0, @now)
                    ON CONFLICT (scope_kind, scope_id) DO UPDATE
                        SET policy_revision = excluded.policy_revision,
                            max_concurrency = excluded.max_concurrency,
                            max_rps = excluded.max_rps,
                            max_buffered_bytes = excluded.max_buffered_bytes,
                            enforcement_state = excluded.enforcement_state,
                            is_inherited_default = 0,
                            updated_at_utc = excluded.updated_at_utc;
                    """;
                upsertCmd.Parameters.AddWithValue("@kind", (int)policy.Scope.Kind);
                upsertCmd.Parameters.AddWithValue("@id", policy.Scope.ScopeId);
                upsertCmd.Parameters.AddWithValue("@revision", policy.Revision.Value);
                upsertCmd.Parameters.AddWithValue("@max_concurrency", policy.MaxConcurrency);
                upsertCmd.Parameters.AddWithValue("@max_rps", policy.MaxRequestsPerSecond.HasValue ? policy.MaxRequestsPerSecond.Value : DBNull.Value);
                upsertCmd.Parameters.AddWithValue("@max_buffered_bytes", policy.MaxBufferedBytes.HasValue ? policy.MaxBufferedBytes.Value : DBNull.Value);
                upsertCmd.Parameters.AddWithValue("@state", (int)effectiveState);
                upsertCmd.Parameters.AddWithValue("@now", nowIso);
                await upsertCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            }

            await UpsertRateBucketInTxAsync(conn, tx, policy.Scope, policy.MaxRequestsPerSecond, now, ct).ConfigureAwait(false);

            if (isWildcard)
            {
                List<(string ScopeId, int Active, int Frozen)> inheritedRows = [];
                await using (SqliteCommand inhSelect = conn.CreateCommand())
                {
                    inhSelect.Transaction = tx;
                    inhSelect.CommandText = """
                        SELECT scope_id, active_concurrency, frozen_concurrency
                        FROM cluster_resource_policy
                        WHERE scope_kind = @kind
                          AND is_inherited_default = 1
                        ORDER BY scope_id ASC;
                        """;
                    inhSelect.Parameters.AddWithValue("@kind", (int)policy.Scope.Kind);
                    await using SqliteDataReader reader = await inhSelect.ExecuteReaderAsync(ct).ConfigureAwait(false);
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

                    await using (SqliteCommand propCmd = conn.CreateCommand())
                    {
                        propCmd.Transaction = tx;
                        propCmd.CommandText = """
                            UPDATE cluster_resource_policy
                            SET policy_revision = MAX(policy_revision, @revision),
                                max_concurrency = @max_concurrency,
                                max_rps = @max_rps,
                                max_buffered_bytes = @max_buffered_bytes,
                                enforcement_state = @state,
                                updated_at_utc = @now
                            WHERE scope_kind = @kind
                              AND scope_id = @id
                              AND is_inherited_default = 1;
                            """;
                        propCmd.Parameters.AddWithValue("@revision", policy.Revision.Value);
                        propCmd.Parameters.AddWithValue("@max_concurrency", policy.MaxConcurrency);
                        propCmd.Parameters.AddWithValue("@max_rps", policy.MaxRequestsPerSecond.HasValue ? policy.MaxRequestsPerSecond.Value : DBNull.Value);
                        propCmd.Parameters.AddWithValue("@max_buffered_bytes", policy.MaxBufferedBytes.HasValue ? policy.MaxBufferedBytes.Value : DBNull.Value);
                        propCmd.Parameters.AddWithValue("@state", (int)childState);
                        propCmd.Parameters.AddWithValue("@now", nowIso);
                        propCmd.Parameters.AddWithValue("@kind", (int)childScope.Kind);
                        propCmd.Parameters.AddWithValue("@id", childScope.ScopeId);
                        await propCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
                    }

                    await UpsertRateBucketInTxAsync(conn, tx, childScope, policy.MaxRequestsPerSecond, now, ct).ConfigureAwait(false);
                    notifiedScopes.Add(childScope);
                }
            }

            await tx.CommitAsync(ct).ConfigureAwait(false);

            ResourceQuotaPolicy effectivePolicy = policy with { State = effectiveState };
            int available = Math.Max(0, policy.MaxConcurrency - totalOccupied);
            ResourceWaitReason waitReason = available == 0 ? MapLimitWaitReason(policy.Scope.Kind) : ResourceWaitReason.None;
            snapshot = new ResourcePolicySnapshot(effectivePolicy, totalOccupied, available, 0, waitReason);
        }
        finally
        {
            _writeGate.Release();
        }

        foreach (ResourceScopeKey notified in notifiedScopes)
        {
            PolicyUpdated?.Invoke(notified, policy.Revision);
        }

        return snapshot;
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
        DateTimeOffset now = _options.TimeProvider.GetUtcNow().ToUniversalTime();

        await using SqliteConnection conn = await OpenConfiguredConnectionAsync(ct).ConfigureAwait(false);
        await using SqliteCommand cmd = conn.CreateCommand();
        cmd.CommandText = """
            SELECT p.policy_revision, p.max_concurrency, p.max_rps, p.max_buffered_bytes,
                   p.enforcement_state, p.active_concurrency, p.frozen_concurrency,
                   b.available_tokens, b.last_refill_at_utc, b.capacity, b.refill_per_sec
            FROM cluster_resource_policy p
            LEFT JOIN cluster_rate_bucket b
                ON b.scope_kind = p.scope_kind AND b.scope_id = p.scope_id
            WHERE p.scope_kind = @kind AND p.scope_id = @id;
            """;
        cmd.Parameters.AddWithValue("@kind", (int)scope.Kind);
        cmd.Parameters.AddWithValue("@id", scope.ScopeId);

        await using SqliteDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        if (!await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            return null;
        }

        return ReadOccupancyRow(reader, scope, startOffset: 0, now);
    }

    /// <inheritdoc />
    public async ValueTask<IReadOnlyList<QuotaScopeOccupancy>> ListScopeOccupanciesAsync(
        ResourceScopeKind? kind = null,
        CancellationToken ct = default)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        DateTimeOffset now = _options.TimeProvider.GetUtcNow().ToUniversalTime();

        await using SqliteConnection conn = await OpenConfiguredConnectionAsync(ct).ConfigureAwait(false);
        await using SqliteCommand cmd = conn.CreateCommand();
        cmd.CommandText = """
            SELECT p.scope_kind, p.scope_id, p.policy_revision, p.max_concurrency, p.max_rps, p.max_buffered_bytes,
                   p.enforcement_state, p.active_concurrency, p.frozen_concurrency,
                   b.available_tokens, b.last_refill_at_utc, b.capacity, b.refill_per_sec
            FROM cluster_resource_policy p
            LEFT JOIN cluster_rate_bucket b
                ON b.scope_kind = p.scope_kind AND b.scope_id = p.scope_id
            WHERE (@kind IS NULL OR p.scope_kind = @kind)
            ORDER BY p.scope_kind ASC, p.scope_id ASC;
            """;
        cmd.Parameters.AddWithValue("@kind", kind.HasValue ? (int)kind.Value : DBNull.Value);

        List<QuotaScopeOccupancy> list = [];
        await using SqliteDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        while (await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            ResourceScopeKey scope = new((ResourceScopeKind)reader.GetInt32(0), reader.GetString(1));
            list.Add(ReadOccupancyRow(reader, scope, startOffset: 2, now));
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
        DateTimeOffset now = _options.TimeProvider.GetUtcNow().ToUniversalTime();
        string nowIso = FormatIso(now);
        TimeSpan ttl = request.GrantTtl ?? TimeSpan.FromSeconds(30);
        if (ttl <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(request), "GrantTtl must be positive.");
        }

        DateTimeOffset expiresAt = now.Add(ttl);
        string grantId = string.IsNullOrWhiteSpace(request.GrantId)
            ? $"grant-{Guid.NewGuid():N}"
            : request.GrantId.Trim();

        await _writeGate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            await using SqliteConnection conn = await OpenConfiguredConnectionAsync(ct).ConfigureAwait(false);
            await using SqliteTransaction tx = conn.BeginTransaction(IsolationLevel.Unspecified, deferred: false);

            // 1. Reject fenced worker incarnation.
            await using (SqliteCommand fenceCmd = conn.CreateCommand())
            {
                fenceCmd.Transaction = tx;
                fenceCmd.CommandText = """
                    SELECT max_fenced_incarnation
                    FROM cluster_fenced_worker
                    WHERE worker_id = @worker_id;
                    """;
                fenceCmd.Parameters.AddWithValue("@worker_id", request.Worker.WorkerId.Value);
                object? scalar = await fenceCmd.ExecuteScalarAsync(ct).ConfigureAwait(false);
                if (scalar is long maxFenced && request.Worker.Incarnation <= maxFenced)
                {
                    await tx.RollbackAsync(ct).ConfigureAwait(false);
                    return new QuotaGrantReceipt(
                        grantId,
                        0,
                        PolicyRevision.Zero,
                        ResourceWaitReason.GrantUnavailable,
                        expiresAt,
                        QuotaGrantState.ReclaimedAfterFence);
                }
            }

            // 2. Speculatively materialize missing concrete scopes from matching wildcard "*" default policies.
            //    Rolled back automatically if any scope denies the grant!
            Dictionary<ResourceScopeKind, WildcardPolicyTemplate> wildcards = await ReadWildcardTemplatesInTxAsync(conn, tx, canonicalScopes, ct).ConfigureAwait(false);
            if (wildcards.Count > 0)
            {
                foreach (ResourceScopeKey scope in canonicalScopes)
                {
                    if (scope.Kind == ResourceScopeKind.Global ||
                        string.Equals(scope.ScopeId, WildcardScopeId, StringComparison.Ordinal) ||
                        !wildcards.TryGetValue(scope.Kind, out WildcardPolicyTemplate tpl))
                    {
                        continue;
                    }

                    await using (SqliteCommand insPol = conn.CreateCommand())
                    {
                        insPol.Transaction = tx;
                        insPol.CommandText = """
                            INSERT OR IGNORE INTO cluster_resource_policy (
                                scope_kind, scope_id, policy_revision, max_concurrency, max_rps, max_buffered_bytes,
                                enforcement_state, active_concurrency, frozen_concurrency, is_inherited_default, updated_at_utc)
                            VALUES (
                                @kind, @id, @rev, @max_c, @max_rps, @max_bytes,
                                0, 0, 0, 1, @now);
                            """;
                        insPol.Parameters.AddWithValue("@kind", (int)scope.Kind);
                        insPol.Parameters.AddWithValue("@id", scope.ScopeId);
                        insPol.Parameters.AddWithValue("@rev", tpl.Revision.Value);
                        insPol.Parameters.AddWithValue("@max_c", tpl.MaxConcurrency);
                        insPol.Parameters.AddWithValue("@max_rps", tpl.MaxRps.HasValue ? tpl.MaxRps.Value : DBNull.Value);
                        insPol.Parameters.AddWithValue("@max_bytes", tpl.MaxBufferedBytes.HasValue ? tpl.MaxBufferedBytes.Value : DBNull.Value);
                        insPol.Parameters.AddWithValue("@now", nowIso);
                        int inserted = await insPol.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
                        if (inserted > 0 && tpl.MaxRps is double tplRps)
                        {
                            double cap = Math.Max(1.0, tplRps);
                            await using SqliteCommand insRate = conn.CreateCommand();
                            insRate.Transaction = tx;
                            insRate.CommandText = """
                                INSERT OR IGNORE INTO cluster_rate_bucket (
                                    scope_kind, scope_id, available_tokens, last_refill_at_utc, capacity, refill_per_sec)
                                VALUES (@kind, @id, @cap, @now, @cap, @rps);
                                """;
                            insRate.Parameters.AddWithValue("@kind", (int)scope.Kind);
                            insRate.Parameters.AddWithValue("@id", scope.ScopeId);
                            insRate.Parameters.AddWithValue("@cap", cap);
                            insRate.Parameters.AddWithValue("@now", nowIso);
                            insRate.Parameters.AddWithValue("@rps", tplRps);
                            await insRate.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
                        }
                    }
                }
            }

            // 3. Read all matching policy rows in canonical order.
            List<LockedPolicyRow> matchedPolicies = [];
            foreach (ResourceScopeKey scope in canonicalScopes)
            {
                await using SqliteCommand polCmd = conn.CreateCommand();
                polCmd.Transaction = tx;
                polCmd.CommandText = """
                    SELECT policy_revision, max_concurrency, active_concurrency, frozen_concurrency
                    FROM cluster_resource_policy
                    WHERE scope_kind = @kind AND scope_id = @id;
                    """;
                polCmd.Parameters.AddWithValue("@kind", (int)scope.Kind);
                polCmd.Parameters.AddWithValue("@id", scope.ScopeId);

                await using SqliteDataReader reader = await polCmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
                if (await reader.ReadAsync(ct).ConfigureAwait(false))
                {
                    matchedPolicies.Add(new LockedPolicyRow(
                        scope,
                        new PolicyRevision(reader.GetInt64(0)),
                        reader.GetInt32(1),
                        reader.GetInt32(2),
                        reader.GetInt32(3)));
                }
            }

            int grantedCount = request.RequestedCount;
            long minRevision = long.MaxValue;
            Dictionary<ResourceScopeKey, PolicyRevision> scopeRevisions = new(matchedPolicies.Count);

            foreach (LockedPolicyRow row in matchedPolicies)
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

            // 4. Evaluate rate buckets if required.
            List<LockedRateBucket> matchedBuckets = [];
            if (request.ConsumeRateTokens)
            {
                TimeSpan? maxRateRetryDelay = null;
                foreach (ResourceScopeKey scope in canonicalScopes)
                {
                    await using SqliteCommand rateCmd = conn.CreateCommand();
                    rateCmd.Transaction = tx;
                    rateCmd.CommandText = """
                        SELECT available_tokens, last_refill_at_utc, capacity, refill_per_sec
                        FROM cluster_rate_bucket
                        WHERE scope_kind = @kind AND scope_id = @id;
                        """;
                    rateCmd.Parameters.AddWithValue("@kind", (int)scope.Kind);
                    rateCmd.Parameters.AddWithValue("@id", scope.ScopeId);

                    await using SqliteDataReader reader = await rateCmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
                    if (!await reader.ReadAsync(ct).ConfigureAwait(false))
                    {
                        continue;
                    }

                    double stored = reader.GetDouble(0);
                    DateTimeOffset lastRefill = ParseIso(reader.GetString(1));
                    double capacity = reader.GetDouble(2);
                    double refill = reader.GetDouble(3);
                    double elapsedSec = Math.Max(0.0, (now - lastRefill).TotalSeconds);
                    double refilled = Math.Min(capacity, stored + (elapsedSec * refill));
                    int wholeTokens = (int)Math.Floor(refilled + 1e-9);
                    DateTimeOffset monotonicRefillAt = now >= lastRefill ? now : lastRefill;

                    if (wholeTokens <= 0)
                    {
                        double waitSeconds = refill > 0
                            ? Math.Clamp((1.0 - refilled) / refill, 0.005, 3600.0)
                            : 0.050;
                        TimeSpan retryDelay = TimeSpan.FromSeconds(waitSeconds);

                        if (!maxRateRetryDelay.HasValue || retryDelay > maxRateRetryDelay.Value)
                        {
                            maxRateRetryDelay = retryDelay;
                        }

                        continue;
                    }

                    grantedCount = Math.Min(grantedCount, wholeTokens);
                    matchedBuckets.Add(new LockedRateBucket(scope, refilled, monotonicRefillAt));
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

            // 5. Commit occupancy & rate-token deductions + grant record atomically.
            foreach (LockedPolicyRow row in matchedPolicies)
            {
                await using SqliteCommand updPol = conn.CreateCommand();
                updPol.Transaction = tx;
                updPol.CommandText = """
                    UPDATE cluster_resource_policy
                    SET active_concurrency = active_concurrency + @granted,
                        updated_at_utc = @now
                    WHERE scope_kind = @kind AND scope_id = @id;
                    """;
                updPol.Parameters.AddWithValue("@granted", grantedCount);
                updPol.Parameters.AddWithValue("@now", nowIso);
                updPol.Parameters.AddWithValue("@kind", (int)row.Scope.Kind);
                updPol.Parameters.AddWithValue("@id", row.Scope.ScopeId);
                await updPol.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            }

            foreach (LockedRateBucket bucket in matchedBuckets)
            {
                await using SqliteCommand updRate = conn.CreateCommand();
                updRate.Transaction = tx;
                updRate.CommandText = """
                    UPDATE cluster_rate_bucket
                    SET available_tokens = @tokens,
                        last_refill_at_utc = @refill_at
                    WHERE scope_kind = @kind AND scope_id = @id;
                    """;
                updRate.Parameters.AddWithValue("@tokens", Math.Max(0.0, bucket.RefilledTokens - grantedCount));
                updRate.Parameters.AddWithValue("@refill_at", FormatIso(bucket.MonotonicRefillAt));
                updRate.Parameters.AddWithValue("@kind", (int)bucket.Scope.Kind);
                updRate.Parameters.AddWithValue("@id", bucket.Scope.ScopeId);
                await updRate.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            }

            List<ResourceScopeKey> policyScopes = matchedPolicies.Select(static p => p.Scope).ToList();
            string scopeKeysJson = SerializeScopes(policyScopes);
            string scopeVectorRef = policyScopes.Count == 0
                ? "unconstrained"
                : string.Join('|', policyScopes.Select(static s => $"{(int)s.Kind}:{s.ScopeId}"));

            await using (SqliteCommand insertGrant = conn.CreateCommand())
            {
                insertGrant.Transaction = tx;
                insertGrant.CommandText = """
                    INSERT INTO cluster_quota_grant (
                        grant_id, resource_kind, scope_vector_ref, window_id, worker_id, worker_incarnation,
                        policy_revision, quota_epoch, granted, consumed_or_returned, expires_at_utc,
                        safe_reclaim_state, returned_unused, completed, scope_keys_json)
                    VALUES (
                        @grant_id, 'http', @scope_ref, 'default', @worker_id, @incarnation,
                        @policy_rev, @policy_rev, @granted, 0, @expires_at,
                        0, 0, 0, @scope_keys_json);
                    """;
                insertGrant.Parameters.AddWithValue("@grant_id", grantId);
                insertGrant.Parameters.AddWithValue("@scope_ref", scopeVectorRef);
                insertGrant.Parameters.AddWithValue("@worker_id", request.Worker.WorkerId.Value);
                insertGrant.Parameters.AddWithValue("@incarnation", request.Worker.Incarnation);
                insertGrant.Parameters.AddWithValue("@policy_rev", effectiveMinRevision.Value);
                insertGrant.Parameters.AddWithValue("@granted", (long)grantedCount);
                insertGrant.Parameters.AddWithValue("@expires_at", FormatIso(expiresAt));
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
        finally
        {
            _writeGate.Release();
        }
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

        DateTimeOffset now = _options.TimeProvider.GetUtcNow().ToUniversalTime();
        string nowIso = FormatIso(now);

        await _writeGate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            await using SqliteConnection conn = await OpenConfiguredConnectionAsync(ct).ConfigureAwait(false);
            await using SqliteTransaction tx = conn.BeginTransaction(IsolationLevel.Unspecified, deferred: false);

            await using (SqliteCommand fenceCmd = conn.CreateCommand())
            {
                fenceCmd.Transaction = tx;
                fenceCmd.CommandText = """
                    SELECT max_fenced_incarnation
                    FROM cluster_fenced_worker
                    WHERE worker_id = @worker_id;
                    """;
                fenceCmd.Parameters.AddWithValue("@worker_id", worker.WorkerId.Value);
                object? scalar = await fenceCmd.ExecuteScalarAsync(ct).ConfigureAwait(false);
                if (scalar is long maxFenced && worker.Incarnation <= maxFenced)
                {
                    await tx.RollbackAsync(ct).ConfigureAwait(false);
                    return;
                }
            }

            string? dbWorkerId;
            long dbIncarnation;
            long granted;
            long oldCompleted;
            long oldUnused;
            int oldState;
            string scopeKeysJson;

            await using (SqliteCommand selectGrant = conn.CreateCommand())
            {
                selectGrant.Transaction = tx;
                selectGrant.CommandText = """
                    SELECT worker_id, worker_incarnation, granted, completed, returned_unused, safe_reclaim_state, scope_keys_json
                    FROM cluster_quota_grant
                    WHERE grant_id = @grant_id;
                    """;
                selectGrant.Parameters.AddWithValue("@grant_id", grantId.Trim());

                await using SqliteDataReader reader = await selectGrant.ExecuteReaderAsync(ct).ConfigureAwait(false);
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

            if (delta > 0)
            {
                List<ResourceScopeKey> scopes = DeserializeScopes(scopeKeysJson);
                bool wasFrozen = oldState == (int)QuotaGrantState.FrozenInFlight;
                foreach (ResourceScopeKey scope in scopes)
                {
                    await using SqliteCommand updPol = conn.CreateCommand();
                    updPol.Transaction = tx;
                    updPol.CommandText = wasFrozen
                        ? """
                          UPDATE cluster_resource_policy
                          SET frozen_concurrency = MAX(0, frozen_concurrency - @delta),
                              enforcement_state = CASE
                                  WHEN enforcement_state = 1 AND (active_concurrency + MAX(0, frozen_concurrency - @delta)) <= max_concurrency THEN 2
                                  ELSE enforcement_state
                              END,
                              updated_at_utc = @now
                          WHERE scope_kind = @kind AND scope_id = @id;
                          """
                        : """
                          UPDATE cluster_resource_policy
                          SET active_concurrency = MAX(0, active_concurrency - @delta),
                              enforcement_state = CASE
                                  WHEN enforcement_state = 1 AND (MAX(0, active_concurrency - @delta) + frozen_concurrency) <= max_concurrency THEN 2
                                  ELSE enforcement_state
                              END,
                              updated_at_utc = @now
                          WHERE scope_kind = @kind AND scope_id = @id;
                          """;
                    updPol.Parameters.AddWithValue("@delta", delta);
                    updPol.Parameters.AddWithValue("@now", nowIso);
                    updPol.Parameters.AddWithValue("@kind", (int)scope.Kind);
                    updPol.Parameters.AddWithValue("@id", scope.ScopeId);
                    await updPol.ExecuteNonQueryAsync(ct).ConfigureAwait(false);

                    await TryPruneSingleIdleInheritedRowInTxAsync(conn, tx, scope, now, ct).ConfigureAwait(false);
                }
            }

            await using (SqliteCommand updateGrant = conn.CreateCommand())
            {
                updateGrant.Transaction = tx;
                updateGrant.CommandText = """
                    UPDATE cluster_quota_grant
                    SET completed = @completed,
                        returned_unused = @returned_unused,
                        consumed_or_returned = @total_settled,
                        safe_reclaim_state = @new_state
                    WHERE grant_id = @grant_id;
                    """;
                updateGrant.Parameters.AddWithValue("@grant_id", grantId.Trim());
                updateGrant.Parameters.AddWithValue("@completed", newCompleted);
                updateGrant.Parameters.AddWithValue("@returned_unused", newUnused);
                updateGrant.Parameters.AddWithValue("@total_settled", newSettled);
                updateGrant.Parameters.AddWithValue("@new_state", newState);
                await updateGrant.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            }

            await tx.CommitAsync(ct).ConfigureAwait(false);
        }
        finally
        {
            _writeGate.Release();
        }
    }

    /// <inheritdoc />
    public async ValueTask<int> SweepExpiredGrantsAsync(DateTimeOffset utcNow, CancellationToken ct = default)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        DateTimeOffset utc = utcNow.ToUniversalTime();
        string utcIso = FormatIso(utc);

        await _writeGate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            await using SqliteConnection conn = await OpenConfiguredConnectionAsync(ct).ConfigureAwait(false);
            await using SqliteTransaction tx = conn.BeginTransaction(IsolationLevel.Unspecified, deferred: false);

            List<(string GrantId, int Unreturned, List<ResourceScopeKey> Scopes)> expired = [];
            await using (SqliteCommand selectCmd = conn.CreateCommand())
            {
                selectCmd.Transaction = tx;
                selectCmd.CommandText = """
                    SELECT grant_id, granted, completed, returned_unused, scope_keys_json, expires_at_utc
                    FROM cluster_quota_grant
                    WHERE safe_reclaim_state = 0
                    ORDER BY grant_id ASC;
                    """;

                await using SqliteDataReader reader = await selectCmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
                while (await reader.ReadAsync(ct).ConfigureAwait(false))
                {
                    DateTimeOffset expiresAt = ParseIso(reader.GetString(5));
                    if (expiresAt > utc)
                    {
                        continue;
                    }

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

            foreach ((string grantId, int unreturned, List<ResourceScopeKey> scopes) in expired)
            {
                int nextState = unreturned <= 0 ? (int)QuotaGrantState.Completed : (int)QuotaGrantState.FrozenInFlight;
                await using (SqliteCommand updGrant = conn.CreateCommand())
                {
                    updGrant.Transaction = tx;
                    updGrant.CommandText = "UPDATE cluster_quota_grant SET safe_reclaim_state = @state WHERE grant_id = @id;";
                    updGrant.Parameters.AddWithValue("@state", nextState);
                    updGrant.Parameters.AddWithValue("@id", grantId);
                    await updGrant.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
                }

                if (unreturned > 0)
                {
                    frozenGrantCount++;
                    foreach (ResourceScopeKey scope in scopes)
                    {
                        freezeByScope[scope] = freezeByScope.TryGetValue(scope, out int acc) ? acc + unreturned : unreturned;
                    }
                }
            }

            foreach ((ResourceScopeKey scope, int delta) in freezeByScope)
            {
                await using SqliteCommand moveCmd = conn.CreateCommand();
                moveCmd.Transaction = tx;
                moveCmd.CommandText = """
                    UPDATE cluster_resource_policy
                    SET active_concurrency = MAX(0, active_concurrency - @delta),
                        frozen_concurrency = frozen_concurrency + @delta,
                        updated_at_utc = @now
                    WHERE scope_kind = @kind AND scope_id = @id;
                    """;
                moveCmd.Parameters.AddWithValue("@delta", delta);
                moveCmd.Parameters.AddWithValue("@now", utcIso);
                moveCmd.Parameters.AddWithValue("@kind", (int)scope.Kind);
                moveCmd.Parameters.AddWithValue("@id", scope.ScopeId);
                await moveCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            }

            await tx.CommitAsync(ct).ConfigureAwait(false);
            return frozenGrantCount;
        }
        finally
        {
            _writeGate.Release();
        }
    }

    /// <inheritdoc />
    public async ValueTask<int> ConfirmWorkerStoppedAsync(WorkerIdentity stoppedWorker, CancellationToken ct = default)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        DateTimeOffset now = _options.TimeProvider.GetUtcNow().ToUniversalTime();
        string nowIso = FormatIso(now);

        await _writeGate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            await using SqliteConnection conn = await OpenConfiguredConnectionAsync(ct).ConfigureAwait(false);
            await using SqliteTransaction tx = conn.BeginTransaction(IsolationLevel.Unspecified, deferred: false);

            await using (SqliteCommand upsertFence = conn.CreateCommand())
            {
                upsertFence.Transaction = tx;
                upsertFence.CommandText = """
                    INSERT INTO cluster_fenced_worker (worker_id, max_fenced_incarnation, fenced_at_utc)
                    VALUES (@worker_id, @incarnation, @now)
                    ON CONFLICT (worker_id) DO UPDATE
                        SET max_fenced_incarnation = MAX(cluster_fenced_worker.max_fenced_incarnation, excluded.max_fenced_incarnation),
                            fenced_at_utc = excluded.fenced_at_utc;
                    """;
                upsertFence.Parameters.AddWithValue("@worker_id", stoppedWorker.WorkerId.Value);
                upsertFence.Parameters.AddWithValue("@incarnation", stoppedWorker.Incarnation);
                upsertFence.Parameters.AddWithValue("@now", nowIso);
                await upsertFence.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            }

            List<(string GrantId, int Unreturned, int State, List<ResourceScopeKey> Scopes)> toReclaim = [];
            await using (SqliteCommand selectGrants = conn.CreateCommand())
            {
                selectGrants.Transaction = tx;
                selectGrants.CommandText = """
                    SELECT grant_id, granted, completed, returned_unused, safe_reclaim_state, scope_keys_json
                    FROM cluster_quota_grant
                    WHERE worker_id = @worker_id
                      AND worker_incarnation <= @incarnation
                      AND safe_reclaim_state IN (0, 2)
                    ORDER BY grant_id ASC;
                    """;
                selectGrants.Parameters.AddWithValue("@worker_id", stoppedWorker.WorkerId.Value);
                selectGrants.Parameters.AddWithValue("@incarnation", stoppedWorker.Incarnation);

                await using SqliteDataReader reader = await selectGrants.ExecuteReaderAsync(ct).ConfigureAwait(false);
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
            foreach ((string grantId, int unreturned, int state, List<ResourceScopeKey> scopes) in toReclaim)
            {
                await using (SqliteCommand markCmd = conn.CreateCommand())
                {
                    markCmd.Transaction = tx;
                    markCmd.CommandText = "UPDATE cluster_quota_grant SET safe_reclaim_state = 3 WHERE grant_id = @id;";
                    markCmd.Parameters.AddWithValue("@id", grantId);
                    await markCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
                }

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

            foreach ((ResourceScopeKey scope, (int actDelta, int frzDelta)) in releaseByScope)
            {
                await using SqliteCommand releaseCmd = conn.CreateCommand();
                releaseCmd.Transaction = tx;
                releaseCmd.CommandText = """
                    UPDATE cluster_resource_policy
                    SET active_concurrency = MAX(0, active_concurrency - @act_delta),
                        frozen_concurrency = MAX(0, frozen_concurrency - @frz_delta),
                        enforcement_state = CASE
                            WHEN enforcement_state = 1
                             AND (MAX(0, active_concurrency - @act_delta) + MAX(0, frozen_concurrency - @frz_delta)) <= max_concurrency
                            THEN 2
                            ELSE enforcement_state
                        END,
                        updated_at_utc = @now
                    WHERE scope_kind = @kind AND scope_id = @id;
                    """;
                releaseCmd.Parameters.AddWithValue("@act_delta", actDelta);
                releaseCmd.Parameters.AddWithValue("@frz_delta", frzDelta);
                releaseCmd.Parameters.AddWithValue("@now", nowIso);
                releaseCmd.Parameters.AddWithValue("@kind", (int)scope.Kind);
                releaseCmd.Parameters.AddWithValue("@id", scope.ScopeId);
                await releaseCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);

                await TryPruneSingleIdleInheritedRowInTxAsync(conn, tx, scope, now, ct).ConfigureAwait(false);
            }

            await tx.CommitAsync(ct).ConfigureAwait(false);
            return toReclaim.Count;
        }
        finally
        {
            _writeGate.Release();
        }
    }

    /// <inheritdoc />
    public ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) == 0)
        {
            _writeGate.Dispose();
            using SqliteConnection poolConn = new(_connectionString);
            SqliteConnection.ClearPool(poolConn);
        }

        return ValueTask.CompletedTask;
    }

    private async ValueTask<SqliteConnection> OpenConfiguredConnectionAsync(CancellationToken ct)
    {
        SqliteConnection conn = new(_connectionString);
        await conn.OpenAsync(ct).ConfigureAwait(false);
        await using SqliteCommand pragma = conn.CreateCommand();
        pragma.CommandText = "PRAGMA synchronous = FULL; PRAGMA foreign_keys = ON; PRAGMA busy_timeout = 5000;";
        await pragma.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        return conn;
    }

    private static async ValueTask<Dictionary<ResourceScopeKind, WildcardPolicyTemplate>> ReadWildcardTemplatesInTxAsync(
        SqliteConnection conn,
        SqliteTransaction tx,
        IReadOnlyList<ResourceScopeKey> scopes,
        CancellationToken ct)
    {
        Dictionary<ResourceScopeKind, WildcardPolicyTemplate> templates = new();
        HashSet<ResourceScopeKind> checkedKinds = [];
        foreach (ResourceScopeKey scope in scopes)
        {
            if (scope.Kind == ResourceScopeKind.Global ||
                string.Equals(scope.ScopeId, WildcardScopeId, StringComparison.Ordinal) ||
                !checkedKinds.Add(scope.Kind))
            {
                continue;
            }

            await using SqliteCommand cmd = conn.CreateCommand();
            cmd.Transaction = tx;
            cmd.CommandText = """
                SELECT policy_revision, max_concurrency, max_rps, max_buffered_bytes
                FROM cluster_resource_policy
                WHERE scope_kind = @kind AND scope_id = '*';
                """;
            cmd.Parameters.AddWithValue("@kind", (int)scope.Kind);

            await using SqliteDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
            if (await reader.ReadAsync(ct).ConfigureAwait(false))
            {
                templates[scope.Kind] = new WildcardPolicyTemplate(
                    new PolicyRevision(reader.GetInt64(0)),
                    reader.GetInt32(1),
                    reader.IsDBNull(2) ? null : reader.GetDouble(2),
                    reader.IsDBNull(3) ? null : reader.GetInt64(3));
            }
        }

        return templates;
    }

    private static async ValueTask UpsertRateBucketInTxAsync(
        SqliteConnection conn,
        SqliteTransaction tx,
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

            await using (SqliteCommand bucketSelect = conn.CreateCommand())
            {
                bucketSelect.Transaction = tx;
                bucketSelect.CommandText = """
                    SELECT available_tokens, last_refill_at_utc, capacity, refill_per_sec
                    FROM cluster_rate_bucket
                    WHERE scope_kind = @kind AND scope_id = @id;
                    """;
                bucketSelect.Parameters.AddWithValue("@kind", (int)scope.Kind);
                bucketSelect.Parameters.AddWithValue("@id", scope.ScopeId);

                await using SqliteDataReader reader = await bucketSelect.ExecuteReaderAsync(ct).ConfigureAwait(false);
                if (await reader.ReadAsync(ct).ConfigureAwait(false))
                {
                    hasBucket = true;
                    oldTokens = reader.GetDouble(0);
                    lastRefill = ParseIso(reader.GetString(1));
                    oldCapacity = reader.GetDouble(2);
                    oldRps = reader.GetDouble(3);
                }
            }

            if (hasBucket)
            {
                double elapsedSec = Math.Max(0.0, (now - lastRefill).TotalSeconds);
                double refilled = Math.Min(oldCapacity, oldTokens + (elapsedSec * oldRps));
                double clampedTokens = Math.Min(newCapacity, refilled);
                DateTimeOffset monotonicRefill = now >= lastRefill ? now : lastRefill;

                await using SqliteCommand upd = conn.CreateCommand();
                upd.Transaction = tx;
                upd.CommandText = """
                    UPDATE cluster_rate_bucket
                    SET available_tokens = @tokens,
                        last_refill_at_utc = @refill_at,
                        capacity = @capacity,
                        refill_per_sec = @rps
                    WHERE scope_kind = @kind AND scope_id = @id;
                    """;
                upd.Parameters.AddWithValue("@kind", (int)scope.Kind);
                upd.Parameters.AddWithValue("@id", scope.ScopeId);
                upd.Parameters.AddWithValue("@tokens", clampedTokens);
                upd.Parameters.AddWithValue("@refill_at", FormatIso(monotonicRefill));
                upd.Parameters.AddWithValue("@capacity", newCapacity);
                upd.Parameters.AddWithValue("@rps", newRps);
                await upd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            }
            else
            {
                await using SqliteCommand ins = conn.CreateCommand();
                ins.Transaction = tx;
                ins.CommandText = """
                    INSERT INTO cluster_rate_bucket (scope_kind, scope_id, available_tokens, last_refill_at_utc, capacity, refill_per_sec)
                    VALUES (@kind, @id, @tokens, @now, @capacity, @rps);
                    """;
                ins.Parameters.AddWithValue("@kind", (int)scope.Kind);
                ins.Parameters.AddWithValue("@id", scope.ScopeId);
                ins.Parameters.AddWithValue("@tokens", newCapacity);
                ins.Parameters.AddWithValue("@now", FormatIso(now));
                ins.Parameters.AddWithValue("@capacity", newCapacity);
                ins.Parameters.AddWithValue("@rps", newRps);
                await ins.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            }
        }
        else
        {
            await using SqliteCommand del = conn.CreateCommand();
            del.Transaction = tx;
            del.CommandText = "DELETE FROM cluster_rate_bucket WHERE scope_kind = @kind AND scope_id = @id;";
            del.Parameters.AddWithValue("@kind", (int)scope.Kind);
            del.Parameters.AddWithValue("@id", scope.ScopeId);
            await del.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        }
    }

    private static async ValueTask<bool> CanPruneIdleInheritedRateBucketAsync(
        SqliteConnection conn,
        SqliteTransaction tx,
        ResourceScopeKey scope,
        DateTimeOffset now,
        CancellationToken ct)
    {
        await using SqliteCommand cmd = conn.CreateCommand();
        cmd.Transaction = tx;
        cmd.CommandText = """
            SELECT available_tokens, last_refill_at_utc, capacity, refill_per_sec
            FROM cluster_rate_bucket
            WHERE scope_kind = @kind AND scope_id = @id;
            """;
        cmd.Parameters.AddWithValue("@kind", (int)scope.Kind);
        cmd.Parameters.AddWithValue("@id", scope.ScopeId);

        await using SqliteDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        if (!await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            return true;
        }

        double stored = reader.GetDouble(0);
        DateTimeOffset lastRefill = ParseIso(reader.GetString(1));
        double capacity = reader.GetDouble(2);
        double refill = reader.GetDouble(3);
        double elapsed = Math.Max(0.0, (now - lastRefill).TotalSeconds);
        double effective = Math.Min(capacity, stored + (elapsed * refill));
        return effective >= capacity - 1e-6;
    }

    private static async ValueTask DeleteInheritedRowInTxAsync(
        SqliteConnection conn,
        SqliteTransaction tx,
        ResourceScopeKey scope,
        CancellationToken ct)
    {
        await using (SqliteCommand delBucket = conn.CreateCommand())
        {
            delBucket.Transaction = tx;
            delBucket.CommandText = "DELETE FROM cluster_rate_bucket WHERE scope_kind = @kind AND scope_id = @id;";
            delBucket.Parameters.AddWithValue("@kind", (int)scope.Kind);
            delBucket.Parameters.AddWithValue("@id", scope.ScopeId);
            await delBucket.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        }

        await using (SqliteCommand delPol = conn.CreateCommand())
        {
            delPol.Transaction = tx;
            delPol.CommandText = """
                DELETE FROM cluster_resource_policy
                WHERE scope_kind = @kind
                  AND scope_id = @id
                  AND is_inherited_default = 1
                  AND active_concurrency = 0
                  AND frozen_concurrency = 0;
                """;
            delPol.Parameters.AddWithValue("@kind", (int)scope.Kind);
            delPol.Parameters.AddWithValue("@id", scope.ScopeId);
            await delPol.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        }
    }

    private static async ValueTask TryPruneSingleIdleInheritedRowInTxAsync(
        SqliteConnection conn,
        SqliteTransaction tx,
        ResourceScopeKey scope,
        DateTimeOffset now,
        CancellationToken ct)
    {
        bool isIdleInherited = false;
        await using (SqliteCommand check = conn.CreateCommand())
        {
            check.Transaction = tx;
            check.CommandText = """
                SELECT 1
                FROM cluster_resource_policy
                WHERE scope_kind = @kind
                  AND scope_id = @id
                  AND is_inherited_default = 1
                  AND active_concurrency = 0
                  AND frozen_concurrency = 0;
                """;
            check.Parameters.AddWithValue("@kind", (int)scope.Kind);
            check.Parameters.AddWithValue("@id", scope.ScopeId);
            isIdleInherited = await check.ExecuteScalarAsync(ct).ConfigureAwait(false) is not null;
        }

        if (isIdleInherited && await CanPruneIdleInheritedRateBucketAsync(conn, tx, scope, now, ct).ConfigureAwait(false))
        {
            await DeleteInheritedRowInTxAsync(conn, tx, scope, ct).ConfigureAwait(false);
        }
    }

    private static QuotaScopeOccupancy ReadOccupancyRow(
        SqliteDataReader reader,
        ResourceScopeKey scope,
        int startOffset,
        DateTimeOffset now)
    {
        PolicyRevision revision = new(reader.GetInt64(startOffset));
        int maxConcurrency = reader.GetInt32(startOffset + 1);
        double? maxRps = reader.IsDBNull(startOffset + 2) ? null : reader.GetDouble(startOffset + 2);
        long? maxBufferedBytes = reader.IsDBNull(startOffset + 3) ? null : reader.GetInt64(startOffset + 3);
        PolicyEnforcementState state = (PolicyEnforcementState)reader.GetInt32(startOffset + 4);
        int active = reader.GetInt32(startOffset + 5);
        int frozen = reader.GetInt32(startOffset + 6);

        double? availableTokens = null;
        if (!reader.IsDBNull(startOffset + 7))
        {
            double stored = reader.GetDouble(startOffset + 7);
            DateTimeOffset lastRefill = ParseIso(reader.GetString(startOffset + 8));
            double capacity = reader.GetDouble(startOffset + 9);
            double refill = reader.GetDouble(startOffset + 10);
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

    private static bool IsWildcardScope(ResourceScopeKey scope) =>
        scope.Kind != ResourceScopeKind.Global &&
        string.Equals(scope.ScopeId, WildcardScopeId, StringComparison.Ordinal);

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

    private static string FormatIso(DateTimeOffset dto) =>
        dto.UtcDateTime.ToString("O", CultureInfo.InvariantCulture);

    private static DateTimeOffset ParseIso(string raw) =>
        DateTimeOffset.Parse(raw, CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind).ToUniversalTime();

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
        ResourceScopeKey Scope,
        double RefilledTokens,
        DateTimeOffset MonotonicRefillAt);
}
