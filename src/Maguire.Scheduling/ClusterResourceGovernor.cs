using System.Collections.Concurrent;
using System.Globalization;
using System.Net;
using System.Threading.Channels;
using System.Threading.RateLimiting;
using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Observability;
using Maguire.Abstractions.Ports;

namespace Maguire.Scheduling;

/// <summary>
/// Configuration options for <see cref="ClusterResourceGovernor"/>.
/// </summary>
public sealed class ClusterResourceGovernorOptions
{
    /// <summary>
    /// Gets or sets the small-batch credit grant size requested from <see cref="IQuotaGrantAuthority"/> (defaults to 4).
    /// </summary>
    public int GrantBatchSize { get; init; } = 4;

    /// <summary>
    /// Gets or sets the lease TTL for worker-held batch grants (defaults to 30 seconds).
    /// </summary>
    public TimeSpan GrantTtl { get; init; } = TimeSpan.FromSeconds(30);

    /// <summary>
    /// Gets or sets the worker concurrency, pipeline stage slot, byte budget, and auto-throttle configuration.
    /// </summary>
    public MaguireConcurrencyOptions ConcurrencyOptions { get; init; } = new();

    /// <summary>
    /// Gets or sets the <see cref="System.TimeProvider"/> used for grant expiry checks.
    /// </summary>
    public TimeProvider TimeProvider { get; init; } = TimeProvider.System;
}

/// <summary>
/// Cluster-aware <see cref="IResourceGovernor"/> coordinating worker-local small-batch credit caching
/// against an authoritative <see cref="IQuotaGrantAuthority"/>, independent local stage limiters
/// (<see cref="ConcurrencyLimiter"/>), and atomic worker buffered byte budgets (<c>TECHNICAL-SPEC.md</c> §12.3.4,
/// <c>08-CONCURRENCY-OPTIONS.md</c>, <c>A01</c>, <c>A05</c>, <c>A08</c>).
/// </summary>
public sealed class ClusterResourceGovernor : IResourceGovernor, IAsyncDisposable, IDisposable
{
    private readonly WorkerIdentity _worker;
    private readonly IQuotaGrantAuthority _authority;
    private readonly ClusterResourceGovernorOptions _options;
    private readonly Lock _cacheLock = new();
    private readonly Dictionary<(string ScopesKey, bool ConsumeRate), List<LocalGrantBucket>> _cachedBuckets = new();
    private readonly Dictionary<string, LocalGrantBucket> _pendingSettlementBuckets = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<(string ScopesKey, bool ConsumeRate), SemaphoreSlim> _acquireGates = new();
    private readonly Dictionary<ResourceScopeKey, long> _knownRevisions = new();
    private readonly Dictionary<ResourceScopeKey, long> _scopeMaxBufferedBytes = new();
    private readonly Dictionary<ResourceScopeKey, long> _scopeBufferedBytes = new();
    private readonly Dictionary<ResourceStageKind, ConcurrencyLimiter> _stageLimiters;
    private readonly Channel<SettlementCommand> _settlementChannel;
    private readonly Task _settlementLoopTask;
    private readonly object _waiterLock = new();
    private readonly List<TaskCompletionSource<bool>> _waiters = [];
    private long _workerBufferedBytes;
    private long _nextPermitId;
    private int _disposed;

    /// <summary>
    /// Initializes a new <see cref="ClusterResourceGovernor"/> for <paramref name="worker"/>.
    /// </summary>
    public ClusterResourceGovernor(
        WorkerIdentity worker,
        IQuotaGrantAuthority authority,
        ClusterResourceGovernorOptions? options = null)
    {
        ArgumentNullException.ThrowIfNull(authority);
        _worker = worker;
        _authority = authority;
        _options = options ?? new ClusterResourceGovernorOptions();

        if (_options.GrantBatchSize <= 0)
        {
            throw new ArgumentOutOfRangeException(nameof(options), "GrantBatchSize must be positive.");
        }

        if (_options.GrantTtl <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(options), "GrantTtl must be positive.");
        }

        if (_options.ConcurrencyOptions.Resource.MaxBufferedBytesPerWorker < 0)
        {
            throw new ArgumentOutOfRangeException(nameof(options), "MaxBufferedBytesPerWorker cannot be negative.");
        }

        PipelineSlotOptions pipeline = _options.ConcurrencyOptions.Pipeline;
        _stageLimiters = new Dictionary<ResourceStageKind, ConcurrencyLimiter>
        {
            [ResourceStageKind.CpuParse] = CreateStageLimiter(pipeline.ParseSlots),
            [ResourceStageKind.Storage] = CreateStageLimiter(pipeline.StorageSlots),
            [ResourceStageKind.FileTransfer] = CreateStageLimiter(pipeline.FileSlots),
            [ResourceStageKind.Browser] = CreateStageLimiter(pipeline.BrowserSlots),
        };

        _settlementChannel = Channel.CreateBounded<SettlementCommand>(new BoundedChannelOptions(4096)
        {
            FullMode = BoundedChannelFullMode.Wait,
            SingleWriter = false,
            SingleReader = true,
        });
        _settlementLoopTask = Task.Run(RunSettlementLoopAsync);

        if (_authority is IQuotaPolicyChangeNotifier notifier)
        {
            notifier.PolicyUpdated += OnAuthorityPolicyUpdated;
        }
    }

    /// <summary>
    /// Gets the current buffered response bytes reserved on this worker.
    /// </summary>
    public long CurrentWorkerBufferedBytes => Volatile.Read(ref _workerBufferedBytes);

    /// <summary>
    /// Gets the number of unused batch credits currently cached locally on this worker.
    /// </summary>
    public int CachedUnusedCreditCount
    {
        get
        {
            using (_cacheLock.EnterScope())
            {
                int total = 0;
                foreach (List<LocalGrantBucket> list in _cachedBuckets.Values)
                {
                    foreach (LocalGrantBucket bucket in list)
                    {
                        total += bucket.RemainingUnused;
                    }
                }

                return total;
            }
        }
    }

    /// <inheritdoc />
    public async ValueTask<IResourcePermit> AcquireHttpPermitAsync(
        HttpAdmissionRequest request,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        ct.ThrowIfCancellationRequested();
        ArgumentOutOfRangeException.ThrowIfNegative(request.EstimatedResponseBytes);

        List<ResourceScopeKey> scopes = BuildCanonicalHttpScopes(request);
        string scopesKey = FormatScopesKey(scopes);
        ResourceScopeKey byteScope = new(ResourceScopeKind.Worker, request.Worker.WorkerId.Value);
        ResourceWaitReason firstWaitReason = ResourceWaitReason.None;

        while (true)
        {
            ct.ThrowIfCancellationRequested();
            ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);

            if (!TryReserveBytesCore(byteScope, scopes, request.EstimatedResponseBytes))
            {
                if (firstWaitReason == ResourceWaitReason.None)
                {
                    firstWaitReason = ResourceWaitReason.ByteBudget;
                }

                await WaitForSignalAsync(TimeSpan.FromMilliseconds(15), ct).ConfigureAwait(false);
                continue;
            }

            bool bytesHeld = true;
            try
            {
                if (TryConsumeLocalCredit(scopesKey, request.ConsumeRateToken, out LocalGrantBucket? localBucket))
                {
                    bytesHeld = false;
                    return CreateHttpPermit(localBucket!, byteScope, scopes, request.EstimatedResponseBytes, firstWaitReason);
                }

                // Single-flight authority grant acquisition per (scopesKey, consumeRate) so concurrent tasks on one worker share one batch.
                SemaphoreSlim acquireGate = _acquireGates.GetOrAdd((scopesKey, request.ConsumeRateToken), static _ => new SemaphoreSlim(1, 1));
                await acquireGate.WaitAsync(ct).ConfigureAwait(false);
                QuotaGrantReceipt receipt;
                try
                {
                    if (TryConsumeLocalCredit(scopesKey, request.ConsumeRateToken, out LocalGrantBucket? sharedBucket))
                    {
                        bytesHeld = false;
                        return CreateHttpPermit(sharedBucket!, byteScope, scopes, request.EstimatedResponseBytes, firstWaitReason);
                    }

                    try
                    {
                        // Drain any completed local settlements before requesting fresh capacity from the authority.
                        await FlushSettlementsAsync(ct).ConfigureAwait(false);

                        QuotaGrantRequest grantRequest = new(
                            request.Worker,
                            scopes,
                            _options.GrantBatchSize,
                            request.ConsumeRateToken,
                            _options.GrantTtl);
                        receipt = await _authority.TryAcquireGrantAsync(grantRequest, ct).ConfigureAwait(false);
                    }
                    catch (OperationCanceledException) when (ct.IsCancellationRequested)
                    {
                        throw;
                    }
                    catch (Exception ex)
                    {
                        // On authority partition, allow spending ONLY already-held valid unexpired local credits; otherwise fail closed (A08).
                        if (TryConsumeLocalCredit(scopesKey, request.ConsumeRateToken, out LocalGrantBucket? fallbackBucket))
                        {
                            bytesHeld = false;
                            return CreateHttpPermit(fallbackBucket!, byteScope, scopes, request.EstimatedResponseBytes, firstWaitReason);
                        }

                        throw new QuotaAdmissionException(
                            ResourceWaitReason.GrantUnavailable,
                            "Cluster quota grant authority is unavailable and no valid local unexpired credits remain.",
                            null,
                            ex);
                    }

                    if (receipt.GrantedCount > 0)
                    {
                        DateTimeOffset now = _options.TimeProvider.GetUtcNow().ToUniversalTime();
                        if (receipt.ExpiresAtUtc <= now)
                        {
                            LocalGrantBucket expiredBucket = new(
                                receipt.GrantId,
                                scopesKey,
                                scopes,
                                request.ConsumeRateToken,
                                receipt.ExpiresAtUtc,
                                receipt.EffectiveMinPolicyRevision,
                                receipt.ScopeRevisions,
                                receipt.GrantedCount,
                                initialInFlight: 0)
                            {
                                Recalled = true,
                                UnusedReturnedCount = receipt.GrantedCount,
                                RemainingUnused = 0,
                            };

                            using (_cacheLock.EnterScope())
                            {
                                _pendingSettlementBuckets[expiredBucket.GrantId] = expiredBucket;
                            }

                            _settlementChannel.Writer.TryWrite(SettlementCommand.Wakeup());
                            ReleaseBytesCore(byteScope, scopes, request.EstimatedResponseBytes);
                            bytesHeld = false;
                            await WaitForSignalAsync(TimeSpan.FromMilliseconds(20), ct).ConfigureAwait(false);
                            continue;
                        }

                        LocalGrantBucket newBucket = RegisterGrantBucket(
                            scopesKey,
                            scopes,
                            request.ConsumeRateToken,
                            receipt,
                            reserveOneForCaller: true,
                            out List<LocalGrantBucket> staleToRecall);

                        if (staleToRecall.Count > 0)
                        {
                            try
                            {
                                await ReturnStaleUnusedAsync(staleToRecall, ct).ConfigureAwait(false);
                            }
                            catch (OperationCanceledException) when (ct.IsCancellationRequested)
                            {
                                CompleteHttpConcurrency(newBucket, synchronous: true);
                                throw;
                            }
                            catch
                            {
                                // Stale buckets remain tracked in _pendingSettlementBuckets for idempotent retry.
                                _settlementChannel.Writer.TryWrite(SettlementCommand.Wakeup());
                            }
                        }

                        bytesHeld = false;
                        return CreateHttpPermit(newBucket, byteScope, scopes, request.EstimatedResponseBytes, firstWaitReason);
                    }
                }
                finally
                {
                    acquireGate.Release();
                }

                if (receipt.GrantedCount == 0)
                {
                    if (firstWaitReason == ResourceWaitReason.None)
                    {
                        firstWaitReason = receipt.WaitReason;
                    }

                    ReleaseBytesCore(byteScope, scopes, request.EstimatedResponseBytes);
                    bytesHeld = false;

                    TimeSpan delay = receipt.SuggestedRetryDelay is TimeSpan suggested && suggested > TimeSpan.Zero
                        ? (suggested > TimeSpan.FromMilliseconds(50) ? TimeSpan.FromMilliseconds(50) : suggested)
                        : TimeSpan.FromMilliseconds(20);
                    await WaitForSignalAsync(delay, ct).ConfigureAwait(false);
                    continue;
                }
            }
            finally
            {
                if (bytesHeld)
                {
                    ReleaseBytesCore(byteScope, scopes, request.EstimatedResponseBytes);
                }
            }
        }
    }

    /// <inheritdoc />
    public async ValueTask<IResourcePermit> AcquireStagePermitAsync(
        ResourceStageKind stage,
        ResourceScopeKey scope,
        long estimatedBytes = 0,
        CancellationToken ct = default)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        ct.ThrowIfCancellationRequested();
        ArgumentOutOfRangeException.ThrowIfNegative(estimatedBytes);

        if (stage == ResourceStageKind.Http)
        {
            throw new ArgumentException("Use AcquireHttpPermitAsync for HTTP stage admissions.", nameof(stage));
        }

        ConcurrencyLimiter limiter = _stageLimiters[stage];
        RateLimitLease? lease = null;

        while (true)
        {
            ct.ThrowIfCancellationRequested();
            ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);

            lease = limiter.AttemptAcquire(1);
            if (!lease.IsAcquired)
            {
                lease.Dispose();
                lease = null;
                await WaitForSignalAsync(TimeSpan.FromMilliseconds(10), ct).ConfigureAwait(false);
                continue;
            }

            if (estimatedBytes > 0 && !TryReserveBytesCore(scope, [scope], estimatedBytes))
            {
                lease.Dispose();
                lease = null;
                await WaitForSignalAsync(TimeSpan.FromMilliseconds(15), ct).ConfigureAwait(false);
                continue;
            }

            return new StagePermit(
                Interlocked.Increment(ref _nextPermitId),
                PolicyRevision.Zero,
                stage,
                estimatedBytes,
                lease,
                scope,
                this);
        }
    }

    /// <inheritdoc />
    public bool TryReserveBytes(ResourceScopeKey scope, long bytes, out IResourcePermit? permit)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        ArgumentOutOfRangeException.ThrowIfNegative(bytes);

        if (!TryReserveBytesCore(scope, [scope], bytes))
        {
            permit = null;
            return false;
        }

        permit = new StagePermit(
            Interlocked.Increment(ref _nextPermitId),
            PolicyRevision.Zero,
            ResourceStageKind.Http,
            bytes,
            lease: null,
            scope,
            this);
        return true;
    }

    /// <inheritdoc />
    public async ValueTask<IResourcePermit> AcquireBytesAsync(
        ResourceScopeKey scope,
        long bytes,
        CancellationToken ct = default)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        ct.ThrowIfCancellationRequested();
        ArgumentOutOfRangeException.ThrowIfNegative(bytes);

        while (true)
        {
            ct.ThrowIfCancellationRequested();
            if (TryReserveBytes(scope, bytes, out IResourcePermit? permit) && permit is not null)
            {
                return permit;
            }

            await WaitForSignalAsync(TimeSpan.FromMilliseconds(15), ct).ConfigureAwait(false);
        }
    }

    /// <inheritdoc />
    public async ValueTask<ResourcePolicySnapshot?> GetPolicySnapshotAsync(
        ResourceScopeKey scope,
        CancellationToken ct = default)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        await FlushSettlementsAsync(ct).ConfigureAwait(false);
        ResourcePolicySnapshot? snapshot = await _authority.GetPolicySnapshotAsync(scope, ct).ConfigureAwait(false);
        if (snapshot is null)
        {
            return null;
        }

        long buffered = GetScopeBufferedBytes(scope);
        ResourceWaitReason waitReason = snapshot.PrimaryWaitReason;
        if (waitReason == ResourceWaitReason.None &&
            snapshot.Policy.MaxBufferedBytes is long maxBytes &&
            buffered >= maxBytes)
        {
            waitReason = ResourceWaitReason.ByteBudget;
        }

        return snapshot with { CurrentBufferedBytes = buffered, PrimaryWaitReason = waitReason };
    }

    /// <inheritdoc />
    public async ValueTask<ResourcePolicySnapshot> UpdatePolicyAsync(
        ResourceQuotaPolicy policy,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(policy);
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);

        await FlushSettlementsAsync(ct).ConfigureAwait(false);
        ResourcePolicySnapshot snapshot = await _authority.UpsertPolicyAsync(policy, ct).ConfigureAwait(false);

        using (_cacheLock.EnterScope())
        {
            _knownRevisions[policy.Scope] = policy.Revision.Value;
            if (policy.MaxBufferedBytes.HasValue)
            {
                _scopeMaxBufferedBytes[policy.Scope] = policy.MaxBufferedBytes.Value;
            }
            else
            {
                _scopeMaxBufferedBytes.Remove(policy.Scope);
            }
        }

        await RecallUnusedCreditsAsync(policy.Scope, ct).ConfigureAwait(false);
        await FlushSettlementsAsync(ct).ConfigureAwait(false);
        snapshot = await _authority.GetPolicySnapshotAsync(policy.Scope, ct).ConfigureAwait(false) ?? snapshot;
        NotifyWaiters();
        return snapshot;
    }

    /// <summary>
    /// Recalls and returns all locally cached unused batch credits (optionally filtered to <paramref name="scope"/>)
    /// back to <see cref="IQuotaGrantAuthority"/>.
    /// </summary>
    public async ValueTask<int> RecallUnusedCreditsAsync(
        ResourceScopeKey? scope = null,
        CancellationToken ct = default)
    {
        List<(LocalGrantBucket Bucket, int UnusedReturnedNow)> toReturn = [];

        using (_cacheLock.EnterScope())
        {
            foreach (List<LocalGrantBucket> list in _cachedBuckets.Values)
            {
                foreach (LocalGrantBucket bucket in list)
                {
                    if (scope.HasValue && !bucket.Scopes.Contains(scope.Value))
                    {
                        continue;
                    }

                    if (bucket.RemainingUnused <= 0)
                    {
                        continue;
                    }

                    int unusedNow = bucket.RemainingUnused;
                    bucket.Recalled = true;
                    bucket.UnusedReturnedCount += unusedNow;
                    bucket.RemainingUnused = 0;
                    _pendingSettlementBuckets[bucket.GrantId] = bucket;
                    toReturn.Add((bucket, unusedNow));
                }
            }
        }

        int returned = 0;
        foreach ((LocalGrantBucket bucket, int unusedNow) in toReturn)
        {
            await SettleBucketAsync(bucket, ct).ConfigureAwait(false);
            returned += unusedNow;
        }

        await FlushSettlementsAsync(ct).ConfigureAwait(false);
        return returned;
    }

    /// <summary>
    /// Flushes all pending asynchronous credit settlements to <see cref="IQuotaGrantAuthority"/>.
    /// </summary>
    public async ValueTask FlushSettlementsAsync(CancellationToken ct = default)
    {
        if (Volatile.Read(ref _disposed) != 0)
        {
            return;
        }

        TaskCompletionSource barrier = new(TaskCreationOptions.RunContinuationsAsynchronously);
        try
        {
            await _settlementChannel.Writer.WriteAsync(SettlementCommand.Barrier(barrier), ct).ConfigureAwait(false);
        }
        catch (ChannelClosedException) when (Volatile.Read(ref _disposed) != 0)
        {
            return;
        }

        await barrier.Task.WaitAsync(ct).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
        {
            return;
        }

        if (_authority is IQuotaPolicyChangeNotifier notifier)
        {
            notifier.PolicyUpdated -= OnAuthorityPolicyUpdated;
        }

        try
        {
            await RecallUnusedCreditsAsync(null, CancellationToken.None).ConfigureAwait(false);
        }
        catch
        {
            // Best-effort recall during disposal; remaining credits expire safely via TTL/fencing.
        }

        _settlementChannel.Writer.TryComplete();
        try
        {
            await _settlementLoopTask.ConfigureAwait(false);
        }
        catch
        {
        }

        NotifyWaiters();
        foreach (ConcurrencyLimiter limiter in _stageLimiters.Values)
        {
            limiter.Dispose();
        }
    }

    /// <inheritdoc />
    public void Dispose()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
        {
            return;
        }

        if (_authority is IQuotaPolicyChangeNotifier notifier)
        {
            notifier.PolicyUpdated -= OnAuthorityPolicyUpdated;
        }

        _settlementChannel.Writer.TryComplete();
        NotifyWaiters();
        foreach (ConcurrencyLimiter limiter in _stageLimiters.Values)
        {
            limiter.Dispose();
        }
    }

    private void OnAuthorityPolicyUpdated(ResourceScopeKey scope, PolicyRevision revision)
    {
        bool queuedAny = false;
        using (_cacheLock.EnterScope())
        {
            if (_knownRevisions.TryGetValue(scope, out long known) && revision.Value <= known)
            {
                return;
            }

            _knownRevisions[scope] = revision.Value;
            foreach (List<LocalGrantBucket> list in _cachedBuckets.Values)
            {
                foreach (LocalGrantBucket bucket in list)
                {
                    if (!bucket.Scopes.Contains(scope))
                    {
                        continue;
                    }

                    bucket.Recalled = true;
                    if (bucket.RemainingUnused > 0)
                    {
                        bucket.UnusedReturnedCount += bucket.RemainingUnused;
                        bucket.RemainingUnused = 0;
                        _pendingSettlementBuckets[bucket.GrantId] = bucket;
                        queuedAny = true;
                    }
                }
            }
        }

        if (queuedAny)
        {
            _settlementChannel.Writer.TryWrite(SettlementCommand.Wakeup());
        }

        NotifyWaiters();
    }

    private bool TryConsumeLocalCredit(string scopesKey, bool consumeRateToken, out LocalGrantBucket? selected)
    {
        DateTimeOffset now = _options.TimeProvider.GetUtcNow().ToUniversalTime();
        bool queuedSettlement = false;
        try
        {
            using (_cacheLock.EnterScope())
            {
                if (!_cachedBuckets.TryGetValue((scopesKey, consumeRateToken), out List<LocalGrantBucket>? buckets))
                {
                    selected = null;
                    return false;
                }

                for (int i = buckets.Count - 1; i >= 0; i--)
                {
                    LocalGrantBucket bucket = buckets[i];
                    BucketTakeResult take = TryTakeFromBucketLocked(bucket, now);
                    if (take == BucketTakeResult.Taken)
                    {
                        selected = bucket;
                        return true;
                    }

                    if (take is BucketTakeResult.Recalled or BucketTakeResult.RevisionMismatch or BucketTakeResult.Expired)
                    {
                        bucket.Recalled = true;
                        if (bucket.RemainingUnused > 0)
                        {
                            bucket.UnusedReturnedCount += bucket.RemainingUnused;
                            bucket.RemainingUnused = 0;
                            _pendingSettlementBuckets[bucket.GrantId] = bucket;
                            queuedSettlement = true;
                        }
                    }

                    if (bucket.IsFullySettled)
                    {
                        buckets.RemoveAt(i);
                    }
                }

                if (buckets.Count == 0)
                {
                    _cachedBuckets.Remove((scopesKey, consumeRateToken));
                }

                selected = null;
                return false;
            }
        }
        finally
        {
            if (queuedSettlement)
            {
                _settlementChannel.Writer.TryWrite(SettlementCommand.Wakeup());
            }
        }
    }

    private BucketTakeResult TryTakeFromBucketLocked(LocalGrantBucket bucket, DateTimeOffset now)
    {
        if (bucket.Recalled)
        {
            return BucketTakeResult.Recalled;
        }

        if (bucket.ExpiresAtUtc <= now)
        {
            return BucketTakeResult.Expired;
        }

        if (IsRevisionStale(bucket))
        {
            return BucketTakeResult.RevisionMismatch;
        }

        if (bucket.RemainingUnused <= 0)
        {
            return BucketTakeResult.Exhausted;
        }

        bucket.RemainingUnused--;
        bucket.InFlightCount++;
        return BucketTakeResult.Taken;
    }

    private LocalGrantBucket RegisterGrantBucket(
        string scopesKey,
        List<ResourceScopeKey> scopes,
        bool consumeRateToken,
        QuotaGrantReceipt receipt,
        bool reserveOneForCaller,
        out List<LocalGrantBucket> staleToRecall)
    {
        staleToRecall = [];
        LocalGrantBucket newBucket = new(
            receipt.GrantId,
            scopesKey,
            scopes,
            consumeRateToken,
            receipt.ExpiresAtUtc,
            receipt.EffectiveMinPolicyRevision,
            receipt.ScopeRevisions,
            receipt.GrantedCount,
            initialInFlight: reserveOneForCaller ? 1 : 0);

        using (_cacheLock.EnterScope())
        {
            if (receipt.ScopeRevisions is not null)
            {
                foreach ((ResourceScopeKey scope, PolicyRevision rev) in receipt.ScopeRevisions)
                {
                    if (!_knownRevisions.TryGetValue(scope, out long known) || rev.Value > known)
                    {
                        _knownRevisions[scope] = rev.Value;
                    }
                }
            }

            foreach (List<LocalGrantBucket> existingList in _cachedBuckets.Values)
            {
                for (int i = existingList.Count - 1; i >= 0; i--)
                {
                    LocalGrantBucket existing = existingList[i];
                    if (IsRevisionStale(existing))
                    {
                        existing.Recalled = true;
                        if (existing.RemainingUnused > 0)
                        {
                            existing.UnusedReturnedCount += existing.RemainingUnused;
                            existing.RemainingUnused = 0;
                            _pendingSettlementBuckets[existing.GrantId] = existing;
                            staleToRecall.Add(existing);
                        }

                        if (existing.IsFullySettled)
                        {
                            existingList.RemoveAt(i);
                        }
                    }
                }
            }

            if (IsRevisionStale(newBucket))
            {
                newBucket.Recalled = true;
                if (newBucket.RemainingUnused > 0)
                {
                    newBucket.UnusedReturnedCount += newBucket.RemainingUnused;
                    newBucket.RemainingUnused = 0;
                    _pendingSettlementBuckets[newBucket.GrantId] = newBucket;
                    staleToRecall.Add(newBucket);
                }
            }

            (string, bool) key = (scopesKey, consumeRateToken);
            if (!_cachedBuckets.TryGetValue(key, out List<LocalGrantBucket>? list))
            {
                list = [];
                _cachedBuckets[key] = list;
            }

            list.Add(newBucket);
        }

        return newBucket;
    }

    private bool IsRevisionStale(LocalGrantBucket bucket)
    {
        if (bucket.ScopeRevisions is null)
        {
            return false;
        }

        foreach ((ResourceScopeKey scope, PolicyRevision rev) in bucket.ScopeRevisions)
        {
            if (_knownRevisions.TryGetValue(scope, out long known) && rev.Value < known)
            {
                return true;
            }
        }

        return false;
    }

    private async ValueTask ReturnStaleUnusedAsync(List<LocalGrantBucket> staleToRecall, CancellationToken ct)
    {
        foreach (LocalGrantBucket bucket in staleToRecall)
        {
            await SettleBucketAsync(bucket, ct).ConfigureAwait(false);
        }
    }

    private HttpResourcePermit CreateHttpPermit(
        LocalGrantBucket bucket,
        ResourceScopeKey byteScope,
        List<ResourceScopeKey> scopes,
        long reservedBytes,
        ResourceWaitReason waitReason) =>
        new(
            Interlocked.Increment(ref _nextPermitId),
            bucket.EffectiveMinPolicyRevision,
            reservedBytes,
            waitReason,
            bucket,
            byteScope,
            scopes,
            this);

    private void CompleteHttpConcurrency(LocalGrantBucket bucket, bool synchronous)
    {
        using (_cacheLock.EnterScope())
        {
            if (bucket.InFlightCount > 0)
            {
                bucket.InFlightCount--;
            }

            bucket.CompletedCount++;
            _pendingSettlementBuckets[bucket.GrantId] = bucket;
        }

        if (synchronous)
        {
            _settlementChannel.Writer.TryWrite(SettlementCommand.Wakeup());
        }

        NotifyWaiters();
    }

    private async ValueTask CompleteHttpConcurrencyAsync(LocalGrantBucket bucket)
    {
        using (_cacheLock.EnterScope())
        {
            if (bucket.InFlightCount > 0)
            {
                bucket.InFlightCount--;
            }

            bucket.CompletedCount++;
            _pendingSettlementBuckets[bucket.GrantId] = bucket;
        }

        try
        {
            await SettleBucketAsync(bucket, CancellationToken.None).ConfigureAwait(false);
        }
        catch
        {
            // During authority partition, DisposeAsync must not throw; bucket remains in _pendingSettlementBuckets for retry.
            _settlementChannel.Writer.TryWrite(SettlementCommand.Wakeup());
        }
        finally
        {
            NotifyWaiters();
        }
    }

    private async ValueTask SettleBucketAsync(LocalGrantBucket bucket, CancellationToken ct)
    {
        int completed;
        int unused;
        using (_cacheLock.EnterScope())
        {
            completed = bucket.CompletedCount;
            unused = bucket.UnusedReturnedCount;
            if (completed <= bucket.LastAckedCompleted && unused <= bucket.LastAckedUnused)
            {
                _pendingSettlementBuckets.Remove(bucket.GrantId);
                TryCleanupSettledBucketLocked(bucket);
                return;
            }
        }

        await _authority.ReturnCreditsAsync(bucket.GrantId, _worker, completed, unused, ct)
            .ConfigureAwait(false);

        using (_cacheLock.EnterScope())
        {
            bucket.LastAckedCompleted = Math.Max(bucket.LastAckedCompleted, completed);
            bucket.LastAckedUnused = Math.Max(bucket.LastAckedUnused, unused);
            if (!bucket.HasPendingSettlement)
            {
                _pendingSettlementBuckets.Remove(bucket.GrantId);
            }

            TryCleanupSettledBucketLocked(bucket);
        }
    }

    private void TryCleanupSettledBucketLocked(LocalGrantBucket bucket)
    {
        if (!bucket.IsFullySettled)
        {
            return;
        }

        (string ScopesKey, bool ConsumeRateTokens) key = (bucket.ScopesKey, bucket.ConsumeRateTokens);
        if (_cachedBuckets.TryGetValue(key, out List<LocalGrantBucket>? list))
        {
            list.Remove(bucket);
            if (list.Count == 0)
            {
                _cachedBuckets.Remove(key);
                if (bucket.EvictWhenSettled)
                {
                    _acquireGates.TryRemove(key, out _);
                }
            }
        }
    }

    private bool TryReserveBytesCore(ResourceScopeKey primaryScope, IReadOnlyList<ResourceScopeKey> scopes, long bytes)
    {
        if (bytes == 0)
        {
            return true;
        }

        long maxWorkerBytes = _options.ConcurrencyOptions.Resource.MaxBufferedBytesPerWorker;
        using (_cacheLock.EnterScope())
        {
            if (maxWorkerBytes >= 0 && _workerBufferedBytes + bytes > maxWorkerBytes)
            {
                return false;
            }

            foreach (ResourceScopeKey scope in scopes)
            {
                if (_scopeMaxBufferedBytes.TryGetValue(scope, out long scopeMax))
                {
                    long current = _scopeBufferedBytes.GetValueOrDefault(scope);
                    if (current + bytes > scopeMax)
                    {
                        return false;
                    }
                }
            }

            _workerBufferedBytes += bytes;
            foreach (ResourceScopeKey scope in scopes)
            {
                if (_scopeMaxBufferedBytes.ContainsKey(scope) || scope == primaryScope)
                {
                    _scopeBufferedBytes[scope] = _scopeBufferedBytes.GetValueOrDefault(scope) + bytes;
                }
            }

            return true;
        }
    }

    private void ReleaseBytesCore(ResourceScopeKey primaryScope, IReadOnlyList<ResourceScopeKey> scopes, long bytes)
    {
        if (bytes <= 0)
        {
            return;
        }

        using (_cacheLock.EnterScope())
        {
            _workerBufferedBytes = Math.Max(0, _workerBufferedBytes - bytes);
            foreach (ResourceScopeKey scope in scopes)
            {
                if (_scopeBufferedBytes.TryGetValue(scope, out long current))
                {
                    long next = Math.Max(0, current - bytes);
                    if (next == 0)
                    {
                        _scopeBufferedBytes.Remove(scope);
                    }
                    else
                    {
                        _scopeBufferedBytes[scope] = next;
                    }
                }
            }
        }

        NotifyWaiters();
    }

    private long GetScopeBufferedBytes(ResourceScopeKey scope)
    {
        using (_cacheLock.EnterScope())
        {
            if (scope.Kind == ResourceScopeKind.Worker &&
                string.Equals(scope.ScopeId, _worker.WorkerId.Value, StringComparison.Ordinal))
            {
                return _workerBufferedBytes;
            }

            return _scopeBufferedBytes.GetValueOrDefault(scope);
        }
    }

    private async Task RunSettlementLoopAsync()
    {
        try
        {
            while (true)
            {
                while (_settlementChannel.Reader.TryRead(out SettlementCommand cmd))
                {
                    if (cmd.BarrierTcs is not null)
                    {
                        try
                        {
                            await DrainPendingSettlementsAsync(throwOnFailure: true, CancellationToken.None)
                                .ConfigureAwait(false);
                            cmd.BarrierTcs.TrySetResult();
                        }
                        catch (Exception ex)
                        {
                            cmd.BarrierTcs.TrySetException(ex);
                        }
                    }
                }

                bool hasRemainingFailures = await DrainPendingSettlementsAsync(throwOnFailure: false, CancellationToken.None)
                    .ConfigureAwait(false);

                if (_settlementChannel.Reader.Completion.IsCompleted)
                {
                    break;
                }

                if (hasRemainingFailures)
                {
                    using CancellationTokenSource delayCts = new();
                    Task<bool> waitTask = _settlementChannel.Reader.WaitToReadAsync(delayCts.Token).AsTask();
                    Task delayTask = Task.Delay(TimeSpan.FromMilliseconds(50));
                    Task finished = await Task.WhenAny(waitTask, delayTask).ConfigureAwait(false);
                    if (finished == delayTask)
                    {
                        delayCts.Cancel();
                        try
                        {
                            await waitTask.ConfigureAwait(false);
                        }
                        catch (OperationCanceledException)
                        {
                        }
                    }
                    else if (!await waitTask.ConfigureAwait(false))
                    {
                        break;
                    }
                }
                else
                {
                    if (!await _settlementChannel.Reader.WaitToReadAsync(CancellationToken.None).ConfigureAwait(false))
                    {
                        break;
                    }
                }
            }
        }
        catch (ChannelClosedException)
        {
        }
        catch (OperationCanceledException)
        {
        }
    }

    private async ValueTask<bool> DrainPendingSettlementsAsync(bool throwOnFailure, CancellationToken ct)
    {
        List<LocalGrantBucket> snapshot;
        using (_cacheLock.EnterScope())
        {
            if (_pendingSettlementBuckets.Count == 0)
            {
                return false;
            }

            snapshot = new List<LocalGrantBucket>(_pendingSettlementBuckets.Values);
        }

        Exception? firstFailure = null;
        bool settledAny = false;
        foreach (LocalGrantBucket bucket in snapshot)
        {
            try
            {
                await SettleBucketAsync(bucket, ct).ConfigureAwait(false);
                settledAny = true;
            }
            catch (Exception ex)
            {
                firstFailure ??= ex;
            }
        }

        if (settledAny)
        {
            NotifyWaiters();
        }

        if (throwOnFailure && firstFailure is not null)
        {
            System.Runtime.ExceptionServices.ExceptionDispatchInfo.Capture(firstFailure).Throw();
        }

        using (_cacheLock.EnterScope())
        {
            return _pendingSettlementBuckets.Count > 0;
        }
    }

    private async Task WaitForSignalAsync(TimeSpan timeout, CancellationToken ct)
    {
        TaskCompletionSource<bool> tcs = new(TaskCreationOptions.RunContinuationsAsynchronously);
        lock (_waiterLock)
        {
            _waiters.Add(tcs);
        }

        try
        {
            Task delay = Task.Delay(timeout, ct);
            await Task.WhenAny(tcs.Task, delay).ConfigureAwait(false);
            ct.ThrowIfCancellationRequested();
        }
        finally
        {
            lock (_waiterLock)
            {
                _waiters.Remove(tcs);
            }
        }
    }

    private void NotifyWaiters()
    {
        TaskCompletionSource<bool>[] snapshot;
        lock (_waiterLock)
        {
            if (_waiters.Count == 0)
            {
                return;
            }

            snapshot = _waiters.ToArray();
            _waiters.Clear();
        }

        foreach (TaskCompletionSource<bool> waiter in snapshot)
        {
            waiter.TrySetResult(true);
        }
    }

    private static List<ResourceScopeKey> BuildCanonicalHttpScopes(HttpAdmissionRequest request)
    {
        string tenantId = request.TenantId.Value;
        string solutionId = request.SolutionId.Value;
        string spiderId = request.SpiderId.Value;
        string runIdStr = request.RunId.Value.ToString(CultureInfo.InvariantCulture);

        List<ResourceScopeKey> scopes = new(12)
        {
            new ResourceScopeKey(ResourceScopeKind.Global, "global"),
            new ResourceScopeKey(ResourceScopeKind.Tenant, tenantId),
            new ResourceScopeKey(ResourceScopeKind.Solution, solutionId),
            new ResourceScopeKey(ResourceScopeKind.Solution, $"tenant:{tenantId}:{solutionId}"),
            new ResourceScopeKey(ResourceScopeKind.Spider, spiderId),
            new ResourceScopeKey(ResourceScopeKind.Spider, $"tenant:{tenantId}:{spiderId}"),
            new ResourceScopeKey(ResourceScopeKind.Run, runIdStr),
            new ResourceScopeKey(ResourceScopeKind.Run, $"tenant:{tenantId}:{runIdStr}"),
            new ResourceScopeKey(ResourceScopeKind.Source, request.Target.SourceId),
            new ResourceScopeKey(ResourceScopeKind.Worker, request.Worker.WorkerId.Value),
        };

        if (request.Target.AllowedOrigin is not null)
        {
            string host = request.Target.AllowedOrigin.Host;
            scopes.Add(new ResourceScopeKey(ResourceScopeKind.Domain, host));
            if (string.IsNullOrWhiteSpace(request.TargetIp) && IPAddress.TryParse(host, out _))
            {
                scopes.Add(new ResourceScopeKey(ResourceScopeKind.Ip, host));
            }
        }

        if (!string.IsNullOrWhiteSpace(request.TargetIp))
        {
            scopes.Add(new ResourceScopeKey(ResourceScopeKind.Ip, request.TargetIp.Trim()));
        }

        scopes.Sort(static (a, b) =>
        {
            int kindCmp = a.Kind.CompareTo(b.Kind);
            return kindCmp != 0 ? kindCmp : StringComparer.Ordinal.Compare(a.ScopeId, b.ScopeId);
        });

        for (int i = scopes.Count - 1; i > 0; i--)
        {
            if (scopes[i] == scopes[i - 1])
            {
                scopes.RemoveAt(i);
            }
        }

        return scopes;
    }

    private static string FormatScopesKey(IReadOnlyList<ResourceScopeKey> scopes) =>
        string.Join('|', scopes.Select(static s => $"{(int)s.Kind}:{s.ScopeId}"));

    /// <summary>
    /// Evicts cached local credit buckets, policy revision entries, and byte-budget entries for a terminal <paramref name="runId"/>
    /// so long-running workers do not leak Run-scoped metadata over thousands of Runs (<c>Q11</c>).
    /// Buckets with in-flight permits or unacknowledged settlements are recalled and retained until settled (<c>Q09</c>).
    /// </summary>
    public void EvictRunScope(RunId runId)
    {
        if (Volatile.Read(ref _disposed) != 0)
        {
            return;
        }

        string runIdStr = runId.Value.ToString(CultureInfo.InvariantCulture);
        ResourceScopeKey runScope = new(ResourceScopeKind.Run, runIdStr);
        string runToken = $"{(int)ResourceScopeKind.Run}:{runScope.ScopeId}";
        string runPrefix = $"{(int)ResourceScopeKind.Run}:tenant:";
        string runSuffix = $":{runIdStr}";
        List<(string ScopesKey, bool ConsumeRate)> removedGateKeys = [];
        bool queuedSettlement = false;

        using (_cacheLock.EnterScope())
        {
            foreach (ResourceScopeKey key in _knownRevisions.Keys.Where(k => IsMatchingRunScope(k, runIdStr)).ToArray())
            {
                _knownRevisions.Remove(key);
            }

            foreach (ResourceScopeKey key in _scopeMaxBufferedBytes.Keys.Where(k => IsMatchingRunScope(k, runIdStr)).ToArray())
            {
                _scopeMaxBufferedBytes.Remove(key);
            }

            foreach (ResourceScopeKey key in _scopeBufferedBytes.Keys.Where(k => IsMatchingRunScope(k, runIdStr)).ToArray())
            {
                _scopeBufferedBytes.Remove(key);
            }

            List<(string ScopesKey, bool ConsumeRate)> matchingKeys = [];
            foreach ((string ScopesKey, bool ConsumeRate) key in _cachedBuckets.Keys)
            {
                if (ScopesKeyContainsRunToken(key.ScopesKey, runToken, runPrefix, runSuffix))
                {
                    matchingKeys.Add(key);
                }
            }

            foreach ((string ScopesKey, bool ConsumeRate) key in matchingKeys)
            {
                if (!_cachedBuckets.TryGetValue(key, out List<LocalGrantBucket>? buckets))
                {
                    continue;
                }

                for (int i = buckets.Count - 1; i >= 0; i--)
                {
                    LocalGrantBucket bucket = buckets[i];
                    bucket.Recalled = true;
                    bucket.EvictWhenSettled = true;

                    if (bucket.RemainingUnused > 0)
                    {
                        bucket.UnusedReturnedCount += bucket.RemainingUnused;
                        bucket.RemainingUnused = 0;
                    }

                    if (bucket.HasPendingSettlement)
                    {
                        _pendingSettlementBuckets[bucket.GrantId] = bucket;
                        queuedSettlement = true;
                    }

                    if (bucket.IsFullySettled)
                    {
                        buckets.RemoveAt(i);
                    }
                }

                if (buckets.Count == 0)
                {
                    _cachedBuckets.Remove(key);
                    removedGateKeys.Add(key);
                }
            }
        }

        if (queuedSettlement)
        {
            _settlementChannel.Writer.TryWrite(SettlementCommand.Wakeup());
            NotifyWaiters();
        }

        foreach ((string ScopesKey, bool ConsumeRate) key in removedGateKeys)
        {
            _acquireGates.TryRemove(key, out _);
        }
    }

    private static bool IsMatchingRunScope(ResourceScopeKey key, string runIdStr) =>
        key.Kind == ResourceScopeKind.Run &&
        (string.Equals(key.ScopeId, runIdStr, StringComparison.Ordinal) ||
         (key.ScopeId.StartsWith("tenant:", StringComparison.Ordinal) &&
          key.ScopeId.EndsWith($":{runIdStr}", StringComparison.Ordinal)));

    private static bool ScopesKeyContainsRunToken(string scopesKey, string runToken, string runPrefix, string runSuffix)
    {
        if (string.Equals(scopesKey, runToken, StringComparison.Ordinal))
        {
            return true;
        }

        foreach (Range segment in scopesKey.AsSpan().Split('|'))
        {
            ReadOnlySpan<char> seg = scopesKey.AsSpan(segment);
            if (seg.SequenceEqual(runToken.AsSpan()) ||
                (seg.StartsWith(runPrefix.AsSpan(), StringComparison.Ordinal) &&
                 seg.EndsWith(runSuffix.AsSpan(), StringComparison.Ordinal)))
            {
                return true;
            }
        }

        return false;
    }

    private static ConcurrencyLimiter CreateStageLimiter(int permitLimit) =>
        new(new ConcurrencyLimiterOptions
        {
            PermitLimit = Math.Max(1, permitLimit),
            QueueLimit = 0,
            QueueProcessingOrder = QueueProcessingOrder.OldestFirst,
        });

    private enum BucketTakeResult
    {
        Taken = 0,
        Exhausted = 1,
        Recalled = 2,
        RevisionMismatch = 3,
        Expired = 4,
    }

    private readonly record struct SettlementCommand(TaskCompletionSource? BarrierTcs)
    {
        public static SettlementCommand Wakeup() => new((TaskCompletionSource?)null);

        public static SettlementCommand Barrier(TaskCompletionSource tcs) => new(tcs);
    }

    private sealed class LocalGrantBucket(
        string grantId,
        string scopesKey,
        List<ResourceScopeKey> scopes,
        bool consumeRateTokens,
        DateTimeOffset expiresAtUtc,
        PolicyRevision minPolicyRevision,
        IReadOnlyDictionary<ResourceScopeKey, PolicyRevision>? scopeRevisions,
        int grantedCount,
        int initialInFlight)
    {
        public string GrantId { get; } = grantId;
        public string ScopesKey { get; } = scopesKey;
        public List<ResourceScopeKey> Scopes { get; } = scopes;
        public bool ConsumeRateTokens { get; } = consumeRateTokens;
        public DateTimeOffset ExpiresAtUtc { get; } = expiresAtUtc;
        public PolicyRevision EffectiveMinPolicyRevision { get; } = minPolicyRevision;
        public IReadOnlyDictionary<ResourceScopeKey, PolicyRevision>? ScopeRevisions { get; } = scopeRevisions;
        public int GrantedCount { get; } = grantedCount;
        public int RemainingUnused { get; set; } = grantedCount - initialInFlight;
        public int InFlightCount { get; set; } = initialInFlight;
        public int CompletedCount { get; set; }
        public int UnusedReturnedCount { get; set; }
        public int LastAckedCompleted { get; set; }
        public int LastAckedUnused { get; set; }
        public bool Recalled { get; set; }
        public bool EvictWhenSettled { get; set; }
        public bool HasPendingSettlement =>
            CompletedCount > LastAckedCompleted || UnusedReturnedCount > LastAckedUnused;
        public bool IsFullySettled =>
            InFlightCount == 0 &&
            RemainingUnused == 0 &&
            !HasPendingSettlement &&
            (CompletedCount + UnusedReturnedCount) >= GrantedCount;
    }

    private sealed class HttpResourcePermit(
        long permitId,
        PolicyRevision policyRevision,
        long reservedBytes,
        ResourceWaitReason waitReason,
        LocalGrantBucket bucket,
        ResourceScopeKey byteScope,
        List<ResourceScopeKey> scopes,
        ClusterResourceGovernor owner) : IResourcePermitMetadata
    {
        private int _concurrencyReleased;
        private int _bytesReleased;

        public long PermitId { get; } = permitId;
        public PolicyRevision PolicyRevision { get; } = policyRevision;
        public ResourceStageKind Stage => ResourceStageKind.Http;
        public long ReservedBytes { get; } = reservedBytes;
        public ResourceWaitReason WaitReason { get; } = waitReason;

        public void ReleaseConcurrencyEarly()
        {
            if (Interlocked.Exchange(ref _concurrencyReleased, 1) == 0)
            {
                owner.CompleteHttpConcurrency(bucket, synchronous: true);
            }
        }

        public void Dispose()
        {
            if (Interlocked.Exchange(ref _concurrencyReleased, 1) == 0)
            {
                owner.CompleteHttpConcurrency(bucket, synchronous: true);
            }

            if (Interlocked.Exchange(ref _bytesReleased, 1) == 0)
            {
                owner.ReleaseBytesCore(byteScope, scopes, ReservedBytes);
            }
        }

        public async ValueTask DisposeAsync()
        {
            if (Interlocked.Exchange(ref _concurrencyReleased, 1) == 0)
            {
                await owner.CompleteHttpConcurrencyAsync(bucket).ConfigureAwait(false);
            }

            if (Interlocked.Exchange(ref _bytesReleased, 1) == 0)
            {
                owner.ReleaseBytesCore(byteScope, scopes, ReservedBytes);
            }
        }
    }

    private sealed class StagePermit(
        long permitId,
        PolicyRevision policyRevision,
        ResourceStageKind stage,
        long reservedBytes,
        RateLimitLease? lease,
        ResourceScopeKey scope,
        ClusterResourceGovernor owner) : IResourcePermitMetadata
    {
        private RateLimitLease? _lease = lease;
        private int _disposed;

        public long PermitId { get; } = permitId;
        public PolicyRevision PolicyRevision { get; } = policyRevision;
        public ResourceStageKind Stage { get; } = stage;
        public long ReservedBytes { get; } = reservedBytes;
        public ResourceWaitReason WaitReason => ResourceWaitReason.None;

        public void ReleaseConcurrencyEarly() => Interlocked.Exchange(ref _lease, null)?.Dispose();

        public void Dispose()
        {
            if (Interlocked.Exchange(ref _disposed, 1) == 0)
            {
                Interlocked.Exchange(ref _lease, null)?.Dispose();
                owner.ReleaseBytesCore(scope, [scope], ReservedBytes);
                owner.NotifyWaiters();
            }
        }

        public ValueTask DisposeAsync()
        {
            Dispose();
            return ValueTask.CompletedTask;
        }
    }
}
