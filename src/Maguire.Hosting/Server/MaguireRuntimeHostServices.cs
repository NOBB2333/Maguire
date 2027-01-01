using System.Collections.Concurrent;
using System.Diagnostics;
using System.Threading.Channels;
using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Lifecycle;
using Maguire.Abstractions.Models;
using Maguire.Abstractions.Observability;
using Maguire.Abstractions.Ports;
using Maguire.Delivery;
using Maguire.Frontier;
using Maguire.Hosting.Plugins.Registry;
using Maguire.Runtime.Execution;
using Maguire.Runtime.Session;
using Maguire.Scheduling;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

namespace Maguire.Hosting.Server;

/// <summary>
/// Thread-safe in-process notification hub waking <c>/invoke</c> synchronous waiters
/// and SSE streams as soon as task commits or run transitions complete.
/// </summary>
public sealed class RunCompletionNotifier
{
    private const int MaxObservedTerminalHistory = 4096;

    private readonly Lock _gate = new();
    private readonly Dictionary<long, List<TaskCompletionSource>> _waiters = new();
    private readonly HashSet<long> _observedTerminalRuns = [];
    private readonly Queue<long> _observedTerminalOrder = new();
    private TaskCompletionSource<bool> _workAvailableSignal = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private long _workGeneration;
    private long _controlGeneration;

    /// <summary>
    /// Gets the monotonically increasing generation counter incremented on every <see cref="NotifyWorkAvailable"/> or run update signal.
    /// </summary>
    public long WorkGeneration => Volatile.Read(ref _workGeneration);

    /// <summary>
    /// Gets the monotonically increasing generation counter incremented strictly on control changes (plugin install/lifecycle, drain, rebalance).
    /// </summary>
    public long ControlGeneration => Volatile.Read(ref _controlGeneration);

    /// <summary>
    /// Atomically claims the right to emit terminal <c>ExecutionStage.Run</c> telemetry for <paramref name="runId"/> once per host process.
    /// </summary>
    public bool TryClaimTerminalObservation(RunId runId)
    {
        using (_gate.EnterScope())
        {
            if (!_observedTerminalRuns.Add(runId.Value))
            {
                return false;
            }

            _observedTerminalOrder.Enqueue(runId.Value);
            while (_observedTerminalOrder.Count > MaxObservedTerminalHistory)
            {
                long oldest = _observedTerminalOrder.Dequeue();
                _observedTerminalRuns.Remove(oldest);
            }

            return true;
        }
    }

    /// <summary>
    /// Signals all idle worker and coordinator waiters that control state (plugins, worker drain, rebalance) changed.
    /// </summary>
    public void NotifyWorkAvailable()
    {
        TaskCompletionSource<bool> toRelease;
        using (_gate.EnterScope())
        {
            _workGeneration++;
            _controlGeneration++;
            toRelease = _workAvailableSignal;
            _workAvailableSignal = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        }

        toRelease.TrySetResult(true);
    }

    /// <summary>
    /// Signals worker and coordinator waiters that task work became available without resetting control-plane sync timers.
    /// </summary>
    public void NotifyTaskWorkAvailable()
    {
        TaskCompletionSource<bool> toRelease;
        using (_gate.EnterScope())
        {
            _workGeneration++;
            toRelease = _workAvailableSignal;
            _workAvailableSignal = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        }

        toRelease.TrySetResult(true);
    }

    /// <summary>
    /// Waits up to <paramref name="timeout"/> for any <see cref="NotifyWorkAvailable"/> signal.
    /// Returns <see langword="true"/> when woken by a signal, or <see langword="false"/> on timeout.
    /// </summary>
    public async Task<bool> WaitForWorkAvailableAsync(TimeSpan timeout, CancellationToken ct)
    {
        Task waitTask;
        using (_gate.EnterScope())
        {
            waitTask = _workAvailableSignal.Task;
        }

        try
        {
            await waitTask.WaitAsync(timeout, ct).ConfigureAwait(false);
            return true;
        }
        catch (TimeoutException)
        {
            return false;
        }
    }

    /// <summary>
    /// Waits up to <paramref name="timeout"/> for a work-available signal newer than <paramref name="observedGeneration"/>.
    /// Returns <see langword="true"/> immediately if a signal already arrived since <paramref name="observedGeneration"/>,
    /// or when woken before <paramref name="timeout"/>; returns <see langword="false"/> on timeout.
    /// </summary>
    public async Task<bool> WaitForWorkAvailableSinceAsync(long observedGeneration, TimeSpan timeout, CancellationToken ct)
    {
        Task waitTask;
        using (_gate.EnterScope())
        {
            if (_workGeneration != observedGeneration)
            {
                return true;
            }

            waitTask = _workAvailableSignal.Task;
        }

        try
        {
            await waitTask.WaitAsync(timeout, ct).ConfigureAwait(false);
            return true;
        }
        catch (TimeoutException)
        {
            return false;
        }
    }

    /// <summary>
    /// Wakes all waiters currently awaiting updates on <paramref name="runId"/> and signals global work availability.
    /// </summary>
    public void NotifyRunUpdated(RunId runId)
    {
        List<TaskCompletionSource>? toRelease = null;
        TaskCompletionSource<bool> workToRelease;
        using (_gate.EnterScope())
        {
            if (_waiters.Remove(runId.Value, out List<TaskCompletionSource>? list))
            {
                toRelease = list;
            }

            _workGeneration++;
            workToRelease = _workAvailableSignal;
            _workAvailableSignal = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        }

        if (toRelease is not null)
        {
            foreach (TaskCompletionSource tcs in toRelease)
            {
                tcs.TrySetResult();
            }
        }

        workToRelease.TrySetResult(true);
    }

    /// <summary>
    /// Waits up to <paramref name="timeout"/> for an update signal on <paramref name="runId"/>.
    /// </summary>
    public async ValueTask<bool> WaitForUpdateAsync(RunId runId, TimeSpan timeout, CancellationToken ct)
    {
        TaskCompletionSource tcs = new(TaskCreationOptions.RunContinuationsAsynchronously);
        using (_gate.EnterScope())
        {
            if (!_waiters.TryGetValue(runId.Value, out List<TaskCompletionSource>? list))
            {
                list = [];
                _waiters[runId.Value] = list;
            }

            list.Add(tcs);
        }

        try
        {
            await tcs.Task.WaitAsync(timeout, ct).ConfigureAwait(false);
            return true;
        }
        catch (TimeoutException)
        {
            return false;
        }
        finally
        {
            using (_gate.EnterScope())
            {
                if (_waiters.TryGetValue(runId.Value, out List<TaskCompletionSource>? list))
                {
                    list.Remove(tcs);
                    if (list.Count == 0)
                    {
                        _waiters.Remove(runId.Value);
                    }
                }
            }
        }
    }
}

/// <summary>
/// Continuous bounded worker pool hosted service reconciling plugins on startup,
/// claiming tasks across partitions, committing outcomes atomically, renewing leases,
/// sending cluster heartbeats, and finalizing sealed finite Runs.
/// </summary>
public sealed class MaguireWorkerHostedService : BackgroundService
{
    private static readonly TimeSpan PluginSyncInterval = TimeSpan.FromSeconds(5);
    private static readonly TimeSpan WorkerStateCheckInterval = TimeSpan.FromSeconds(3);
    private static readonly TimeSpan MaxInFlightEmptyClaimDelay = TimeSpan.FromMilliseconds(500);

    internal static TimeSpan ComputeNextBackoffDelay(TimeSpan current, TimeSpan max)
    {
        if (current >= max)
        {
            return max;
        }

        long doubledTicks = current.Ticks <= max.Ticks / 2 ? current.Ticks * 2 : max.Ticks;
        return TimeSpan.FromTicks(Math.Min(doubledTicks, max.Ticks));
    }

    /// <summary>
    /// Generation-based coalescing signal replacing accumulating SemaphoreSlim permits so empty-claim loops
    /// back off cleanly while still waking instantaneously on task completion without lost wakeups.
    /// </summary>
    private sealed class CoalescingWakeSignal
    {
        private readonly Lock _gate = new();
        private TaskCompletionSource<bool> _tcs = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private long _generation;

        public long Generation => Volatile.Read(ref _generation);

        public void Signal()
        {
            TaskCompletionSource<bool> toRelease;
            using (_gate.EnterScope())
            {
                _generation++;
                toRelease = _tcs;
                _tcs = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
            }

            toRelease.TrySetResult(true);
        }

        public async Task<bool> WaitSinceAsync(long observedGen, TimeSpan timeout, CancellationToken ct)
        {
            Task waitTask;
            using (_gate.EnterScope())
            {
                if (_generation != observedGen)
                {
                    return true;
                }

                waitTask = _tcs.Task;
            }

            try
            {
                await waitTask.WaitAsync(timeout, ct).ConfigureAwait(false);
                return true;
            }
            catch (TimeoutException)
            {
                return false;
            }
        }
    }

    private readonly IFrontierStore _frontierStore;
    private readonly IRunStore _runStore;
    private readonly IOpenControlStore _openControlStore;
    private readonly ExecutionEngine _executionEngine;
    private readonly AuthoritativePluginRegistry _pluginRegistry;
    private readonly IClusterCoordinator _clusterCoordinator;
    private readonly RunCompletionNotifier _notifier;
    private readonly MaguireServerOptions _options;
    private readonly WorkerIdentity _workerIdentity;
    private readonly ILogger<MaguireWorkerHostedService> _logger;
    private readonly IExecutionObserver? _observer;
    private readonly ISessionManager? _sessionManager;
    private readonly IResourceGovernor? _resourceGovernor;
    private readonly IBrowserSessionTracker? _browserSessionTracker;
    private readonly IBrowserRuntimeMetricsSource? _browserRuntimeMetrics;
    private readonly IActiveDownloadTracker? _activeDownloadTracker;
    private readonly IProcessResourceMetricsSource? _processMetrics;
    private readonly ILocalVolumeMetricsSource? _volumeMetrics;
    private readonly IHostHardwareMetricsSource? _hardwareMetrics;
    private readonly Lock _activityLock = new();
    private readonly Dictionary<ActivityBucketKey, ActivityBucketState> _activityBuckets = new();
    private SpiderVersionId[] _cachedAvailableVersions = Array.Empty<SpiderVersionId>();
    private int _cachedPluginRevision = -1;
    private long _sharedTelemetrySeq;
    private int _evictionScanCursor;

    private readonly record struct ActivityBucketKey(
        long RunId,
        string TenantId,
        string SpiderId,
        string SpiderVersion,
        string Stage);

    private sealed class ActivityBucketState
    {
        public int LeasedPending;
        public int Executing;
        private long _lastActivityTicks = DateTimeOffset.UtcNow.UtcTicks;

        public DateTimeOffset LastActivityAtUtc
        {
            get => new(Volatile.Read(ref _lastActivityTicks), TimeSpan.Zero);
            set => Volatile.Write(ref _lastActivityTicks, value.UtcTicks);
        }
    }

    private readonly record struct ActiveAttemptKey(GlobalTaskId TaskId, AttemptEpoch AttemptEpoch);

    internal sealed class PartitionEpochSlot(PartitionOwnership ownership, CancellationTokenSource epochCts)
    {
        public PartitionOwnership Ownership { get; } = ownership;
        public CancellationTokenSource EpochCts { get; } = epochCts;
    }

    private sealed class ActiveLeaseState(
        PartitionId partitionId,
        OwnerEpoch partitionEpoch,
        DateTimeOffset leaseUntilUtc,
        CancellationTokenSource cts)
    {
        private long _leaseUntilTicks = leaseUntilUtc.UtcTicks;

        public PartitionId PartitionId { get; } = partitionId;
        public OwnerEpoch PartitionEpoch { get; } = partitionEpoch;
        public CancellationTokenSource Cts { get; } = cts;

        public DateTimeOffset LeaseUntilUtc
        {
            get => new(Volatile.Read(ref _leaseUntilTicks), TimeSpan.Zero);
            set => Volatile.Write(ref _leaseUntilTicks, value.UtcTicks);
        }
    }

    private readonly record struct QueuedWorkItem(
        LeasedTask Task,
        PartitionId Partition,
        OwnerEpoch? PartitionEpoch,
        CancellationTokenSource AttemptCts);

    /// <summary>
    /// Initializes a new <see cref="MaguireWorkerHostedService"/>.
    /// </summary>
    public MaguireWorkerHostedService(
        IFrontierStore frontierStore,
        IRunStore runStore,
        IOpenControlStore openControlStore,
        ExecutionEngine executionEngine,
        AuthoritativePluginRegistry pluginRegistry,
        IClusterCoordinator clusterCoordinator,
        RunCompletionNotifier notifier,
        MaguireServerOptions options,
        ILogger<MaguireWorkerHostedService> logger,
        IExecutionObserver? observer = null,
        ISessionManager? sessionManager = null,
        IResourceGovernor? resourceGovernor = null,
        IBrowserSessionTracker? browserSessionTracker = null,
        IActiveDownloadTracker? activeDownloadTracker = null,
        IProcessResourceMetricsSource? processMetrics = null,
        ILocalVolumeMetricsSource? volumeMetrics = null,
        IHostHardwareMetricsSource? hardwareMetrics = null,
        IBrowserRuntimeMetricsSource? browserRuntimeMetrics = null)
    {
        ArgumentNullException.ThrowIfNull(frontierStore);
        ArgumentNullException.ThrowIfNull(runStore);
        ArgumentNullException.ThrowIfNull(openControlStore);
        ArgumentNullException.ThrowIfNull(executionEngine);
        ArgumentNullException.ThrowIfNull(pluginRegistry);
        ArgumentNullException.ThrowIfNull(clusterCoordinator);
        ArgumentNullException.ThrowIfNull(notifier);
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(logger);

        _frontierStore = frontierStore;
        _runStore = runStore;
        _openControlStore = openControlStore;
        _executionEngine = executionEngine;
        _pluginRegistry = pluginRegistry;
        _clusterCoordinator = clusterCoordinator;
        _notifier = notifier;
        _options = options;
        _logger = logger;
        _observer = observer;
        _sessionManager = sessionManager;
        _resourceGovernor = resourceGovernor;
        _browserSessionTracker = browserSessionTracker;
        _browserRuntimeMetrics = browserRuntimeMetrics;
        _activeDownloadTracker = activeDownloadTracker;
        _processMetrics = processMetrics;
        _volumeMetrics = volumeMetrics;
        _hardwareMetrics = hardwareMetrics;
        _workerIdentity = new WorkerIdentity(new WorkerId(options.WorkerId), options.WorkerIncarnation);
    }

    /// <inheritdoc />
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        await _pluginRegistry.ReconcileOnStartupAsync(stoppingToken).ConfigureAwait(false);
        SpiderVersionId[] initialVersions = _pluginRegistry.Loader.ListExecutableLoaded().Select(static r => r.VersionId).ToArray();
        await _clusterCoordinator.RegisterWorkerAsync(_workerIdentity, initialVersions, stoppingToken, _options.WorkerZone).ConfigureAwait(false);

        int localCapacity = Math.Max(_options.WorkerConcurrency * 2, _options.ClaimBatchSize);
        Channel<QueuedWorkItem> workChannel = Channel.CreateBounded<QueuedWorkItem>(new BoundedChannelOptions(localCapacity)
        {
            SingleReader = false,
            SingleWriter = true,
            AllowSynchronousContinuations = false,
            FullMode = BoundedChannelFullMode.Wait,
        });

        HierarchicalDrrScheduler<QueuedWorkItem> drrScheduler = new();
        ConcurrentDictionary<ActiveAttemptKey, ActiveLeaseState> activeLeases = new();
        ConcurrentDictionary<int, PartitionEpochSlot> ownedPartitions = new();
        ConcurrentDictionary<long, byte> activeObservedRuns = new();
        CoalescingWakeSignal slotReleasedSignal = new();
        int inflightOrQueued = 0;

        Task[] workerSlots = new Task[_options.WorkerConcurrency];
        for (int i = 0; i < workerSlots.Length; i++)
        {
            workerSlots[i] = RunWorkerSlotAsync(
                workChannel.Reader,
                activeLeases,
                () =>
                {
                    Interlocked.Decrement(ref inflightOrQueued);
                    slotReleasedSignal.Signal();
                },
                stoppingToken);
        }

        Task maintenanceTask = RunMaintenanceLoopAsync(activeLeases, ownedPartitions, activeObservedRuns, stoppingToken);
        Task telemetryTask = RunTelemetryLoopAsync(stoppingToken);

        try
        {
            int partitionCount = Math.Max(1, _options.PartitionCount);
            int nextPartition = ComputeInitialPartitionOffset(_workerIdentity.WorkerId.Value, partitionCount);
            long lastPluginSyncTicks = Stopwatch.GetTimestamp();
            long lastWorkerCheckTicks = lastPluginSyncTicks;
            long lastPartitionSyncTicks = 0;
            long lastSeenWorkGen = _notifier.WorkGeneration;
            long lastSeenControlGen = _notifier.ControlGeneration;
            HashSet<int> assignedToMePartitions = [];
            HashSet<int> ownedByOtherActivePartitions = [];
            TimeSpan partitionSyncInterval = TimeSpan.FromSeconds(5);
            bool isDrainingOrOffline = false;
            bool drainCompleted = false;
            TimeSpan minIdlePoll = _options.IdlePollInterval > TimeSpan.Zero
                ? _options.IdlePollInterval
                : TimeSpan.FromMilliseconds(15);
            TimeSpan maxIdlePoll = _options.MaxIdlePollInterval >= minIdlePoll
                ? _options.MaxIdlePollInterval
                : minIdlePoll;
            TimeSpan maxInFlightPoll = MaxInFlightEmptyClaimDelay >= minIdlePoll
                ? (MaxInFlightEmptyClaimDelay <= maxIdlePoll ? MaxInFlightEmptyClaimDelay : maxIdlePoll)
                : minIdlePoll;
            TimeSpan currentIdleDelay = minIdlePoll;
            TimeSpan currentInFlightDelay = minIdlePoll;
            _cachedAvailableVersions = _pluginRegistry.Loader.ListExecutableLoaded().Select(static r => r.VersionId).ToArray();

            while (!stoppingToken.IsCancellationRequested)
            {
                if (maintenanceTask.IsCompleted && !stoppingToken.IsCancellationRequested)
                {
                    _logger.LogError(
                        maintenanceTask.Exception,
                        "Worker maintenance loop terminated unexpectedly for {WorkerId}; failing closed and cancelling active leases.",
                        _workerIdentity.WorkerId.Value);
                    CancelAllActiveLeases(activeLeases);
                    ClearAndCancelOwnedPartitions(ownedPartitions);
                    break;
                }

                long observedWorkGen = _notifier.WorkGeneration;
                long observedControlGen = _notifier.ControlGeneration;
                long observedSlotGen = slotReleasedSignal.Generation;
                if (observedWorkGen != lastSeenWorkGen)
                {
                    lastSeenWorkGen = observedWorkGen;
                }

                if (observedControlGen != lastSeenControlGen)
                {
                    lastSeenControlGen = observedControlGen;
                    // Immediately re-check worker drain state & plugin registry only on control changes
                    // (plugin install/activate/unload, drain, rebalance) so normal task completions never spam control queries.
                    lastWorkerCheckTicks = 0;
                    lastPluginSyncTicks = 0;
                }

                if (lastWorkerCheckTicks == 0 || Stopwatch.GetElapsedTime(lastWorkerCheckTicks) >= WorkerStateCheckInterval)
                {
                    lastWorkerCheckTicks = Stopwatch.GetTimestamp();
                    WorkerNodeRecord? workerRecord = await _openControlStore
                        .GetWorkerAsync(_workerIdentity.WorkerId, stoppingToken)
                        .ConfigureAwait(false);
                    isDrainingOrOffline = workerRecord is not null &&
                        workerRecord.Incarnation == _workerIdentity.Incarnation &&
                        workerRecord.State is WorkerState.Draining or WorkerState.Offline or WorkerState.Expired;
                    if (!isDrainingOrOffline)
                    {
                        drainCompleted = false;
                    }
                }

                if (isDrainingOrOffline)
                {
                    if (!drainCompleted && Volatile.Read(ref inflightOrQueued) == 0 && drrScheduler.Count == 0)
                    {
                        _ = await _openControlStore
                            .CompleteWorkerDrainAsync(_workerIdentity.WorkerId, _workerIdentity.Incarnation, stoppingToken)
                            .ConfigureAwait(false);
                        ClearAndCancelOwnedPartitions(ownedPartitions);
                        drainCompleted = true;
                    }

                    if (!drainCompleted && Volatile.Read(ref inflightOrQueued) > 0)
                    {
                        currentIdleDelay = minIdlePoll;
                        bool slotWoken = await slotReleasedSignal
                            .WaitSinceAsync(observedSlotGen, currentInFlightDelay, stoppingToken)
                            .ConfigureAwait(false);
                        currentInFlightDelay = slotWoken
                            ? minIdlePoll
                            : ComputeNextBackoffDelay(currentInFlightDelay, maxInFlightPoll);
                    }
                    else
                    {
                        bool wokenWhileDrained = await _notifier
                            .WaitForWorkAvailableSinceAsync(observedWorkGen, currentIdleDelay, stoppingToken)
                            .ConfigureAwait(false);
                        currentIdleDelay = wokenWhileDrained
                            ? minIdlePoll
                            : ComputeNextBackoffDelay(currentIdleDelay, maxIdlePoll);
                    }

                    continue;
                }

                if (lastPluginSyncTicks == 0 || Stopwatch.GetElapsedTime(lastPluginSyncTicks) >= PluginSyncInterval)
                {
                    lastPluginSyncTicks = Stopwatch.GetTimestamp();
                    await SyncPluginsIfChangedAsync(stoppingToken).ConfigureAwait(false);
                }

                // Auto-discover authoritative cluster partition topology so remote workers inherit the Coordinator's
                // partition count (even when --partitions is omitted) and immediately react to HRW rebalances.
                if (lastPartitionSyncTicks == 0 || Stopwatch.GetElapsedTime(lastPartitionSyncTicks) >= partitionSyncInterval)
                {
                    lastPartitionSyncTicks = Stopwatch.GetTimestamp();
                    try
                    {
                        IReadOnlyList<PartitionOwnership> clusterParts = await _clusterCoordinator
                            .GetPartitionsAsync(stoppingToken)
                            .ConfigureAwait(false);
                        if (clusterParts.Count > 0)
                        {
                            DateTimeOffset syncNow = DateTimeOffset.UtcNow;
                            int discoveredCount = Math.Max(1, _options.PartitionCount);
                            assignedToMePartitions.Clear();
                            ownedByOtherActivePartitions.Clear();

                            foreach (PartitionOwnership po in clusterParts)
                            {
                                int pidVal = po.PartitionId.Value;
                                if (pidVal + 1 > discoveredCount)
                                {
                                    discoveredCount = pidVal + 1;
                                }

                                bool isMine = po.OwnerWorkerId == _workerIdentity.WorkerId;
                                bool isActiveLease = po.Phase == RebalancePhase.Active && po.LeaseExpiresAtUtc > syncNow;

                                if (isMine && isActiveLease)
                                {
                                    assignedToMePartitions.Add(pidVal);
                                    if (ownedPartitions.TryGetValue(pidVal, out PartitionEpochSlot? localSlot) &&
                                        po.OwnerEpoch.Value > localSlot.Ownership.OwnerEpoch.Value)
                                    {
                                        // Coordinator bumped our epoch during rebalance; install the authoritative slot immediately.
                                        PartitionEpochSlot refreshedSlot = new(po, new CancellationTokenSource());
                                        if (ownedPartitions.TryUpdate(pidVal, refreshedSlot, localSlot))
                                        {
                                            CancelPartitionLeases(activeLeases, po.PartitionId, localSlot.Ownership.OwnerEpoch, "Partition epoch advanced by coordinator rebalance.");
                                            try { localSlot.EpochCts.Cancel(); } catch (ObjectDisposedException) { }
                                            localSlot.EpochCts.Dispose();
                                        }
                                        else
                                        {
                                            refreshedSlot.EpochCts.Dispose();
                                        }
                                    }
                                }
                                else if (!isMine && isActiveLease)
                                {
                                    ownedByOtherActivePartitions.Add(pidVal);
                                    if (ownedPartitions.TryGetValue(pidVal, out PartitionEpochSlot? staleSlot) &&
                                        TryEvictStalePartitionSlot(ownedPartitions, pidVal, staleSlot.Ownership.OwnerEpoch, out _))
                                    {
                                        CancelPartitionLeases(activeLeases, po.PartitionId, staleSlot.Ownership.OwnerEpoch, "Partition ownership rebalanced to another worker.");
                                    }
                                }
                            }

                            if (discoveredCount != partitionCount)
                            {
                                partitionCount = discoveredCount;
                                nextPartition = ComputeInitialPartitionOffset(_workerIdentity.WorkerId.Value, partitionCount);
                            }
                        }
                    }
                    catch (NotSupportedException)
                    {
                    }
                    catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
                    {
                        throw;
                    }
                    catch (Exception ex)
                    {
                        _logger.LogDebug(ex, "Partition topology sync skipped for worker {WorkerId}.", _workerIdentity.WorkerId.Value);
                    }
                }

                bool claimedAny = false;
                bool acquiredNewPartitionThisTick = false;
                int availableSlots = localCapacity - Volatile.Read(ref inflightOrQueued);
                SpiderVersionId[] availableVersions = Volatile.Read(ref _cachedAvailableVersions);

                if (availableSlots > 0 && availableVersions.Length > 0)
                {
                    for (int p = 0; p < partitionCount && availableSlots > 0; p++)
                    {
                        int partitionId = (nextPartition + p) % partitionCount;
                        if (ownedByOtherActivePartitions.Contains(partitionId))
                        {
                            continue;
                        }

                        PartitionId pid = new(partitionId);
                        bool currentlyOwned = ownedPartitions.ContainsKey(partitionId);
                        bool assignedToMe = assignedToMePartitions.Contains(partitionId);

                        PartitionEpochSlot? slot = await EnsurePartitionOwnershipAsync(
                            pid,
                            ownedPartitions,
                            activeLeases,
                            allowAcquire: currentlyOwned || assignedToMe || !acquiredNewPartitionThisTick,
                            stoppingToken).ConfigureAwait(false);

                        if (slot is null)
                        {
                            continue;
                        }

                        PartitionOwnership ownership = slot.Ownership;
                        if (!currentlyOwned)
                        {
                            acquiredNewPartitionThisTick = true;
                        }

                        int batchSize = Math.Min(_options.ClaimBatchSize, availableSlots);
                        TaskClaimRequest claimReq = new(
                            pid,
                            _workerIdentity,
                            batchSize,
                            AvailablePluginVersions: availableVersions);

                        IReadOnlyList<LeasedTask> claimed;
                        if (_frontierStore is IPartitionFencedFrontierStore fencedStore)
                        {
                            claimed = await fencedStore.ClaimFencedAsync(
                                claimReq,
                                _workerIdentity.WorkerId,
                                ownership.OwnerEpoch,
                                _options.LeaseDuration,
                                stoppingToken).ConfigureAwait(false);
                        }
                        else
                        {
                            claimed = await _frontierStore.ClaimAsync(
                                claimReq,
                                _options.LeaseDuration,
                                stoppingToken).ConfigureAwait(false);
                        }

                        if (claimed.Count > 0)
                        {
                            claimedAny = true;
                            availableSlots -= claimed.Count;
                            OwnerEpoch? fencedEpoch = _frontierStore is IPartitionFencedFrontierStore
                                ? ownership.OwnerEpoch
                                : null;

                            foreach (LeasedTask task in claimed)
                            {
                                if (task.RunId.HasValue)
                                {
                                    activeObservedRuns.TryAdd(task.RunId.Value.Value, 0);
                                }

                                CancellationTokenSource attemptCts = CancellationTokenSource.CreateLinkedTokenSource(
                                    stoppingToken,
                                    slot.EpochCts.Token);
                                DateTimeOffset leaseUntil = task.LeaseExpiresAtUtc != default
                                    ? task.LeaseExpiresAtUtc.ToUniversalTime()
                                    : DateTimeOffset.UtcNow.Add(_options.LeaseDuration);
                                activeLeases[new ActiveAttemptKey(task.TaskId, task.AttemptEpoch)] = new ActiveLeaseState(
                                    pid,
                                    ownership.OwnerEpoch,
                                    leaseUntil,
                                    attemptCts);

                                QueuedWorkItem queued = new(task, pid, fencedEpoch, attemptCts);
                                RecordTaskLeasedPending(task);
                                DrrScheduleEntry<QueuedWorkItem> entry = new(
                                    task.Spec.TenantId,
                                    task.Spec.SolutionId,
                                    task.Spec.SpiderId,
                                    task.RunId ?? new RunId(1),
                                    ClassifyDrrTaskClass(task.Spec),
                                    string.IsNullOrWhiteSpace(task.Spec.SourceId) ? "default" : task.Spec.SourceId,
                                    EstimatedCost: 100,
                                    MapPriorityBucket(task.Spec.Priority),
                                    queued);
                                drrScheduler.Enqueue(in entry);
                            }
                        }
                    }

                    nextPartition = (nextPartition + 1) % partitionCount;
                }

                while (drrScheduler.TryDequeue(isSourceEligible: null, out DrrScheduleEntry<QueuedWorkItem> nextItem))
                {
                    Interlocked.Increment(ref inflightOrQueued);
                    await workChannel.Writer.WriteAsync(nextItem.Item, stoppingToken).ConfigureAwait(false);
                }

                if (claimedAny)
                {
                    currentIdleDelay = minIdlePoll;
                    currentInFlightDelay = minIdlePoll;
                }
                else if (Volatile.Read(ref inflightOrQueued) == 0)
                {
                    currentInFlightDelay = minIdlePoll;
                    bool woken = await _notifier
                        .WaitForWorkAvailableSinceAsync(observedWorkGen, currentIdleDelay, stoppingToken)
                        .ConfigureAwait(false);
                    currentIdleDelay = woken
                        ? minIdlePoll
                        : ComputeNextBackoffDelay(currentIdleDelay, maxIdlePoll);
                }
                else
                {
                    currentIdleDelay = minIdlePoll;
                    bool woken = slotReleasedSignal.Generation != observedSlotGen || _notifier.WorkGeneration != observedWorkGen;
                    if (!woken)
                    {
                        // Race both slot completion and new work notification while capping backoff at 200ms
                        // so in-flight runs stop hammering ClaimFencedAsync every 15ms across all shards.
                        using CancellationTokenSource waitCts = CancellationTokenSource.CreateLinkedTokenSource(stoppingToken);
                        Task<bool> workTask = _notifier.WaitForWorkAvailableSinceAsync(observedWorkGen, currentInFlightDelay, waitCts.Token);
                        Task<bool> slotTask = slotReleasedSignal.WaitSinceAsync(observedSlotGen, currentInFlightDelay, waitCts.Token);
                        Task<bool> first = await Task.WhenAny(workTask, slotTask).ConfigureAwait(false);
                        woken = await first.ConfigureAwait(false);
                        waitCts.Cancel();
                        try
                        {
                            await Task.WhenAll(workTask, slotTask).ConfigureAwait(false);
                        }
                        catch (OperationCanceledException) when (!stoppingToken.IsCancellationRequested)
                        {
                        }
                    }

                    currentInFlightDelay = woken
                        ? minIdlePoll
                        : ComputeNextBackoffDelay(currentInFlightDelay, maxInFlightPoll);
                }
            }
        }
        catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
        {
        }
        finally
        {
            workChannel.Writer.TryComplete();
            try
            {
                await Task.WhenAll(workerSlots).ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
            }

            try
            {
                await maintenanceTask.ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
            }

            try
            {
                await telemetryTask.ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
            }

            _activityBuckets.Clear();
            ClearAndCancelOwnedPartitions(ownedPartitions, disposeCts: true);
        }
    }

    private async ValueTask SyncPluginsIfChangedAsync(CancellationToken ct)
    {
        bool changed = await _pluginRegistry.ReconcileIfChangedAsync(ct).ConfigureAwait(false);
        if (!changed && Volatile.Read(ref _cachedPluginRevision) >= 0)
        {
            return;
        }

        SpiderVersionId[] loadedVersions = _pluginRegistry.Loader.ListExecutableLoaded().Select(static r => r.VersionId).ToArray();
        Volatile.Write(ref _cachedAvailableVersions, loadedVersions);
        Interlocked.Increment(ref _cachedPluginRevision);
        if (changed)
        {
            await _clusterCoordinator.RegisterWorkerAsync(_workerIdentity, loadedVersions, ct, _options.WorkerZone).ConfigureAwait(false);
        }
    }

    private static int ComputeInitialPartitionOffset(string workerId, int partitionCount)
    {
        if (partitionCount <= 1 || string.IsNullOrEmpty(workerId))
        {
            return 0;
        }

        uint hash = 2166136261u;
        foreach (char ch in workerId)
        {
            hash = (hash ^ ch) * 16777619u;
        }

        return (int)(hash % (uint)partitionCount);
    }

    private async ValueTask<PartitionEpochSlot?> EnsurePartitionOwnershipAsync(
        PartitionId partitionId,
        ConcurrentDictionary<int, PartitionEpochSlot> ownedPartitions,
        ConcurrentDictionary<ActiveAttemptKey, ActiveLeaseState> activeLeases,
        bool allowAcquire,
        CancellationToken ct)
    {
        DateTimeOffset now = DateTimeOffset.UtcNow;
        if (ownedPartitions.TryGetValue(partitionId.Value, out PartitionEpochSlot? current))
        {
            TimeSpan remaining = current.Ownership.LeaseExpiresAtUtc - now;
            if (remaining > TimeSpan.FromTicks(_options.LeaseDuration.Ticks / 2))
            {
                return current;
            }

            OwnerEpoch failedEpoch = current.Ownership.OwnerEpoch;
            PartitionOwnership? renewed = await _clusterCoordinator.RenewPartitionAsync(
                partitionId,
                _workerIdentity,
                failedEpoch,
                _options.LeaseDuration,
                ct).ConfigureAwait(false);
            if (renewed is not null)
            {
                PartitionEpochSlot updatedSlot = new(renewed, current.EpochCts);
                if (ownedPartitions.TryUpdate(partitionId.Value, updatedSlot, current))
                {
                    return updatedSlot;
                }

                return ownedPartitions.TryGetValue(partitionId.Value, out PartitionEpochSlot? latest)
                    ? latest
                    : null;
            }

            if (TryEvictStalePartitionSlot(ownedPartitions, partitionId.Value, failedEpoch, out _))
            {
                CancelPartitionLeases(activeLeases, partitionId, failedEpoch, "Partition ownership lost during claim-loop renewal.");
            }
        }

        if (!allowAcquire)
        {
            return null;
        }

        PartitionOwnership? acquired = await _clusterCoordinator.AcquirePartitionAsync(
            partitionId,
            _workerIdentity,
            _options.LeaseDuration,
            ct).ConfigureAwait(false);
        if (acquired is not null)
        {
            PartitionEpochSlot acquiredSlot = new(acquired, new CancellationTokenSource());
            PartitionEpochSlot installed = ownedPartitions.AddOrUpdate(
                partitionId.Value,
                acquiredSlot,
                (_, existing) => acquired.OwnerEpoch.Value > existing.Ownership.OwnerEpoch.Value ? acquiredSlot : existing);
            if (!ReferenceEquals(installed, acquiredSlot))
            {
                acquiredSlot.EpochCts.Dispose();
            }

            return installed;
        }

        return null;
    }

    private static DrrTaskClass ClassifyDrrTaskClass(TaskSpec spec) =>
        spec.Kind switch
        {
            TaskKind.AssetDownload => DrrTaskClass.LargeAsset,
            TaskKind.Operation => DrrTaskClass.InteractiveJson,
            _ => DrrTaskClass.StandardHtml,
        };

    private static SchedulingPriorityBucket MapPriorityBucket(int priorityBucket) =>
        priorityBucket switch
        {
            <= 0 => SchedulingPriorityBucket.Low,
            1 => SchedulingPriorityBucket.Normal,
            2 => SchedulingPriorityBucket.High,
            _ => SchedulingPriorityBucket.Urgent,
        };

    private async Task RunWorkerSlotAsync(
        ChannelReader<QueuedWorkItem> reader,
        ConcurrentDictionary<ActiveAttemptKey, ActiveLeaseState> activeLeases,
        Action onCompleted,
        CancellationToken ct)
    {
        try
        {
            while (await reader.WaitToReadAsync(ct).ConfigureAwait(false))
            {
                while (reader.TryRead(out QueuedWorkItem workItem))
                {
                    LeasedTask task = workItem.Task;
                    ActiveAttemptKey leaseKey = new(task.TaskId, task.AttemptEpoch);
                    ActivityBucketKey activityKey = BuildActivityBucketKey(task);
                    TransitionLeasedToExecuting(activityKey);
                    try
                    {
                        RunId runId = task.RunId ?? throw new InvalidOperationException($"Leased task {task.TaskId} missing RunId.");
                        RunGeneration generation = task.RunGeneration ?? RunGeneration.Initial;

                        AttemptOutcome outcome = await _executionEngine.ExecuteWithCommitAsync(
                            runId,
                            task,
                            generation,
                            (commitItem, commitCt) => CommitSingleAsync(
                                workItem.Partition,
                                workItem.PartitionEpoch,
                                runId,
                                commitItem,
                                commitCt),
                            workItem.AttemptCts.Token).ConfigureAwait(false);

                        activeLeases.TryRemove(leaseKey, out _);

                        if (outcome.Kind != AttemptOutcomeKind.LeaseLost)
                        {
                            _notifier.NotifyRunUpdated(runId);
                        }
                        else
                        {
                            _logger.LogWarning(
                                "Task {TaskId} commit rejected at epoch {Epoch}: {Reason}",
                                task.TaskId.Value,
                                task.AttemptEpoch.Value,
                                outcome.ErrorMessage);
                        }
                    }
                    catch (OperationCanceledException) when (ct.IsCancellationRequested)
                    {
                        throw;
                    }
                    catch (Exception ex)
                    {
                        _logger.LogWarning(ex, "Worker slot encountered error executing task {TaskId}.", task.TaskId.Value);
                    }
                    finally
                    {
                        DecrementExecuting(activityKey);
                        activeLeases.TryRemove(leaseKey, out _);
                        workItem.AttemptCts.Dispose();
                        onCompleted();
                    }
                }
            }
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
        }
    }

    private async ValueTask<CommitItemResult> CommitSingleAsync(
        PartitionId partition,
        OwnerEpoch? partitionEpoch,
        RunId runId,
        CommitBatchItem commitItem,
        CancellationToken ct)
    {
        IReadOnlyList<CommitItemResult> commitResults;
        if (partitionEpoch.HasValue && _frontierStore is IPartitionFencedFrontierStore fencedStore)
        {
            int partitionCount = Math.Max(1, _options.PartitionCount);
            CommitBatchItem effectiveCommitItem = commitItem;
            List<ShardTransferRecord>? outgoingTransfers = null;

            if (partitionCount > 1 &&
                _frontierStore is ICrossShardTransferStore &&
                commitItem.Outcome.Kind == AttemptOutcomeKind.Succeeded &&
                commitItem.Outcome.Effects.ChildTasks.Count > 0)
            {
                List<ChildTaskEffect> localChildren = [];
                outgoingTransfers = [];
                DateTimeOffset now = DateTimeOffset.UtcNow;

                foreach (ChildTaskEffect child in commitItem.Outcome.Effects.ChildTasks)
                {
                    TaskSpec childSpec = child.Task.ParentTaskId.HasValue
                        ? child.Task
                        : WithParentTaskId(child.Task, commitItem.TaskId);
                    DedupKey dedupKey = child.ExplicitDedupKey ?? DedupKeyFactory.CreateForTask(runId, childSpec);
                    int targetPartitionValue = (int)((ulong)dedupKey.Fingerprint % (uint)partitionCount);
                    PartitionId targetPartition = new(targetPartitionValue);

                    if (targetPartition == partition)
                    {
                        localChildren.Add(new ChildTaskEffect(childSpec, dedupKey));
                    }
                    else
                    {
                        outgoingTransfers.Add(new ShardTransferRecord(
                            TransferId: 0,
                            runId,
                            commitItem.TaskId,
                            SourceShardId: $"partition-{partition.Value}",
                            TargetShardId: $"partition-{targetPartition.Value}",
                            TargetPartitionId: targetPartition,
                            Task: childSpec,
                            DedupKey: dedupKey,
                            Status: ShardTransferStatus.Pending,
                            CreatedAtUtc: now));
                    }
                }

                TaskEffects original = commitItem.Outcome.Effects;
                TaskEffects filteredEffects = new(
                    original.Results,
                    Array.AsReadOnly(localChildren.ToArray()),
                    original.RemoteAssets,
                    original.InlineAssets,
                    original.DomainEvents,
                    original.Checkpoints,
                    original.StagedAssets);
                effectiveCommitItem = commitItem with
                {
                    Outcome = commitItem.Outcome with { Effects = filteredEffects },
                };

                if (outgoingTransfers.Count == 0)
                {
                    outgoingTransfers = null;
                }
            }

            commitResults = await fencedStore.CommitBatchFencedAsync(
                partition,
                _workerIdentity.WorkerId,
                partitionEpoch.Value,
                [effectiveCommitItem],
                outgoingTransfers,
                ct).ConfigureAwait(false);
        }
        else
        {
            commitResults = await _frontierStore.CommitBatchAsync([commitItem], ct).ConfigureAwait(false);
        }

        return commitResults.Count > 0
            ? commitResults[0]
            : new CommitItemResult(commitItem.TaskId, commitItem.AttemptEpoch, false, "No commit result returned.");
    }

    private static TaskSpec WithParentTaskId(TaskSpec spec, GlobalTaskId parentTaskId) =>
        new(
            spec.Kind,
            spec.SpiderId,
            spec.SpiderVersion,
            spec.TargetName,
            spec.SchemaId,
            spec.InputUtf8Json,
            spec.LargeInputRef,
            spec.DeclarativeRequest,
            spec.BusinessKey,
            spec.TenantId,
            spec.SolutionId,
            spec.SourceId,
            spec.AuthorizationScope,
            spec.SessionAffinityKey,
            spec.Priority,
            spec.DueAtUtc,
            spec.DeadlineUtc,
            spec.DedupPolicy,
            spec.RetryPolicy,
            parentTaskId);

    private async Task RunMaintenanceLoopAsync(
        ConcurrentDictionary<ActiveAttemptKey, ActiveLeaseState> activeLeases,
        ConcurrentDictionary<int, PartitionEpochSlot> ownedPartitions,
        ConcurrentDictionary<long, byte> activeObservedRuns,
        CancellationToken ct)
    {
        TimeSpan renewInterval = TimeSpan.FromMilliseconds(Math.Clamp(_options.LeaseDuration.TotalMilliseconds / 3.0, 50.0, 5000.0));
        using PeriodicTimer timer = new(renewInterval);
        try
        {
            while (await timer.WaitForNextTickAsync(ct).ConfigureAwait(false))
            {
                try
                {
                    long telemetrySeq = Interlocked.Increment(ref _sharedTelemetrySeq);
                    try
                    {
                        await _clusterCoordinator.HeartbeatAsync(_workerIdentity, telemetrySeq, ct).ConfigureAwait(false);
                    }
                    catch (OperationCanceledException) when (ct.IsCancellationRequested)
                    {
                        throw;
                    }
                    catch (Exception ex)
                    {
                        _logger.LogWarning(ex, "Worker heartbeat failed for {WorkerId}.", _workerIdentity.WorkerId.Value);
                    }

                    foreach (KeyValuePair<int, PartitionEpochSlot> kv in ownedPartitions)
                    {
                        PartitionEpochSlot currentSlot = kv.Value;
                        OwnerEpoch currentEpoch = currentSlot.Ownership.OwnerEpoch;
                        try
                        {
                            PartitionOwnership? renewed = await _clusterCoordinator.RenewPartitionAsync(
                                currentSlot.Ownership.PartitionId,
                                _workerIdentity,
                                currentEpoch,
                                _options.LeaseDuration,
                                ct).ConfigureAwait(false);
                            if (renewed is not null)
                            {
                                ownedPartitions.TryUpdate(kv.Key, new PartitionEpochSlot(renewed, currentSlot.EpochCts), currentSlot);
                            }
                            else if (TryEvictStalePartitionSlot(ownedPartitions, kv.Key, currentEpoch, out _))
                            {
                                CancelPartitionLeases(
                                    activeLeases,
                                    currentSlot.Ownership.PartitionId,
                                    currentEpoch,
                                    "Partition ownership renewal rejected.");
                            }
                        }
                        catch (OperationCanceledException) when (ct.IsCancellationRequested)
                        {
                            throw;
                        }
                        catch (Exception ex)
                        {
                            _logger.LogWarning(ex, "Partition lease renew failed for partition {PartitionId}.", kv.Key);
                            if (currentSlot.Ownership.LeaseExpiresAtUtc <= DateTimeOffset.UtcNow &&
                                TryEvictStalePartitionSlot(ownedPartitions, kv.Key, currentEpoch, out _))
                            {
                                CancelPartitionLeases(
                                    activeLeases,
                                    currentSlot.Ownership.PartitionId,
                                    currentEpoch,
                                    "Partition lease expired while renewal failed.");
                            }
                        }
                    }

                    if (!activeLeases.IsEmpty)
                    {
                        List<LeaseRenewItem> items = [];
                        foreach (KeyValuePair<ActiveAttemptKey, ActiveLeaseState> kv in activeLeases)
                        {
                            items.Add(new LeaseRenewItem(kv.Key.TaskId, kv.Key.AttemptEpoch));
                        }

                        if (items.Count > 0)
                        {
                            try
                            {
                                DateTimeOffset now = DateTimeOffset.UtcNow;
                                IReadOnlyList<LeaseRenewResult> renewResults = await _frontierStore
                                    .RenewLeasesAsync(_workerIdentity, items, _options.LeaseDuration, ct)
                                    .ConfigureAwait(false);
                                DateTimeOffset nextLeaseUntil = now.Add(_options.LeaseDuration);

                                foreach (LeaseRenewResult res in renewResults)
                                {
                                    ActiveAttemptKey key = new(res.TaskId, res.AttemptEpoch);
                                    if (res.Renewed)
                                    {
                                        if (activeLeases.TryGetValue(key, out ActiveLeaseState? renewedState))
                                        {
                                            renewedState.LeaseUntilUtc = nextLeaseUntil;
                                        }
                                    }
                                    else if (activeLeases.TryRemove(key, out ActiveLeaseState? lostState))
                                    {
                                        CancelLeaseCts(lostState.Cts);
                                        _logger.LogWarning(
                                            "Lease renewal rejected for task {TaskId} epoch {Epoch}: {Reason}",
                                            res.TaskId.Value,
                                            res.AttemptEpoch.Value,
                                            res.RejectionReason);
                                    }
                                }
                            }
                            catch (OperationCanceledException) when (ct.IsCancellationRequested)
                            {
                                throw;
                            }
                            catch (Exception ex)
                            {
                                _logger.LogWarning(ex, "Task lease batch renewal failed for {WorkerId}.", _workerIdentity.WorkerId.Value);
                                EnforceExpiredTaskLeaseCancellation(activeLeases);
                            }
                        }
                    }

                    await EvictTerminalObservedRunsAsync(activeObservedRuns, ct).ConfigureAwait(false);
                }
                catch (OperationCanceledException) when (ct.IsCancellationRequested)
                {
                    throw;
                }
                catch (Exception ex)
                {
                    _logger.LogWarning(ex, "Worker maintenance tick failed for {WorkerId}.", _workerIdentity.WorkerId.Value);
                    EnforceExpiredTaskLeaseCancellation(activeLeases);
                }
            }
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
        }
    }

    private async ValueTask EvictTerminalObservedRunsAsync(
        ConcurrentDictionary<long, byte> activeObservedRuns,
        CancellationToken ct)
    {
        if (activeObservedRuns.IsEmpty ||
            (_sessionManager is not InMemorySessionManager && _resourceGovernor is not ClusterResourceGovernor))
        {
            return;
        }

        long[] runIds = activeObservedRuns.Keys.ToArray();
        if (runIds.Length == 0)
        {
            return;
        }

        int total = runIds.Length;
        int limit = Math.Min(64, total);
        int start = ((_evictionScanCursor % total) + total) % total;
        int checkedCount = 0;

        for (int offset = 0; offset < limit; offset++)
        {
            if (ct.IsCancellationRequested)
            {
                break;
            }

            long runIdValue = runIds[(start + offset) % total];
            checkedCount++;
            RunId runId = new(runIdValue);
            try
            {
                RunRecord? run = await _runStore.GetRunAsync(runId, ct).ConfigureAwait(false);
                if (run is null ||
                    run.State is RunState.Succeeded or RunState.CompletedWithErrors or RunState.Cancelled)
                {
                    activeObservedRuns.TryRemove(runIdValue, out _);
                    if (_sessionManager is InMemorySessionManager inMemorySessions)
                    {
                        inMemorySessions.EvictRunSessions(runId);
                    }

                    if (_resourceGovernor is ClusterResourceGovernor clusterGovernor)
                    {
                        clusterGovernor.EvictRunScope(runId);
                    }
                }
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested)
            {
                throw;
            }
            catch
            {
                // Transient DB read failure; retry on next maintenance tick.
            }
        }

        _evictionScanCursor = (start + checkedCount) % total;
    }

    internal static bool TryEvictStalePartitionSlot(
        ConcurrentDictionary<int, PartitionEpochSlot> ownedPartitions,
        int partitionId,
        OwnerEpoch failedEpoch,
        out PartitionEpochSlot? evictedSlot)
    {
        while (ownedPartitions.TryGetValue(partitionId, out PartitionEpochSlot? current))
        {
            if (current.Ownership.OwnerEpoch != failedEpoch)
            {
                evictedSlot = null;
                return false;
            }

            if (((ICollection<KeyValuePair<int, PartitionEpochSlot>>)ownedPartitions).Remove(
                new KeyValuePair<int, PartitionEpochSlot>(partitionId, current)))
            {
                CancelLeaseCts(current.EpochCts);
                evictedSlot = current;
                return true;
            }
        }

        evictedSlot = null;
        return false;
    }

    private static void ClearAndCancelOwnedPartitions(
        ConcurrentDictionary<int, PartitionEpochSlot> ownedPartitions,
        bool disposeCts = false)
    {
        foreach (int pid in ownedPartitions.Keys.ToArray())
        {
            if (ownedPartitions.TryRemove(pid, out PartitionEpochSlot? slot))
            {
                CancelLeaseCts(slot.EpochCts);
                if (disposeCts)
                {
                    slot.EpochCts.Dispose();
                }
            }
        }
    }

    private void CancelPartitionLeases(
        ConcurrentDictionary<ActiveAttemptKey, ActiveLeaseState> activeLeases,
        PartitionId partitionId,
        OwnerEpoch failedEpoch,
        string reason)
    {
        foreach (KeyValuePair<ActiveAttemptKey, ActiveLeaseState> entry in activeLeases)
        {
            if (entry.Value.PartitionId == partitionId &&
                entry.Value.PartitionEpoch == failedEpoch &&
                activeLeases.TryRemove(entry.Key, out ActiveLeaseState? removed))
            {
                CancelLeaseCts(removed.Cts);
                _logger.LogWarning(
                    "Cancelled in-flight task {TaskId} epoch {Epoch} on partition {PartitionId} (partition epoch {PartitionEpoch}): {Reason}",
                    entry.Key.TaskId.Value,
                    entry.Key.AttemptEpoch.Value,
                    partitionId.Value,
                    failedEpoch.Value,
                    reason);
            }
        }
    }

    private void EnforceExpiredTaskLeaseCancellation(
        ConcurrentDictionary<ActiveAttemptKey, ActiveLeaseState> activeLeases)
    {
        DateTimeOffset now = DateTimeOffset.UtcNow;
        foreach (KeyValuePair<ActiveAttemptKey, ActiveLeaseState> kv in activeLeases)
        {
            if (kv.Value.LeaseUntilUtc <= now &&
                activeLeases.TryRemove(kv.Key, out ActiveLeaseState? expiredState))
            {
                CancelLeaseCts(expiredState.Cts);
                _logger.LogWarning(
                    "Cancelled in-flight task {TaskId} epoch {Epoch} past LeaseUntilUtc {LeaseUntilUtc:O} during lease renewal failure.",
                    kv.Key.TaskId.Value,
                    kv.Key.AttemptEpoch.Value,
                    expiredState.LeaseUntilUtc);
            }
        }
    }

    private static void CancelAllActiveLeases(ConcurrentDictionary<ActiveAttemptKey, ActiveLeaseState> activeLeases)
    {
        foreach (ActiveAttemptKey key in activeLeases.Keys)
        {
            if (activeLeases.TryRemove(key, out ActiveLeaseState? state))
            {
                CancelLeaseCts(state.Cts);
            }
        }
    }

    private async Task RunTelemetryLoopAsync(CancellationToken ct)
    {
        TimeSpan interval = TimeSpan.FromMilliseconds(Math.Clamp(_options.TelemetryReportInterval.TotalMilliseconds, 50.0, 60_000.0));
        await TryReportTelemetryOnceAsync(ct).ConfigureAwait(false);
        using PeriodicTimer timer = new(interval);
        try
        {
            while (await timer.WaitForNextTickAsync(ct).ConfigureAwait(false))
            {
                await TryReportTelemetryOnceAsync(ct).ConfigureAwait(false);
            }
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
        }
    }

    private async ValueTask TryReportTelemetryOnceAsync(CancellationToken ct)
    {
        try
        {
            WorkerTelemetryReport report = await BuildTelemetryReportAsync(ct).ConfigureAwait(false);
            await _clusterCoordinator.ReportWorkerTelemetryAsync(report, ct).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
        }
        catch (Exception ex)
        {
            _logger.LogWarning("Worker telemetry report failed for {WorkerId}: {Error}", _workerIdentity.WorkerId.Value, Maguire.Runtime.Observability.LogRedactor.SanitizeException(ex, 256));
        }
    }

    private async ValueTask<WorkerTelemetryReport> BuildTelemetryReportAsync(CancellationToken ct)
    {
        DateTimeOffset now = DateTimeOffset.UtcNow;
        BrowserSessionTrackerSnapshot? browserSnap = _browserSessionTracker?.GetSnapshot();
        IReadOnlyDictionary<long, int>? downloadsByRun = _activeDownloadTracker?.GetActiveCountsByRun();
        Dictionary<long, int>? browsersByRun = null;
        if (browserSnap is { Sessions.Count: > 0 })
        {
            browsersByRun = new Dictionary<long, int>();
            foreach (ActiveBrowserSessionInfo s in browserSnap.Sessions)
            {
                if (s.RunId.HasValue)
                {
                    long rId = s.RunId.Value.Value;
                    browsersByRun[rId] = browsersByRun.TryGetValue(rId, out int cur) ? cur + 1 : 1;
                }
            }
        }

        IReadOnlyList<WorkerRunActivityItem> items;
        using (_activityLock.EnterScope())
        {
            if (_activityBuckets.Count == 0)
            {
                items = Array.Empty<WorkerRunActivityItem>();
            }
            else
            {
                List<WorkerRunActivityItem> itemList = [];
                List<ActivityBucketKey>? keysToRemove = null;
                HashSet<long> runsWithBrowsers = [];
                HashSet<long> runsWithDownloads = [];
                foreach (KeyValuePair<ActivityBucketKey, ActivityBucketState> kv in _activityBuckets)
                {
                    int leased = Math.Max(0, kv.Value.LeasedPending);
                    int executing = Math.Max(0, kv.Value.Executing);
                    if (leased == 0 && executing == 0)
                    {
                        keysToRemove ??= [];
                        keysToRemove.Add(kv.Key);
                        continue;
                    }

                    int runBrowsers = browsersByRun is not null &&
                        runsWithBrowsers.Add(kv.Key.RunId) &&
                        browsersByRun.TryGetValue(kv.Key.RunId, out int bc)
                        ? bc
                        : 0;
                    int runDownloads = downloadsByRun is not null &&
                        runsWithDownloads.Add(kv.Key.RunId) &&
                        downloadsByRun.TryGetValue(kv.Key.RunId, out int dc)
                        ? dc
                        : 0;

                    itemList.Add(new WorkerRunActivityItem(
                        kv.Key.RunId,
                        kv.Key.TenantId,
                        kv.Key.SpiderId,
                        kv.Key.SpiderVersion,
                        kv.Key.Stage,
                        leased,
                        executing,
                        runBrowsers,
                        runDownloads,
                        kv.Value.LastActivityAtUtc));
                }

                if (keysToRemove is not null)
                {
                    foreach (ActivityBucketKey key in keysToRemove)
                    {
                        _activityBuckets.Remove(key);
                    }
                }

                items = itemList.Count > 0 ? itemList : Array.Empty<WorkerRunActivityItem>();
            }
        }

        // Prefer zero-DB local telemetry snapshot on ClusterResourceGovernor to avoid querying all DB quota scopes every tick.
        ResourceGovernorSnapshot? govSnap = null;
        if (_resourceGovernor is ClusterResourceGovernor localGovernor)
        {
            govSnap = localGovernor.GetLocalTelemetrySnapshot();
        }
        else if (_resourceGovernor is IResourceGovernorSnapshotProvider snapshotProvider)
        {
            try
            {
                govSnap = await snapshotProvider.GetSnapshotAsync(ct).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested)
            {
                throw;
            }
            catch
            {
                // Best-effort governor snapshot; worker telemetry still reports activity and samples.
            }
        }

        int? httpInUse = govSnap?.TotalHttpInUse is long hiu ? (int)Math.Clamp(hiu, 0, int.MaxValue) : null;
        int? browserSlotsInUse = null;
        if (govSnap is not null)
        {
            foreach (StageResourceSnapshot stage in govSnap.Stages)
            {
                if (stage.Stage == ResourceStageKind.Browser)
                {
                    browserSlotsInUse = stage.InUse;
                    break;
                }
            }
        }
        int activeBrowserSessions = browserSnap?.ActiveSessionCount ?? govSnap?.BrowserSessions?.ActiveSessionCount ?? 0;
        int downloadsInUse = _activeDownloadTracker?.ActiveDownloadCount ?? 0;
        KnownWaitCondition primaryWait = DerivePrimaryWaitCondition(govSnap);
        ProcessResourceSample? processSample = _processMetrics?.GetLatestSample();

        long seq = Interlocked.Increment(ref _sharedTelemetrySeq);
        return new WorkerTelemetryReport(
            _workerIdentity.WorkerId,
            _workerIdentity.Incarnation,
            seq,
            now,
            items,
            _pluginRegistry.GetLocalPluginStatuses(),
            activeBrowserSessions,
            downloadsInUse,
            processSample,
            _volumeMetrics?.GetLatestSample(),
            _hardwareMetrics?.GetLatestSample(),
            HttpInUse: httpInUse,
            BrowserSlotsInUse: browserSlotsInUse,
            BrowserActiveSessions: activeBrowserSessions,
            BrowserProcessCount: _browserRuntimeMetrics?.BrowserProcessCount,
            BrowserCrashRestartCount: _browserRuntimeMetrics?.BrowserCrashRestartCount,
            DownloadsInUse: downloadsInUse,
            CurrentWorkerBufferedBytes: govSnap?.CurrentWorkerBufferedBytes,
            MaxBufferedBytesPerWorker: govSnap?.MaxBufferedBytesPerWorker,
            HttpWaiters: govSnap?.HttpWaiters,
            ByteWaiters: govSnap?.ByteWaiters,
            PrimaryWaitCondition: primaryWait,
            CgroupMemoryBytes: processSample?.CgroupMemoryBytes,
            CgroupMemoryLimitBytes: processSample?.CgroupMemoryLimitBytes,
            ChildProcessTreeRssBytes: processSample?.ChildProcessTreeRssBytes,
            StageSnapshots: govSnap?.Stages,
            HostRole: _options.Role.ToString(),
            WorkerConcurrency: _options.WorkerConcurrency);
    }

    private static KnownWaitCondition DerivePrimaryWaitCondition(ResourceGovernorSnapshot? snap)
    {
        if (snap is null)
        {
            return KnownWaitCondition.None;
        }

        if (snap.HttpWaiters is { CurrentWaiting: > 0, LastWaitCondition: not KnownWaitCondition.None })
        {
            return snap.HttpWaiters.LastWaitCondition;
        }

        if (snap.ByteWaiters is { CurrentWaiting: > 0 })
        {
            return KnownWaitCondition.BufferedBytes;
        }

        foreach (StageResourceSnapshot stage in snap.Stages)
        {
            if (stage.Waiters.CurrentWaiting > 0)
            {
                return KnownWaitCondition.StageSlot;
            }
        }

        foreach (ResourceScopeSnapshotEntry scope in snap.Scopes)
        {
            if (scope.PrimaryWaitCondition != KnownWaitCondition.None)
            {
                return scope.PrimaryWaitCondition;
            }
        }

        return KnownWaitCondition.None;
    }

    private static ActivityBucketKey BuildActivityBucketKey(LeasedTask task) =>
        new(
            task.RunId?.Value ?? 0L,
            task.Spec.TenantId.Value,
            task.Spec.SpiderId.Value,
            task.Spec.SpiderVersion.Version,
            ClassifyActivityStage(task.Spec));

    internal static string ClassifyActivityStage(TaskSpec spec)
    {
        if (spec.Kind == TaskKind.AssetDownload)
        {
            return "FileTransfer";
        }

        if (spec.Kind == TaskKind.Operation)
        {
            return "Operation";
        }

        string? transportId = spec.DeclarativeRequest?.Target.TransportId;
        if (!string.IsNullOrWhiteSpace(transportId))
        {
            if (string.Equals(transportId, "playwright", StringComparison.OrdinalIgnoreCase) ||
                string.Equals(transportId, "browser", StringComparison.OrdinalIgnoreCase))
            {
                return "Browser";
            }

            if (string.Equals(transportId, "downloader", StringComparison.OrdinalIgnoreCase))
            {
                return "FileTransfer";
            }
        }

        return "Http";
    }

    private void RecordTaskLeasedPending(LeasedTask task)
    {
        ActivityBucketKey key = BuildActivityBucketKey(task);
        using (_activityLock.EnterScope())
        {
            if (!_activityBuckets.TryGetValue(key, out ActivityBucketState? state))
            {
                state = new ActivityBucketState();
                _activityBuckets[key] = state;
            }

            state.LeasedPending++;
            state.LastActivityAtUtc = DateTimeOffset.UtcNow;
        }
    }

    private void TransitionLeasedToExecuting(ActivityBucketKey key)
    {
        using (_activityLock.EnterScope())
        {
            if (!_activityBuckets.TryGetValue(key, out ActivityBucketState? state))
            {
                state = new ActivityBucketState();
                _activityBuckets[key] = state;
            }

            if (state.LeasedPending > 0)
            {
                state.LeasedPending--;
            }

            state.Executing++;
            state.LastActivityAtUtc = DateTimeOffset.UtcNow;
        }
    }

    private void DecrementExecuting(ActivityBucketKey key)
    {
        using (_activityLock.EnterScope())
        {
            if (_activityBuckets.TryGetValue(key, out ActivityBucketState? state))
            {
                if (state.Executing > 0)
                {
                    state.Executing--;
                }

                state.LastActivityAtUtc = DateTimeOffset.UtcNow;
            }
        }
    }

    private static void CancelLeaseCts(CancellationTokenSource cts)
    {
        try
        {
            cts.Cancel();
        }
        catch (ObjectDisposedException)
        {
        }
    }
}

internal static class RunFinalizationHelper
{
    public static void HandleRunFinalized(
        RunRecord finalized,
        RunCompletionNotifier notifier,
        IExecutionObserver? observer,
        ISessionManager? sessionManager,
        IResourceGovernor? resourceGovernor)
    {
        if (observer is not null && notifier.TryClaimTerminalObservation(finalized.RunId))
        {
            ExecutionOutcomeKind kind = finalized.State switch
            {
                RunState.Succeeded => ExecutionOutcomeKind.Succeeded,
                RunState.Cancelled => ExecutionOutcomeKind.Cancelled,
                _ => ExecutionOutcomeKind.Failed,
            };

            ExecutionOutcome runCompleted = new(
                ExecutionStage.Run,
                kind,
                durationMs: Math.Max(0.0, (finalized.UpdatedAtUtc - finalized.CreatedAtUtc).TotalMilliseconds),
                tenantId: finalized.TenantId,
                solutionId: finalized.SolutionId,
                spiderId: finalized.SpiderId,
                spiderVersion: finalized.SpiderVersion,
                runId: finalized.RunId,
                traceId: Activity.Current?.TraceId.ToString(),
                spanId: Activity.Current?.SpanId.ToString(),
                errorCategory: finalized.State == RunState.CompletedWithErrors ? "CompletedWithErrors" : null);
            observer.OnCompleted(in runCompleted);
        }

        if (sessionManager is InMemorySessionManager inMemorySessions)
        {
            inMemorySessions.EvictRunSessions(finalized.RunId);
        }

        if (resourceGovernor is ClusterResourceGovernor clusterGovernor)
        {
            clusterGovernor.EvictRunScope(finalized.RunId);
        }

        notifier.NotifyRunUpdated(finalized.RunId);
    }
}

/// <summary>
/// Optional distributed non-blocking sweep lock preventing overlapping concurrent sweeps across
/// multiple <see cref="MaguireCoordinatorHostedService"/> replicas in HA deployments.
/// </summary>
public interface ICoordinatorSweepLock
{
    /// <summary>
    /// Attempts to acquire exclusive ownership for a single coordinator sweep tick without blocking.
    /// Returns a lease handle to dispose when the sweep finishes, or <see langword="null"/> if another
    /// coordinator replica currently holds the lock.
    /// </summary>
    ValueTask<IAsyncDisposable?> TryAcquireAsync(CancellationToken ct = default);
}

/// <summary>
/// Coordinator hosted service driving scheduled triggers, expired lease recovery,
/// expired quota grant sweeping, L3 cold block expansion, pause barrier completion,
/// sealed run finalization, and transactional outbox dispatch.
/// </summary>
public sealed class MaguireCoordinatorHostedService : BackgroundService
{
    private readonly IFrontierStore _frontierStore;
    private readonly IRunStore _runStore;
    private readonly IOpenControlStore _openControlStore;
    private readonly IQuotaGrantAuthority? _quotaAuthority;
    private readonly CronTriggerEngine? _triggerEngine;
    private readonly OutboxDispatcher? _outboxDispatcher;
    private readonly IL3BlockStore? _l3BlockStore;
    private readonly IL3BlockTaskSource? _l3BlockTaskSource;
    private readonly IExecutionObserver? _observer;
    private readonly ISessionManager? _sessionManager;
    private readonly IResourceGovernor? _resourceGovernor;
    private readonly ICoordinatorSweepLock? _sweepLock;
    private readonly IClusterCoordinator? _clusterCoordinator;
    private readonly IClusterPartitionRebalancer? _partitionRebalancer;
    private readonly RunCompletionNotifier _notifier;
    private readonly MaguireServerOptions _options;
    private readonly ILogger<MaguireCoordinatorHostedService> _logger;
    private DateTimeOffset _lastRebalanceCheckUtc = DateTimeOffset.MinValue;
    private string _lastActiveWorkerFingerprint = string.Empty;
    private long _lastRebalanceWorkGen = -1;

    /// <summary>
    /// Initializes a new <see cref="MaguireCoordinatorHostedService"/>.
    /// </summary>
    public MaguireCoordinatorHostedService(
        IFrontierStore frontierStore,
        IRunStore runStore,
        IOpenControlStore openControlStore,
        RunCompletionNotifier notifier,
        MaguireServerOptions options,
        ILogger<MaguireCoordinatorHostedService> logger,
        IQuotaGrantAuthority? quotaAuthority = null,
        CronTriggerEngine? triggerEngine = null,
        OutboxDispatcher? outboxDispatcher = null,
        IL3BlockStore? l3BlockStore = null,
        IL3BlockTaskSource? l3BlockTaskSource = null,
        IExecutionObserver? observer = null,
        ISessionManager? sessionManager = null,
        IResourceGovernor? resourceGovernor = null,
        ICoordinatorSweepLock? sweepLock = null,
        IClusterCoordinator? clusterCoordinator = null,
        IClusterPartitionRebalancer? partitionRebalancer = null)
    {
        ArgumentNullException.ThrowIfNull(frontierStore);
        ArgumentNullException.ThrowIfNull(runStore);
        ArgumentNullException.ThrowIfNull(openControlStore);
        ArgumentNullException.ThrowIfNull(notifier);
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(logger);

        _frontierStore = frontierStore;
        _runStore = runStore;
        _openControlStore = openControlStore;
        _notifier = notifier;
        _options = options;
        _logger = logger;
        _quotaAuthority = quotaAuthority;
        _triggerEngine = triggerEngine;
        _outboxDispatcher = outboxDispatcher;
        _l3BlockStore = l3BlockStore;
        _l3BlockTaskSource = l3BlockTaskSource;
        _observer = observer;
        _sessionManager = sessionManager;
        _resourceGovernor = resourceGovernor;
        _sweepLock = sweepLock;
        _clusterCoordinator = clusterCoordinator;
        _partitionRebalancer = partitionRebalancer ?? clusterCoordinator as IClusterPartitionRebalancer;
    }

    /// <inheritdoc />
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        TimeSpan minSweepInterval = _options.CoordinatorSweepInterval > TimeSpan.Zero
            ? _options.CoordinatorSweepInterval
            : TimeSpan.FromMilliseconds(50);
        TimeSpan maxSweepInterval = _options.MaxCoordinatorIdleSweepInterval >= minSweepInterval
            ? _options.MaxCoordinatorIdleSweepInterval
            : minSweepInterval;
        TimeSpan currentSweepDelay = minSweepInterval;

        try
        {
            bool initialWoken = await _notifier
                .WaitForWorkAvailableAsync(currentSweepDelay, stoppingToken)
                .ConfigureAwait(false);
            if (initialWoken)
            {
                currentSweepDelay = minSweepInterval;
            }

            while (!stoppingToken.IsCancellationRequested)
            {
                long workGenBeforeSweep = _notifier.WorkGeneration;
                bool didWork = false;
                IAsyncDisposable? leaderLease = null;
                try
                {
                    if (_sweepLock is not null)
                    {
                        leaderLease = await _sweepLock.TryAcquireAsync(stoppingToken).ConfigureAwait(false);
                        if (leaderLease is null)
                        {
                            // Back off instead of tight-spinning when another coordinator holds the leader lock.
                            bool woken = await _notifier
                                .WaitForWorkAvailableSinceAsync(workGenBeforeSweep, currentSweepDelay, stoppingToken)
                                .ConfigureAwait(false);
                            currentSweepDelay = woken
                                ? minSweepInterval
                                : MaguireWorkerHostedService.ComputeNextBackoffDelay(currentSweepDelay, maxSweepInterval);
                            continue;
                        }
                    }

                    DateTimeOffset now = DateTimeOffset.UtcNow;

                    if (_triggerEngine is not null)
                    {
                        IReadOnlyList<TriggerFiredRunInfo> firedRuns = await _triggerEngine
                            .TriggerDuePlansDetailedAsync(now, stoppingToken)
                            .ConfigureAwait(false);
                        if (firedRuns.Count > 0)
                        {
                            didWork = true;
                        }

                        foreach (TriggerFiredRunInfo fired in firedRuns)
                        {
                            if (_observer is not null)
                            {
                                RunRecord? startedRun = await _runStore.GetRunAsync(fired.RunId, stoppingToken).ConfigureAwait(false);
                                if (startedRun is not null)
                                {
                                    ExecutionInfo runStarted = new(
                                        ExecutionStage.Run,
                                        startedRun.CreatedAtUtc,
                                        startedRun.TenantId,
                                        startedRun.SolutionId,
                                        startedRun.SpiderId,
                                        startedRun.SpiderVersion,
                                        startedRun.RunId);
                                    _observer.OnStarted(in runStarted);
                                }
                            }

                            _notifier.NotifyRunUpdated(fired.RunId);
                        }
                    }

                    int recoveredLeases = await _frontierStore.RecoverExpiredLeasesAsync(now, 100, stoppingToken).ConfigureAwait(false);
                    if (recoveredLeases > 0)
                    {
                        didWork = true;
                    }

                    if (_quotaAuthority is not null)
                    {
                        int sweptGrants = await _quotaAuthority.SweepExpiredGrantsAsync(now, stoppingToken).ConfigureAwait(false);
                        if (sweptGrants > 0)
                        {
                            didWork = true;
                        }
                    }

                    if (_l3BlockStore is not null && _l3BlockTaskSource is not null)
                    {
                        IReadOnlyList<FrontierBlockRecord> blocks = await _l3BlockStore
                            .ListUnexpandedBlocksAsync(64, stoppingToken)
                            .ConfigureAwait(false);
                        if (blocks.Count > 0)
                        {
                            didWork = true;
                        }

                        foreach (FrontierBlockRecord block in blocks)
                        {
                            BlockExpansionBatchResult expanded = await _l3BlockStore
                                .ExpandNextBatchAsync(block.RunId, block.BlockId, batchSize: 128, _l3BlockTaskSource, stoppingToken)
                                .ConfigureAwait(false);
                            if (expanded.MaterializedCount > 0)
                            {
                                _notifier.NotifyRunUpdated(block.RunId);
                            }
                        }
                    }

                    if (_options.PartitionCount > 1 && _frontierStore is ICrossShardTransferStore transferStore)
                    {
                        while (!stoppingToken.IsCancellationRequested)
                        {
                            IReadOnlyList<ShardTransferRecord> pendingTransfers = await transferStore
                                .ClaimPendingTransfersAsync(128, stoppingToken)
                                .ConfigureAwait(false);
                            if (pendingTransfers.Count == 0)
                            {
                                break;
                            }

                            didWork = true;
                            List<long> ackedIds = new(pendingTransfers.Count);
                            HashSet<long> updatedRunIds = [];
                            foreach (ShardTransferRecord transfer in pendingTransfers)
                            {
                                await transferStore.AcceptIncomingTransferAsync(transfer, stoppingToken).ConfigureAwait(false);
                                ackedIds.Add(transfer.TransferId);
                                updatedRunIds.Add(transfer.RunId.Value);
                            }

                            if (ackedIds.Count > 0)
                            {
                                await transferStore.AcknowledgeTransfersAsync(ackedIds, stoppingToken).ConfigureAwait(false);
                            }

                            foreach (long updatedRunId in updatedRunIds)
                            {
                                _notifier.NotifyRunUpdated(new RunId(updatedRunId));
                            }

                            if (pendingTransfers.Count < 128)
                            {
                                break;
                            }
                        }
                    }

                    IReadOnlyList<RunRecord> barrierRuns = await _openControlStore
                        .ListPendingBarrierRunsAsync(stoppingToken)
                        .ConfigureAwait(false);
                    foreach (RunRecord barrierRun in barrierRuns)
                    {
                        if (barrierRun.State == RunState.Pausing)
                        {
                            PauseBarrierResult paused = await _runStore
                                .CompletePauseIfDrainedAsync(barrierRun.RunId, stoppingToken)
                                .ConfigureAwait(false);
                            if (paused.IsBarrierCompleted)
                            {
                                didWork = true;
                                _notifier.NotifyRunUpdated(barrierRun.RunId);
                            }
                        }
                    }

                    long cursor = 0;
                    while (!stoppingToken.IsCancellationRequested)
                    {
                        IReadOnlyList<RunRecord> page = await _openControlStore
                            .ListActiveRunsKeysetAsync(cursor, 200, stoppingToken)
                            .ConfigureAwait(false);
                        if (page.Count == 0)
                        {
                            break;
                        }

                        // Only stay at fast sweep cadence when a run actually finalized — active long-running
                        // runs do not warrant 20 DB sweeps/sec while executing normally.
                        foreach (RunRecord run in page)
                        {
                            cursor = run.RunId.Value;
                            if (run.State == RunState.Running && run.IsInputSealed)
                            {
                                RunRecord? finalized = await _runStore.TryFinalizeRunAsync(run.RunId, stoppingToken).ConfigureAwait(false);
                                if (finalized is not null)
                                {
                                    didWork = true;
                                    RunFinalizationHelper.HandleRunFinalized(
                                        finalized,
                                        _notifier,
                                        _observer,
                                        _sessionManager,
                                        _resourceGovernor);
                                }
                            }
                        }

                        if (page.Count < 200)
                        {
                            break;
                        }
                    }

                    if (_outboxDispatcher is not null)
                    {
                        OutboxDispatchSummary outboxSummary = await _outboxDispatcher
                            .DispatchDueOnceAsync(stoppingToken)
                            .ConfigureAwait(false);
                        if (outboxSummary.Claimed > 0)
                        {
                            didWork = true;
                        }
                    }

                    if (_partitionRebalancer is not null &&
                        _clusterCoordinator is not null &&
                        _options.PartitionCount > 1 &&
                        (now - _lastRebalanceCheckUtc >= TimeSpan.FromSeconds(5) ||
                         (workGenBeforeSweep != _lastRebalanceWorkGen && now - _lastRebalanceCheckUtc >= TimeSpan.FromMilliseconds(250))))
                    {
                        _lastRebalanceCheckUtc = now;
                        _lastRebalanceWorkGen = workGenBeforeSweep;
                        bool rebalanced = await TryAutoRebalancePartitionsAsync(now, stoppingToken).ConfigureAwait(false);
                        if (rebalanced)
                        {
                            didWork = true;
                            _notifier.NotifyWorkAvailable();
                        }
                    }
                }
                catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
                {
                    throw;
                }
                catch (Exception ex)
                {
                    _logger.LogWarning(ex, "Coordinator sweep tick encountered an error.");
                }
                finally
                {
                    if (leaderLease is not null)
                    {
                        try
                        {
                            await leaderLease.DisposeAsync().ConfigureAwait(false);
                        }
                        catch (Exception ex)
                        {
                            _logger.LogWarning(ex, "Failed to release coordinator sweep leader lock.");
                        }
                    }
                }

                if (didWork)
                {
                    currentSweepDelay = minSweepInterval;
                    await _notifier
                        .WaitForWorkAvailableAsync(minSweepInterval, stoppingToken)
                        .ConfigureAwait(false);
                }
                else
                {
                    bool woken = await _notifier
                        .WaitForWorkAvailableSinceAsync(workGenBeforeSweep, currentSweepDelay, stoppingToken)
                        .ConfigureAwait(false);
                    currentSweepDelay = woken
                        ? minSweepInterval
                        : MaguireWorkerHostedService.ComputeNextBackoffDelay(currentSweepDelay, maxSweepInterval);
                }
            }
        }
        catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
        {
        }
    }

    private async ValueTask<bool> TryAutoRebalancePartitionsAsync(DateTimeOffset nowUtc, CancellationToken ct)
    {
        if (_partitionRebalancer is null || _clusterCoordinator is null)
        {
            return false;
        }

        IReadOnlyList<WorkerNodeRecord> workers = await _openControlStore.ListWorkersAsync(ct).ConfigureAwait(false);
        DateTimeOffset staleCutoff = nowUtc - _options.WorkerStaleThreshold;
        ActiveWorkerCandidate[] activeCandidates = workers
            .Where(w => w.State == WorkerState.Active && w.LastSeenUtc >= staleCutoff && w.Incarnation > 0)
            .OrderBy(static w => w.WorkerId.Value, StringComparer.Ordinal)
            .Select(static w => new ActiveWorkerCandidate(w.WorkerId, w.Incarnation, w.Zone))
            .ToArray();

        if (activeCandidates.Length == 0)
        {
            _lastActiveWorkerFingerprint = string.Empty;
            return false;
        }

        string fingerprint = BoundedLoadHrwPartitionBalancer.ComputeWorkerSetFingerprint(activeCandidates);
        _lastActiveWorkerFingerprint = fingerprint;

        IReadOnlyList<PartitionOwnership> currentPartitions = await _clusterCoordinator.GetPartitionsAsync(ct).ConfigureAwait(false);
        bool needsRebalance = BoundedLoadHrwPartitionBalancer.NeedsRebalance(
            _options.PartitionCount,
            activeCandidates,
            currentPartitions,
            nowUtc);

        if (!needsRebalance)
        {
            return false;
        }

        ClusterRebalanceResult result = await _partitionRebalancer.RebalancePartitionsAsync(
            Math.Max(1, _options.PartitionCount),
            _options.LeaseDuration,
            _options.WorkerStaleThreshold,
            ct).ConfigureAwait(false);

        if (result.RebalancedCount > 0)
        {
            _logger.LogInformation(
                "Auto-rebalanced {RebalancedCount} partitions across {ActiveWorkers} active workers (partitionCount={PartitionCount}).",
                result.RebalancedCount,
                result.ActiveWorkerCount,
                result.PartitionCount);
            return true;
        }

        return false;
    }
}
