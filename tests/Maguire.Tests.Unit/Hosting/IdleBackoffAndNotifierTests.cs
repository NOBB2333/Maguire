using System.Diagnostics;
using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Lifecycle;
using Maguire.Abstractions.Models;
using Maguire.Abstractions.Ports;
using Maguire.Hosting.Plugins.Loading;
using Maguire.Hosting.Plugins.Registry;
using Maguire.Hosting.Server;
using Maguire.Runtime.Execution;
using Maguire.Runtime.Session;
using Maguire.Scheduling;
using Microsoft.Extensions.Logging.Abstractions;
using Xunit;

namespace Maguire.Tests.Unit.Hosting;

public sealed class IdleBackoffAndNotifierTests
{
    [Fact]
    public void ServerOptions_ExposeExpectedIdleBackoffDefaults()
    {
        MaguireServerOptions options = new();
        Assert.Equal(TimeSpan.FromMilliseconds(15), options.IdlePollInterval);
        Assert.Equal(TimeSpan.FromMilliseconds(500), options.MaxIdlePollInterval);
        Assert.Equal(TimeSpan.FromMilliseconds(50), options.CoordinatorSweepInterval);
        Assert.Equal(TimeSpan.FromMilliseconds(1000), options.MaxCoordinatorIdleSweepInterval);
    }

    [Fact]
    public void ComputeNextBackoffDelay_DoublesAndCapsAtMax()
    {
        TimeSpan max = TimeSpan.FromMilliseconds(500);
        TimeSpan d = TimeSpan.FromMilliseconds(15);

        d = MaguireWorkerHostedService.ComputeNextBackoffDelay(d, max);
        Assert.Equal(TimeSpan.FromMilliseconds(30), d);
        d = MaguireWorkerHostedService.ComputeNextBackoffDelay(d, max);
        Assert.Equal(TimeSpan.FromMilliseconds(60), d);
        d = MaguireWorkerHostedService.ComputeNextBackoffDelay(d, max);
        Assert.Equal(TimeSpan.FromMilliseconds(120), d);
        d = MaguireWorkerHostedService.ComputeNextBackoffDelay(d, max);
        Assert.Equal(TimeSpan.FromMilliseconds(240), d);
        d = MaguireWorkerHostedService.ComputeNextBackoffDelay(d, max);
        Assert.Equal(TimeSpan.FromMilliseconds(480), d);
        d = MaguireWorkerHostedService.ComputeNextBackoffDelay(d, max);
        Assert.Equal(TimeSpan.FromMilliseconds(500), d);
        d = MaguireWorkerHostedService.ComputeNextBackoffDelay(d, max);
        Assert.Equal(TimeSpan.FromMilliseconds(500), d);
    }

    [Fact]
    public async Task RunCompletionNotifier_NotifyWorkAvailable_WakesAllConcurrentWaiters()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        RunCompletionNotifier notifier = new();

        Task<bool> waiter1 = notifier.WaitForWorkAvailableAsync(TimeSpan.FromSeconds(5), ct);
        Task<bool> waiter2 = notifier.WaitForWorkAvailableAsync(TimeSpan.FromSeconds(5), ct);

        await Task.Delay(20, ct);
        Assert.False(waiter1.IsCompleted);
        Assert.False(waiter2.IsCompleted);

        Stopwatch sw = Stopwatch.StartNew();
        notifier.NotifyWorkAvailable();

        bool[] results = await Task.WhenAll(waiter1, waiter2);
        sw.Stop();

        Assert.All(results, Assert.True);
        Assert.True(sw.Elapsed < TimeSpan.FromSeconds(2), $"Expected instant wakeup, took {sw.Elapsed}.");
    }

    [Fact]
    public async Task RunCompletionNotifier_WaitForWorkAvailableAsync_ReturnsFalseOnTimeout()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        RunCompletionNotifier notifier = new();

        bool woken = await notifier.WaitForWorkAvailableAsync(TimeSpan.FromMilliseconds(40), ct);
        Assert.False(woken);
    }

    [Fact]
    public async Task RunCompletionNotifier_NotifyRunUpdated_WakesBothRunWaiterAndGlobalWorkWaiters()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        RunCompletionNotifier notifier = new();
        RunId runId = new(42);

        Task<bool> runWaiter = notifier.WaitForUpdateAsync(runId, TimeSpan.FromSeconds(5), ct).AsTask();
        Task<bool> globalWaiter = notifier.WaitForWorkAvailableAsync(TimeSpan.FromSeconds(5), ct);

        await Task.Delay(20, ct);
        notifier.NotifyRunUpdated(runId);

        Assert.True(await runWaiter);
        Assert.True(await globalWaiter);
    }

    [Fact]
    public async Task RunCompletionNotifier_WaitForWorkAvailableSinceAsync_DoesNotLoseSignal()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        RunCompletionNotifier notifier = new();

        long observedGen = notifier.WorkGeneration;
        notifier.NotifyWorkAvailable();

        bool wokenImmediately = await notifier.WaitForWorkAvailableSinceAsync(observedGen, TimeSpan.FromSeconds(5), ct);
        Assert.True(wokenImmediately);

        long latestGen = notifier.WorkGeneration;
        bool timedOut = await notifier.WaitForWorkAvailableSinceAsync(latestGen, TimeSpan.FromMilliseconds(35), ct);
        Assert.False(timedOut);
    }

    [Fact]
    public async Task CoordinatorHostedService_AdaptiveIdleBackoff_ReducesSweeps_AndWakesImmediately()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        int recoverCalls = 0;
        TaskCompletionSource wokeAfterSignal = new(TaskCreationOptions.RunContinuationsAsynchronously);
        bool waitingForSignal = false;

        CountingFrontierStub frontier = new(() =>
        {
            Interlocked.Increment(ref recoverCalls);
            if (Volatile.Read(ref waitingForSignal))
            {
                wokeAfterSignal.TrySetResult();
            }

            return 0;
        });

        IdleOpenControlStub openControl = new();
        RunCompletionNotifier notifier = new();

        using MaguireCoordinatorHostedService coordinator = new(
            frontier,
            frontier,
            openControl,
            notifier,
            new MaguireServerOptions
            {
                CoordinatorSweepInterval = TimeSpan.FromMilliseconds(20),
                MaxCoordinatorIdleSweepInterval = TimeSpan.FromMilliseconds(600),
            },
            NullLogger<MaguireCoordinatorHostedService>.Instance);

        await coordinator.StartAsync(ct);
        try
        {
            // Over 450ms with fixed 20ms polling we'd see ~22 sweeps.
            // With exponential backoff (20 -> 40 -> 80 -> 160 -> 320), we see ~5 sweeps.
            await Task.Delay(450, ct);
            int callsWhileIdle = Volatile.Read(ref recoverCalls);
            Assert.InRange(callsWhileIdle, 2, 10);

            // Now trigger immediate wakeup during a long backoff interval.
            Volatile.Write(ref waitingForSignal, true);
            Stopwatch sw = Stopwatch.StartNew();
            notifier.NotifyWorkAvailable();
            await wokeAfterSignal.Task.WaitAsync(TimeSpan.FromSeconds(2), ct);
            sw.Stop();

            Assert.True(sw.Elapsed < TimeSpan.FromMilliseconds(200), $"Expected prompt coordinator wakeup, took {sw.Elapsed}.");
        }
        finally
        {
            await coordinator.StopAsync(ct);
        }
    }

    [Fact]
    public async Task CoordinatorHostedService_ResetsSweepDelayWhenWorkPerformed()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        int recoverCalls = 0;

        CountingFrontierStub frontier = new(() =>
        {
            Interlocked.Increment(ref recoverCalls);
            return 1; // Simulate continuous work performed each sweep.
        });

        IdleOpenControlStub openControl = new();
        RunCompletionNotifier notifier = new();

        using MaguireCoordinatorHostedService coordinator = new(
            frontier,
            frontier,
            openControl,
            notifier,
            new MaguireServerOptions
            {
                CoordinatorSweepInterval = TimeSpan.FromMilliseconds(25),
                MaxCoordinatorIdleSweepInterval = TimeSpan.FromMilliseconds(500),
            },
            NullLogger<MaguireCoordinatorHostedService>.Instance);

        await coordinator.StartAsync(ct);
        try
        {
            await Task.Delay(260, ct);
            int callsWhenBusy = Volatile.Read(ref recoverCalls);
            Assert.True(callsWhenBusy >= 5, $"Expected fast sweeps while work is active, got {callsWhenBusy}.");
        }
        finally
        {
            await coordinator.StopAsync(ct);
        }
    }

    [Fact]
    public async Task WorkerHostedService_AdaptiveIdleBackoff_DoesNotDuplicatePluginSync_AndWakesImmediately()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        int watermarkCalls = 0;
        int workerCheckCalls = 0;
        int claimCalls = 0;

        CountingFrontierStub frontier = new(() => 0, () => Interlocked.Increment(ref claimCalls));
        IdleOpenControlStub openControl = new(() => Interlocked.Increment(ref workerCheckCalls));
        IdlePluginRegistryStoreStub registryStore = new(() => Interlocked.Increment(ref watermarkCalls));
        using CollectibleAlcPluginLoader loader = new();
        AuthoritativePluginRegistry pluginRegistry = new(registryStore, loader);
        IdleClusterCoordinatorStub clusterCoordinator = new();
        RunCompletionNotifier notifier = new();
        InMemoryQuotaGrantAuthority quotaAuthority = new();
        ClusterResourceGovernor governor = new(new WorkerIdentity(new WorkerId("w-idle"), 1), quotaAuthority);
        ExecutionEngine engine = new(
            new NoopPackageExecutor(),
            new NoopRequestExecutor(),
            new InMemorySessionManager(),
            governor);

        using MaguireWorkerHostedService worker = new(
            frontier,
            frontier,
            openControl,
            engine,
            pluginRegistry,
            clusterCoordinator,
            notifier,
            new MaguireServerOptions
            {
                WorkerId = "w-idle",
                WorkerIncarnation = 1,
                WorkerConcurrency = 1,
                PartitionCount = 1,
                IdlePollInterval = TimeSpan.FromMilliseconds(15),
                MaxIdlePollInterval = TimeSpan.FromMilliseconds(500),
                TelemetryReportInterval = TimeSpan.FromSeconds(60),
            },
            NullLogger<MaguireWorkerHostedService>.Instance);

        await worker.StartAsync(ct);
        try
        {
            await Task.Delay(500, ct);

            // Startup reconcile calls watermark once; during the first 500ms idle window PluginSyncInterval (1s)
            // has NOT elapsed and idle wakeup must NOT call SyncPluginsIfChangedAsync unconditionally.
            int watermarksAfterIdle = Volatile.Read(ref watermarkCalls);
            Assert.True(watermarksAfterIdle <= 2, $"Expected no per-idle-poll plugin sync, got {watermarksAfterIdle} watermark calls.");

            int workerChecksAfterIdle = Volatile.Read(ref workerCheckCalls);
            Assert.True(workerChecksAfterIdle <= 2, $"Expected relaxed worker state checks, got {workerChecksAfterIdle} calls.");

            // Signal work available and verify the worker executes cleanly without throwing.
            notifier.NotifyWorkAvailable();
            await Task.Delay(80, ct);
            Assert.Equal(0, Volatile.Read(ref claimCalls)); // No loaded plugins => skips claiming.
        }
        finally
        {
            await worker.StopAsync(ct);
        }
    }

    private sealed class CountingFrontierStub(Func<int> onRecover, Action? onClaim = null) : IFrontierStore, IRunStore
    {
        public ValueTask<IReadOnlyList<TaskSubmissionReceipt>> SubmitAsync(RunId runId, IReadOnlyList<TaskSubmissionItem> tasks, CancellationToken ct = default) =>
            ValueTask.FromResult<IReadOnlyList<TaskSubmissionReceipt>>([]);
        public ValueTask<IReadOnlyList<LeasedTask>> ClaimAsync(TaskClaimRequest request, TimeSpan leaseDuration, CancellationToken ct = default)
        {
            onClaim?.Invoke();
            return ValueTask.FromResult<IReadOnlyList<LeasedTask>>([]);
        }
        public ValueTask<IReadOnlyList<LeaseRenewResult>> RenewLeasesAsync(WorkerIdentity worker, IReadOnlyList<LeaseRenewItem> items, TimeSpan leaseExtension, CancellationToken ct = default) =>
            ValueTask.FromResult<IReadOnlyList<LeaseRenewResult>>([]);
        public ValueTask<bool> ReleaseOrFailAsync(GlobalTaskId taskId, AttemptEpoch epoch, AttemptOutcome outcome, CancellationToken ct = default) =>
            ValueTask.FromResult(false);
        public ValueTask<IReadOnlyList<CommitItemResult>> CommitBatchAsync(IReadOnlyList<CommitBatchItem> items, CancellationToken ct = default) =>
            ValueTask.FromResult<IReadOnlyList<CommitItemResult>>([]);
        public ValueTask<TaskQueryRecord?> QueryTaskAsync(GlobalTaskId taskId, CancellationToken ct = default) =>
            ValueTask.FromResult<TaskQueryRecord?>(null);
        public ValueTask<RunProgressSnapshot?> GetRunProgressAsync(RunId runId, CancellationToken ct = default) =>
            ValueTask.FromResult<RunProgressSnapshot?>(null);
        public ValueTask<int> RecoverExpiredLeasesAsync(DateTimeOffset utcNow, int batchSize = 100, CancellationToken ct = default) =>
            ValueTask.FromResult(onRecover());
        public ValueTask<RunRecord> CreateRunAsync(CreateRunRequest request, CancellationToken ct = default) => throw new NotSupportedException();
        public ValueTask<RunRecord> StartRunAsync(RunId runId, string? idempotencyKey = null, CancellationToken ct = default) => throw new NotSupportedException();
        public ValueTask<RunRecord?> GetRunAsync(RunId runId, CancellationToken ct = default) => ValueTask.FromResult<RunRecord?>(null);
        public ValueTask<RunRecord> SealInputAsync(RunId runId, CancellationToken ct = default) => throw new NotSupportedException();
        public ValueTask<PauseBarrierResult> RequestPauseAsync(RunId runId, PauseMode mode, CommandRevision? expectedRevision = null, string? idempotencyKey = null, CancellationToken ct = default) => throw new NotSupportedException();
        public ValueTask<PauseBarrierResult> CompletePauseIfDrainedAsync(RunId runId, CancellationToken ct = default) => throw new NotSupportedException();
        public ValueTask<RunRecord> ResumeRunAsync(RunId runId, CommandRevision? expectedRevision = null, string? idempotencyKey = null, CancellationToken ct = default) => throw new NotSupportedException();
        public ValueTask<RunRecord> CancelRunAsync(RunId runId, CommandRevision? expectedRevision = null, string? idempotencyKey = null, CancellationToken ct = default) => throw new NotSupportedException();
        public ValueTask<RunRecord?> TryFinalizeRunAsync(RunId runId, CancellationToken ct = default) => ValueTask.FromResult<RunRecord?>(null);
        public ValueTask<IReadOnlyList<CommittedResultRecord>> QueryResultsAsync(RunId runId, string? businessKey = null, CancellationToken ct = default) => ValueTask.FromResult<IReadOnlyList<CommittedResultRecord>>([]);
        public ValueTask<IReadOnlyList<TaskAttemptRecord>> QueryAttemptsAsync(GlobalTaskId taskId, CancellationToken ct = default) => ValueTask.FromResult<IReadOnlyList<TaskAttemptRecord>>([]);
    }

    private sealed class IdleOpenControlStub(Action? onGetWorker = null) : IOpenControlStore
    {
        public ValueTask CheckConnectivityAsync(CancellationToken ct = default) => ValueTask.CompletedTask;
        public ValueTask<InvocationRecord> RecordInvocationAsync(InvocationRecord record, CancellationToken ct = default) => throw new NotSupportedException();
        public ValueTask<AtomicInvocationResult> GetOrCreateAtomicInvocationAsync(AtomicInvocationRequest request, CancellationToken ct = default) => throw new NotSupportedException();
        public ValueTask<InvocationRecord?> GetInvocationAsync(InvocationId invocationId, CancellationToken ct = default) => ValueTask.FromResult<InvocationRecord?>(null);
        public ValueTask<InvocationRecord?> GetInvocationByIdempotencyKeyAsync(TenantId tenantId, string idempotencyKey, CancellationToken ct = default) => ValueTask.FromResult<InvocationRecord?>(null);
        public ValueTask<RunRecord?> TryGetRunIdempotencyAsync(TenantId tenantId, string idempotencyKey, string requestBodySha256, CancellationToken ct = default) => ValueTask.FromResult<RunRecord?>(null);
        public ValueTask<AtomicRunResult> GetOrCreateAtomicRunAsync(AtomicRunRequest request, CancellationToken ct = default) => throw new NotSupportedException();
        public ValueTask<long> AppendRunEventAsync(RunId runId, TenantId tenantId, string eventType, ReadOnlyMemory<byte> payloadUtf8Json, CancellationToken ct = default) => ValueTask.FromResult(0L);
        public ValueTask<IReadOnlyList<RunEventRecord>> QueryRunEventsAsync(RunId runId, long afterEventSeq, int limit = 100, CancellationToken ct = default) => ValueTask.FromResult<IReadOnlyList<RunEventRecord>>([]);
        public ValueTask<PagedQueryResult<TaskQueryRecord>> QueryRunTasksPagedAsync(RunId runId, TaskState? state = null, string? businessKey = null, long? cursorTaskId = null, int limit = 50, CancellationToken ct = default) => ValueTask.FromResult(new PagedQueryResult<TaskQueryRecord>([], null, false));
        public ValueTask<IReadOnlyList<TaskQueryRecord>> QueryRunRootTasksAsync(RunId runId, int limit = 5000, CancellationToken ct = default) => ValueTask.FromResult<IReadOnlyList<TaskQueryRecord>>([]);
        public ValueTask<PagedQueryResult<CommittedResultRecord>> QueryRunResultsPagedAsync(RunId runId, string? businessKey = null, long? cursorResultId = null, int limit = 50, CancellationToken ct = default) => ValueTask.FromResult(new PagedQueryResult<CommittedResultRecord>([], null, false));
        public ValueTask<TaskReplayResult> ReplayFailedTaskAsync(GlobalTaskId taskId, string actor, string? reason = null, CancellationToken ct = default) => throw new NotSupportedException();
        public ValueTask<ControlOperationRecord> UpsertControlOperationAsync(ControlOperationRecord record, CancellationToken ct = default) => throw new NotSupportedException();
        public ValueTask<ControlOperationRecord?> GetControlOperationAsync(string operationId, CancellationToken ct = default) => ValueTask.FromResult<ControlOperationRecord?>(null);
        public ValueTask<IReadOnlyList<WorkerNodeRecord>> ListWorkersAsync(CancellationToken ct = default) => ValueTask.FromResult<IReadOnlyList<WorkerNodeRecord>>([]);
        public ValueTask<WorkerNodeRecord?> GetWorkerAsync(WorkerId workerId, CancellationToken ct = default)
        {
            onGetWorker?.Invoke();
            return ValueTask.FromResult<WorkerNodeRecord?>(null);
        }
        public ValueTask<WorkerNodeRecord?> DrainWorkerAsync(WorkerId workerId, CancellationToken ct = default) => ValueTask.FromResult<WorkerNodeRecord?>(null);
        public ValueTask<WorkerNodeRecord?> CompleteWorkerDrainAsync(WorkerId workerId, long incarnation, CancellationToken ct = default) => ValueTask.FromResult<WorkerNodeRecord?>(null);
        public ValueTask<IReadOnlyList<RunRecord>> ListActiveRunsAsync(int limit = 200, CancellationToken ct = default) => ValueTask.FromResult<IReadOnlyList<RunRecord>>([]);
        public ValueTask<IReadOnlyList<RunRecord>> ListActiveRunsKeysetAsync(long afterRunId, int limit = 200, CancellationToken ct = default) => ValueTask.FromResult<IReadOnlyList<RunRecord>>([]);
        public ValueTask<IReadOnlyList<RunRecord>> ListPendingBarrierRunsAsync(CancellationToken ct = default) => ValueTask.FromResult<IReadOnlyList<RunRecord>>([]);
        public ValueTask<IReadOnlyList<TriggerPlanStateRecord>> ListPlansAsync(TenantId? tenantId = null, int limit = 100, CancellationToken ct = default) => ValueTask.FromResult<IReadOnlyList<TriggerPlanStateRecord>>([]);
        public ValueTask<DeliverySubscription?> GetSubscriptionAsync(string subscriptionId, CancellationToken ct = default) => ValueTask.FromResult<DeliverySubscription?>(null);
        public ValueTask<IReadOnlyList<DeliveryAttemptRecord>> ListSubscriptionDeliveriesAsync(string subscriptionId, int limit = 100, CancellationToken ct = default) => ValueTask.FromResult<IReadOnlyList<DeliveryAttemptRecord>>([]);
        public ValueTask<RunsCatalogPage> QueryRunsCatalogAsync(RunsCatalogQuery query, CancellationToken ct = default) => throw new NotSupportedException();
        public ValueTask<RunsSummaryResult> QueryRunsSummaryAsync(RunsSummaryQuery query, CancellationToken ct = default) => throw new NotSupportedException();
        public ValueTask<FailuresCatalogPage> QueryFailuresAsync(FailuresCatalogQuery query, CancellationToken ct = default) => throw new NotSupportedException();
    }

    private sealed class IdlePluginRegistryStoreStub(Action onWatermark) : IPluginRegistryStore
    {
        public ValueTask<PluginVersionRecord> RegisterVersionAsync(PluginVersionRegistration registration, CancellationToken ct = default) => throw new NotSupportedException();
        public ValueTask<PluginVersionRecord> TransitionStateAsync(SpiderVersionId versionId, PluginLifecycleState targetState, string? failureReason = null, long? expectedRevision = null, CancellationToken ct = default) => throw new NotSupportedException();
        public ValueTask<PluginVersionRecord> ActivateVersionAsync(SpiderVersionId versionId, PluginActivationMode mode = PluginActivationMode.GracefulDrain, CancellationToken ct = default) => throw new NotSupportedException();
        public ValueTask<PluginVersionRecord> FreezeVersionAsync(SpiderVersionId versionId, string? reason = null, CancellationToken ct = default) => throw new NotSupportedException();
        public ValueTask<PluginVersionRecord?> GetVersionAsync(SpiderVersionId versionId, CancellationToken ct = default) => ValueTask.FromResult<PluginVersionRecord?>(null);
        public ValueTask<PluginVersionRecord?> ResolveDefaultVersionAsync(SpiderId spiderId, CancellationToken ct = default) => ValueTask.FromResult<PluginVersionRecord?>(null);
        public ValueTask<PluginVersionRecord?> ResolvePinnedVersionAsync(SpiderVersionId versionId, CancellationToken ct = default) => ValueTask.FromResult<PluginVersionRecord?>(null);
        public ValueTask<IReadOnlyList<PluginVersionRecord>> ListVersionsAsync(string? packageId = null, bool includeDevSessions = false, CancellationToken ct = default) => ValueTask.FromResult<IReadOnlyList<PluginVersionRecord>>([]);
        public ValueTask<int> CleanupExpiredDevSessionsAsync(DateTimeOffset utcNow, CancellationToken ct = default) => ValueTask.FromResult(0);
        public ValueTask<(long MaxRevision, int ActiveOrDrainingCount)> GetRegistryRevisionWatermarkAsync(CancellationToken ct = default)
        {
            onWatermark();
            return ValueTask.FromResult((0L, 0));
        }
    }

    private sealed class IdleClusterCoordinatorStub : IClusterCoordinator
    {
        public ValueTask<WorkerState> RegisterWorkerAsync(WorkerIdentity worker, IReadOnlyList<SpiderVersionId> loadedVersions, CancellationToken ct = default, string? zone = null) =>
            ValueTask.FromResult(WorkerState.Active);
        public ValueTask<bool> HeartbeatAsync(WorkerIdentity worker, long telemetrySequence, CancellationToken ct = default) =>
            ValueTask.FromResult(true);
        public ValueTask<PartitionOwnership?> AcquirePartitionAsync(PartitionId partitionId, WorkerIdentity worker, TimeSpan leaseDuration, CancellationToken ct = default) =>
            ValueTask.FromResult<PartitionOwnership?>(new PartitionOwnership(partitionId, worker.WorkerId, new OwnerEpoch(1), DateTimeOffset.UtcNow.Add(leaseDuration), RebalancePhase.Active));
        public ValueTask<PartitionOwnership?> RenewPartitionAsync(PartitionId partitionId, WorkerIdentity worker, OwnerEpoch expectedEpoch, TimeSpan leaseDuration, CancellationToken ct = default) =>
            ValueTask.FromResult<PartitionOwnership?>(new PartitionOwnership(partitionId, worker.WorkerId, expectedEpoch, DateTimeOffset.UtcNow.Add(leaseDuration), RebalancePhase.Active));
        public ValueTask<IReadOnlyList<PartitionOwnership>> GetPartitionsAsync(CancellationToken ct = default) =>
            ValueTask.FromResult<IReadOnlyList<PartitionOwnership>>([]);
    }

    private sealed class NoopPackageExecutor : ISpiderPackageExecutor
    {
        public async IAsyncEnumerable<RequestSpec> SeedAsync(SpiderSeedExecutionRequest request, [System.Runtime.CompilerServices.EnumeratorCancellation] CancellationToken ct = default)
        {
            await Task.CompletedTask;
            yield break;
        }
        public ValueTask<SpiderExecutionResult> ExecuteOperationAsync(SpiderExecutionRequest request, CancellationToken ct = default) =>
            throw new NotSupportedException();
        public ValueTask<TaskEffects> ExecuteHandlerAsync(SpiderExecutionRequest request, TransportResponse response, CancellationToken ct = default) =>
            throw new NotSupportedException();
    }

    private sealed class NoopRequestExecutor : IRequestExecutor
    {
        public ValueTask<TransportResponse> ExecuteAsync(RequestExecutionContext context, RequestSpec request, CancellationToken ct = default) =>
            throw new NotSupportedException();
        public ValueTask<TransportResponse> ExecuteAsync(RequestExecutionContext context, RequestTarget target, Action<IPostAdmissionRequestBuilder> configureAfterAdmission, CancellationToken ct = default) =>
            throw new NotSupportedException();
    }
}
