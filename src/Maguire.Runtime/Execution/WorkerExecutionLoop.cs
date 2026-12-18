using System.Collections.Concurrent;
using System.Threading.Channels;
using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Lifecycle;
using Maguire.Abstractions.Models;
using Maguire.Abstractions.Ports;

namespace Maguire.Runtime.Execution;

/// <summary>
/// Configuration options for <see cref="WorkerExecutionLoop"/>.
/// </summary>
public sealed class WorkerExecutionLoopOptions
{
    /// <summary>
    /// Gets the fixed number of concurrent worker slots (defaults to <c>8</c>).
    /// </summary>
    public int WorkerConcurrency { get; init; } = 8;

    /// <summary>
    /// Gets the maximum number of tasks claimed per database batch (defaults to <c>16</c>).
    /// </summary>
    public int ClaimBatchSize { get; init; } = 16;

    /// <summary>
    /// Gets the logical partition polled by this worker loop (defaults to partition <c>0</c>).
    /// </summary>
    public PartitionId PartitionId { get; init; } = new(0);

    /// <summary>
    /// Gets the authoritative task lease duration (defaults to <c>60s</c>).
    /// </summary>
    public TimeSpan LeaseDuration { get; init; } = TimeSpan.FromSeconds(60);

    /// <summary>
    /// Gets the shared lease renewal heartbeat interval (defaults to <c>20s</c>).
    /// </summary>
    public TimeSpan LeaseRenewInterval { get; init; } = TimeSpan.FromSeconds(20);

    /// <summary>
    /// Gets the idle poll interval when no ready tasks are available (defaults to <c>20ms</c>).
    /// </summary>
    public TimeSpan IdlePollInterval { get; init; } = TimeSpan.FromMilliseconds(20);

    /// <summary>
    /// Gets an optional filter of <see cref="TaskKind"/> values supported by this worker.
    /// </summary>
    public IReadOnlyList<TaskKind>? AllowedKinds { get; init; }

    /// <summary>
    /// Gets an optional diagnostic callback invoked when an unhandled exception escapes a worker slot.
    /// </summary>
    public Action<Exception>? OnUnhandledSlotException { get; init; }
}

/// <summary>
/// Bounded multi-task worker execution loop driving <see cref="IFrontierStore"/> claims,
/// <see cref="ExecutionEngine"/> execution, shared periodic lease renewal, and atomic fan-out commits
/// without spawning per-task <c>Task.Run</c> or per-task <see cref="Timer"/> instances
/// (<c>TECHNICAL-SPEC.md</c> §5.1–5.2, §7.5, §8.1).
/// </summary>
public sealed class WorkerExecutionLoop
{
    private readonly IFrontierStore _frontierStore;
    private readonly IRunStore _runStore;
    private readonly ExecutionEngine _executionEngine;
    private readonly WorkerIdentity _workerIdentity;
    private readonly WorkerExecutionLoopOptions _options;
    private readonly Action<Exception>? _onUnhandledSlotException;
    private long _unhandledSlotExceptions;

    /// <summary>
    /// Initializes a new <see cref="WorkerExecutionLoop"/>.
    /// </summary>
    public WorkerExecutionLoop(
        IFrontierStore frontierStore,
        IRunStore runStore,
        ExecutionEngine executionEngine,
        WorkerIdentity? workerIdentity = null,
        WorkerExecutionLoopOptions? options = null,
        Action<Exception>? onUnhandledSlotException = null)
    {
        ArgumentNullException.ThrowIfNull(frontierStore);
        ArgumentNullException.ThrowIfNull(runStore);
        ArgumentNullException.ThrowIfNull(executionEngine);

        _frontierStore = frontierStore;
        _runStore = runStore;
        _executionEngine = executionEngine;
        _workerIdentity = workerIdentity ?? new WorkerIdentity(new WorkerId("worker-loop"), 1);
        _options = options ?? new WorkerExecutionLoopOptions();
        _onUnhandledSlotException = onUnhandledSlotException ?? _options.OnUnhandledSlotException;

        if (_options.WorkerConcurrency <= 0)
        {
            throw new ArgumentOutOfRangeException(nameof(options), "WorkerConcurrency must be positive.");
        }

        if (_options.ClaimBatchSize <= 0)
        {
            throw new ArgumentOutOfRangeException(nameof(options), "ClaimBatchSize must be positive.");
        }
    }

    /// <summary>
    /// Gets the total number of unhandled non-cancellation exceptions caught inside worker execution slots.
    /// </summary>
    public long UnhandledSlotExceptions => Interlocked.Read(ref _unhandledSlotExceptions);

    /// <summary>
    /// Runs bounded worker slots and a shared lease-renewal loop until <paramref name="runId"/>
    /// reaches a terminal <see cref="RunState"/> (only finalizing finite runs once <c>IsInputSealed == true</c>
    /// and all active/ready/retry tasks have drained).
    /// </summary>
    public async ValueTask<RunRecord> RunUntilCompletedAsync(
        RunId runId,
        CancellationToken ct = default)
    {
        int localCapacity = Math.Max(_options.WorkerConcurrency * 2, _options.ClaimBatchSize);
        Channel<QueuedLease> workChannel = Channel.CreateBounded<QueuedLease>(new BoundedChannelOptions(localCapacity)
        {
            SingleReader = false,
            SingleWriter = true,
            AllowSynchronousContinuations = false,
            FullMode = BoundedChannelFullMode.Wait,
        });

        ConcurrentDictionary<GlobalTaskId, AttemptEpoch> activeLeases = new();
        using SemaphoreSlim slotReleasedSignal = new(0, int.MaxValue);
        using CancellationTokenSource loopCts = CancellationTokenSource.CreateLinkedTokenSource(ct);
        int inflightOrQueued = 0;

        Task[] workerTasks = new Task[_options.WorkerConcurrency];
        for (int i = 0; i < workerTasks.Length; i++)
        {
            workerTasks[i] = RunWorkerSlotAsync(
                runId,
                workChannel.Reader,
                activeLeases,
                () =>
                {
                    Interlocked.Decrement(ref inflightOrQueued);
                    slotReleasedSignal.Release();
                },
                loopCts.Token);
        }

        Task renewalTask = RunSharedLeaseRenewalAsync(activeLeases, loopCts.Token);

        try
        {
            DateTimeOffset nextRecoveryAt = DateTimeOffset.UtcNow + _options.LeaseDuration / 3;
            while (true)
            {
                ct.ThrowIfCancellationRequested();

                RunRecord run = await _runStore.GetRunAsync(runId, ct).ConfigureAwait(false)
                    ?? throw new InvalidOperationException($"Run {runId} does not exist.");

                if (RunStateMachine.IsTerminal(run.State))
                {
                    return run;
                }

                if (DateTimeOffset.UtcNow >= nextRecoveryAt)
                {
                    await _frontierStore.RecoverExpiredLeasesAsync(DateTimeOffset.UtcNow, _options.ClaimBatchSize, ct)
                        .ConfigureAwait(false);
                    nextRecoveryAt = DateTimeOffset.UtcNow + _options.LeaseDuration / 3;
                }

                int availableSlots = localCapacity - Volatile.Read(ref inflightOrQueued);
                if (run.State == RunState.Running && availableSlots > 0)
                {
                    int requestBatch = Math.Min(_options.ClaimBatchSize, availableSlots);
                    IReadOnlyList<LeasedTask> claimed = await _frontierStore.ClaimAsync(
                        new TaskClaimRequest(_options.PartitionId, _workerIdentity, requestBatch, _options.AllowedKinds, runId),
                        _options.LeaseDuration,
                        ct).ConfigureAwait(false);

                    if (claimed.Count > 0)
                    {
                        foreach (LeasedTask task in claimed)
                        {
                            activeLeases[task.TaskId] = task.AttemptEpoch;
                            Interlocked.Increment(ref inflightOrQueued);
                            await workChannel.Writer.WriteAsync(
                                new QueuedLease(task, task.RunId ?? runId, task.RunGeneration ?? run.Generation),
                                ct).ConfigureAwait(false);
                        }

                        continue;
                    }
                }

                if (Volatile.Read(ref inflightOrQueued) == 0)
                {
                    // Promote any due RetryWait tasks before checking finalization.
                    await _frontierStore.RecoverExpiredLeasesAsync(DateTimeOffset.UtcNow, _options.ClaimBatchSize, ct)
                        .ConfigureAwait(false);

                    if (run.IsInputSealed && run.State == RunState.Running)
                    {
                        RunRecord? finalized = await _runStore.TryFinalizeRunAsync(runId, ct).ConfigureAwait(false);
                        if (finalized is not null)
                        {
                            return finalized;
                        }
                    }

                    await Task.Delay(_options.IdlePollInterval, ct).ConfigureAwait(false);
                }
                else
                {
                    await slotReleasedSignal.WaitAsync(_options.IdlePollInterval, ct).ConfigureAwait(false);
                }
            }
        }
        finally
        {
            workChannel.Writer.TryComplete();
            await loopCts.CancelAsync().ConfigureAwait(false);

            try
            {
                await Task.WhenAll(workerTasks).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (!ct.IsCancellationRequested)
            {
            }

            try
            {
                await renewalTask.ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
            }
        }
    }

    /// <summary>
    /// Runs bounded worker slots and a shared lease-renewal loop across all partitions/Runs until every Run
    /// in <paramref name="runIds"/> reaches a terminal <see cref="RunState"/>.
    /// </summary>
    public async ValueTask<IReadOnlyList<RunRecord>> RunUntilAllCompletedAsync(
        IReadOnlyList<RunId> runIds,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(runIds);
        if (runIds.Count == 0)
        {
            return Array.Empty<RunRecord>();
        }

        int localCapacity = Math.Max(_options.WorkerConcurrency * 2, _options.ClaimBatchSize);
        Channel<QueuedLease> workChannel = Channel.CreateBounded<QueuedLease>(new BoundedChannelOptions(localCapacity)
        {
            SingleReader = false,
            SingleWriter = true,
            AllowSynchronousContinuations = false,
            FullMode = BoundedChannelFullMode.Wait,
        });

        ConcurrentDictionary<GlobalTaskId, AttemptEpoch> activeLeases = new();
        using SemaphoreSlim slotReleasedSignal = new(0, int.MaxValue);
        using CancellationTokenSource loopCts = CancellationTokenSource.CreateLinkedTokenSource(ct);
        int inflightOrQueued = 0;

        Task[] workerTasks = new Task[_options.WorkerConcurrency];
        for (int i = 0; i < workerTasks.Length; i++)
        {
            workerTasks[i] = RunWorkerSlotAsync(
                fallbackRunId: null,
                workChannel.Reader,
                activeLeases,
                () =>
                {
                    Interlocked.Decrement(ref inflightOrQueued);
                    slotReleasedSignal.Release();
                },
                loopCts.Token);
        }

        Task renewalTask = RunSharedLeaseRenewalAsync(activeLeases, loopCts.Token);
        Dictionary<long, RunRecord> completed = new();

        try
        {
            DateTimeOffset nextRecoveryAt = DateTimeOffset.UtcNow + _options.LeaseDuration / 3;
            while (true)
            {
                ct.ThrowIfCancellationRequested();

                bool anyRunning = false;
                foreach (RunId rid in runIds)
                {
                    if (completed.ContainsKey(rid.Value))
                    {
                        continue;
                    }

                    RunRecord run = await _runStore.GetRunAsync(rid, ct).ConfigureAwait(false)
                        ?? throw new InvalidOperationException($"Run {rid} does not exist.");

                    if (RunStateMachine.IsTerminal(run.State))
                    {
                        completed[rid.Value] = run;
                        continue;
                    }

                    if (run.State == RunState.Running)
                    {
                        anyRunning = true;
                    }
                }

                if (completed.Count == runIds.Count)
                {
                    return runIds.Select(id => completed[id.Value]).ToArray();
                }

                if (DateTimeOffset.UtcNow >= nextRecoveryAt)
                {
                    await _frontierStore.RecoverExpiredLeasesAsync(DateTimeOffset.UtcNow, _options.ClaimBatchSize, ct)
                        .ConfigureAwait(false);
                    nextRecoveryAt = DateTimeOffset.UtcNow + _options.LeaseDuration / 3;
                }

                int availableSlots = localCapacity - Volatile.Read(ref inflightOrQueued);
                if (anyRunning && availableSlots > 0)
                {
                    int requestBatch = Math.Min(_options.ClaimBatchSize, availableSlots);
                    IReadOnlyList<LeasedTask> claimed = await _frontierStore.ClaimAsync(
                        new TaskClaimRequest(_options.PartitionId, _workerIdentity, requestBatch, _options.AllowedKinds),
                        _options.LeaseDuration,
                        ct).ConfigureAwait(false);

                    if (claimed.Count > 0)
                    {
                        foreach (LeasedTask task in claimed)
                        {
                            RunId taskRunId = task.RunId ?? runIds[0];
                            RunGeneration taskGen = task.RunGeneration ?? RunGeneration.Initial;
                            activeLeases[task.TaskId] = task.AttemptEpoch;
                            Interlocked.Increment(ref inflightOrQueued);
                            await workChannel.Writer.WriteAsync(new QueuedLease(task, taskRunId, taskGen), ct)
                                .ConfigureAwait(false);
                        }

                        continue;
                    }
                }

                if (Volatile.Read(ref inflightOrQueued) == 0)
                {
                    await _frontierStore.RecoverExpiredLeasesAsync(DateTimeOffset.UtcNow, _options.ClaimBatchSize, ct)
                        .ConfigureAwait(false);

                    foreach (RunId rid in runIds)
                    {
                        if (completed.ContainsKey(rid.Value))
                        {
                            continue;
                        }

                        RunRecord? run = await _runStore.GetRunAsync(rid, ct).ConfigureAwait(false);
                        if (run is not null && run.IsInputSealed && run.State == RunState.Running)
                        {
                            RunRecord? finalized = await _runStore.TryFinalizeRunAsync(rid, ct).ConfigureAwait(false);
                            if (finalized is not null)
                            {
                                completed[rid.Value] = finalized;
                            }
                        }
                    }

                    if (completed.Count == runIds.Count)
                    {
                        return runIds.Select(id => completed[id.Value]).ToArray();
                    }

                    await Task.Delay(_options.IdlePollInterval, ct).ConfigureAwait(false);
                }
                else
                {
                    await slotReleasedSignal.WaitAsync(_options.IdlePollInterval, ct).ConfigureAwait(false);
                }
            }
        }
        finally
        {
            workChannel.Writer.TryComplete();
            await loopCts.CancelAsync().ConfigureAwait(false);

            try
            {
                await Task.WhenAll(workerTasks).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (!ct.IsCancellationRequested)
            {
            }

            try
            {
                await renewalTask.ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
            }
        }
    }

    private async Task RunWorkerSlotAsync(
        RunId? fallbackRunId,
        ChannelReader<QueuedLease> reader,
        ConcurrentDictionary<GlobalTaskId, AttemptEpoch> activeLeases,
        Action onItemCompleted,
        CancellationToken ct)
    {
        try
        {
            while (await reader.WaitToReadAsync(ct).ConfigureAwait(false))
            {
                while (reader.TryRead(out QueuedLease item))
                {
                    try
                    {
                        RunId effectiveRunId = item.RunId;
                        if (effectiveRunId.Value <= 0 && fallbackRunId.HasValue)
                        {
                            effectiveRunId = fallbackRunId.Value;
                        }

                        await _executionEngine
                            .ExecuteWithCommitAsync(
                                effectiveRunId,
                                item.Task,
                                item.ClaimedGeneration,
                                async (commitItem, commitCt) =>
                                {
                                    activeLeases.TryRemove(item.Task.TaskId, out _);
                                    IReadOnlyList<CommitItemResult> results = await _frontierStore
                                        .CommitBatchAsync([commitItem], commitCt)
                                        .ConfigureAwait(false);
                                    return results.Count > 0
                                        ? results[0]
                                        : new CommitItemResult(commitItem.TaskId, commitItem.AttemptEpoch, false, "No commit result returned.");
                                },
                                ct)
                            .ConfigureAwait(false);
                    }
                    catch (OperationCanceledException) when (ct.IsCancellationRequested)
                    {
                        return;
                    }
                    catch (Exception ex)
                    {
                        // Never allow a single unhandled task exception to kill a worker slot and starve the bounded channel.
                        Interlocked.Increment(ref _unhandledSlotExceptions);
                        try
                        {
                            _onUnhandledSlotException?.Invoke(ex);
                        }
                        catch
                        {
                        }
                    }
                    finally
                    {
                        activeLeases.TryRemove(item.Task.TaskId, out _);
                        onItemCompleted();
                    }
                }
            }
        }
        catch (OperationCanceledException)
        {
        }
    }

    private async Task RunSharedLeaseRenewalAsync(
        ConcurrentDictionary<GlobalTaskId, AttemptEpoch> activeLeases,
        CancellationToken ct)
    {
        TimeSpan interval = _options.LeaseRenewInterval > TimeSpan.Zero
            ? _options.LeaseRenewInterval
            : TimeSpan.FromSeconds(10);

        using PeriodicTimer timer = new(interval);
        try
        {
            while (await timer.WaitForNextTickAsync(ct).ConfigureAwait(false))
            {
                if (activeLeases.IsEmpty)
                {
                    continue;
                }

                List<LeaseRenewItem> batch = [];
                foreach (KeyValuePair<GlobalTaskId, AttemptEpoch> kv in activeLeases)
                {
                    batch.Add(new LeaseRenewItem(kv.Key, kv.Value));
                }

                if (batch.Count > 0)
                {
                    await _frontierStore.RenewLeasesAsync(_workerIdentity, batch, _options.LeaseDuration, ct)
                        .ConfigureAwait(false);
                }
            }
        }
        catch (OperationCanceledException)
        {
        }
    }

    private readonly record struct QueuedLease(LeasedTask Task, RunId RunId, RunGeneration ClaimedGeneration);
}
