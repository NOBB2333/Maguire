using System.Threading.Channels;
using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Models;
using Maguire.Abstractions.Ports;

namespace Maguire.Runtime.Execution;

/// <summary>
/// Options controlling <see cref="ResultPipeline"/> bounded channel capacity and byte-budget backpressure.
/// </summary>
public sealed class ResultPipelineOptions
{
    /// <summary>
    /// Gets the maximum number of queued result batches (defaults to 256).
    /// </summary>
    public int MaxQueuedBatches { get; init; } = 256;

    /// <summary>
    /// Gets the maximum total buffered result payload bytes across queued batches (defaults to 16 MiB).
    /// </summary>
    public long MaxQueuedBytes { get; init; } = 16 * 1024 * 1024;

    /// <summary>
    /// Gets the fixed number of pipeline consumer workers (defaults to 1; never spawns per-task <c>Task.Run</c>).
    /// </summary>
    public int ConsumerCount { get; init; } = 1;
}

/// <summary>
/// Independent, bounded result delivery branch draining <see cref="ResultEffect"/> batches to <see cref="IResultSink"/>
/// under <see cref="ResourceStageKind.Storage"/> permits with item and byte-budget backpressure
/// (<c>TECHNICAL-SPEC.md</c> §4.3, <c>03-EXECUTION-AND-STATE.md</c> §3).
/// </summary>
public sealed class ResultPipeline : IAsyncDisposable
{
    private readonly IResultSink _sink;
    private readonly IResourceGovernor _resourceGovernor;
    private readonly ResultPipelineOptions _options;
    private readonly Channel<WorkItem> _channel;
    private readonly Task[] _consumers;
    private readonly CancellationTokenSource _shutdownCts = new();
    private readonly object _byteGate = new();
    private readonly List<TaskCompletionSource<bool>> _byteWaiters = [];
    private long _queuedBytes;
    private int _disposed;

    /// <summary>
    /// Initializes a new <see cref="ResultPipeline"/> and starts its fixed bounded consumer loop(s).
    /// </summary>
    public ResultPipeline(
        IResultSink sink,
        IResourceGovernor resourceGovernor,
        ResultPipelineOptions? options = null)
    {
        ArgumentNullException.ThrowIfNull(sink);
        ArgumentNullException.ThrowIfNull(resourceGovernor);

        _sink = sink;
        _resourceGovernor = resourceGovernor;
        _options = options ?? new ResultPipelineOptions();
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(_options.MaxQueuedBatches);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(_options.MaxQueuedBytes);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(_options.ConsumerCount);

        _channel = Channel.CreateBounded<WorkItem>(new BoundedChannelOptions(_options.MaxQueuedBatches)
        {
            FullMode = BoundedChannelFullMode.Wait,
            SingleWriter = false,
            SingleReader = _options.ConsumerCount == 1,
        });

        _consumers = new Task[_options.ConsumerCount];
        for (int i = 0; i < _consumers.Length; i++)
        {
            _consumers[i] = Task.Run(RunConsumerAsync);
        }
    }

    /// <summary>
    /// Gets the current buffered payload bytes queued inside the pipeline.
    /// </summary>
    public long CurrentQueuedBytes => Volatile.Read(ref _queuedBytes);

    /// <summary>
    /// Submits a batch of <see cref="ResultEffect"/> items through bounded backpressure and awaits sink completion.
    /// </summary>
    public async ValueTask SubmitAsync(
        RunId runId,
        GlobalTaskId taskId,
        IReadOnlyList<ResultEffect> results,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(results);
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        ct.ThrowIfCancellationRequested();

        if (results.Count == 0)
        {
            return;
        }

        long batchBytes = CalculateBatchBytes(results);
        if (batchBytes > _options.MaxQueuedBytes)
        {
            throw new InvalidOperationException(
                $"Result batch size {batchBytes} bytes exceeds ResultPipeline MaxQueuedBytes {_options.MaxQueuedBytes}.");
        }

        await ReserveBytesAsync(batchBytes, ct).ConfigureAwait(false);
        TaskCompletionSource completion = new(TaskCreationOptions.RunContinuationsAsynchronously);
        WorkItem workItem = new(runId, taskId, results, batchBytes, completion, ct);

        try
        {
            await _channel.Writer.WriteAsync(workItem, ct).ConfigureAwait(false);
        }
        catch
        {
            ReleaseBytes(batchBytes);
            throw;
        }

        await completion.Task.ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
        {
            return;
        }

        _channel.Writer.TryComplete();
        _shutdownCts.Cancel();
        NotifyByteWaiters();

        try
        {
            await Task.WhenAll(_consumers).ConfigureAwait(false);
        }
        catch (OperationCanceledException)
        {
            // Expected on shutdown.
        }
        finally
        {
            _shutdownCts.Dispose();
        }
    }

    private async Task RunConsumerAsync()
    {
        await foreach (WorkItem item in _channel.Reader.ReadAllAsync(CancellationToken.None).ConfigureAwait(false))
        {
            try
            {
                if (item.CancellationToken.IsCancellationRequested)
                {
                    item.Completion.TrySetCanceled(item.CancellationToken);
                    continue;
                }

                using CancellationTokenSource linkedCts = CancellationTokenSource.CreateLinkedTokenSource(
                    _shutdownCts.Token,
                    item.CancellationToken);

                ResourceScopeKey storageScope = new(ResourceScopeKind.Worker, $"stage:{ResourceStageKind.Storage}");
                await using IResourcePermit storagePermit = await _resourceGovernor.AcquireStagePermitAsync(
                    ResourceStageKind.Storage,
                    storageScope,
                    item.BatchBytes,
                    linkedCts.Token).ConfigureAwait(false);

                await _sink.WriteBatchAsync(item.RunId, item.TaskId, item.Results, linkedCts.Token)
                    .ConfigureAwait(false);

                item.Completion.TrySetResult();
            }
            catch (OperationCanceledException oce)
            {
                item.Completion.TrySetCanceled(oce.CancellationToken);
            }
            catch (Exception ex)
            {
                item.Completion.TrySetException(ex);
            }
            finally
            {
                ReleaseBytes(item.BatchBytes);
            }
        }
    }

    private async ValueTask ReserveBytesAsync(long batchBytes, CancellationToken ct)
    {
        if (batchBytes == 0)
        {
            return;
        }

        while (true)
        {
            ct.ThrowIfCancellationRequested();
            ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);

            TaskCompletionSource<bool>? waiter = null;
            lock (_byteGate)
            {
                if (_queuedBytes + batchBytes <= _options.MaxQueuedBytes)
                {
                    _queuedBytes += batchBytes;
                    return;
                }

                waiter = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
                _byteWaiters.Add(waiter);
            }

            try
            {
                await waiter.Task.WaitAsync(ct).ConfigureAwait(false);
            }
            finally
            {
                lock (_byteGate)
                {
                    _byteWaiters.Remove(waiter);
                }
            }
        }
    }

    private void ReleaseBytes(long batchBytes)
    {
        if (batchBytes <= 0)
        {
            return;
        }

        lock (_byteGate)
        {
            _queuedBytes = Math.Max(0, _queuedBytes - batchBytes);
        }

        NotifyByteWaiters();
    }

    private void NotifyByteWaiters()
    {
        TaskCompletionSource<bool>[] snapshot;
        lock (_byteGate)
        {
            if (_byteWaiters.Count == 0)
            {
                return;
            }

            snapshot = _byteWaiters.ToArray();
            _byteWaiters.Clear();
        }

        foreach (TaskCompletionSource<bool> waiter in snapshot)
        {
            waiter.TrySetResult(true);
        }
    }

    private static long CalculateBatchBytes(IReadOnlyList<ResultEffect> results)
    {
        long total = 0;
        foreach (ResultEffect result in results)
        {
            total += Math.Max(64, result.PayloadUtf8Json.Length);
        }

        return total;
    }

    private sealed record WorkItem(
        RunId RunId,
        GlobalTaskId TaskId,
        IReadOnlyList<ResultEffect> Results,
        long BatchBytes,
        TaskCompletionSource Completion,
        CancellationToken CancellationToken);
}
