namespace Maguire.Frontier;

/// <summary>
/// Bounded L1 hot ready queue contract (<c>TECHNICAL-SPEC.md</c> §7.5, §8.2).
/// Dequeuing immediately releases the queue slot while independent active in-flight task/byte budgets
/// prevent long-running downloads from pinning batch buffers or expanding L1 with L2 backlog growth.
/// </summary>
public interface IReadyQueue
{
    /// <summary>
    /// Gets the hard queue slot capacity.
    /// </summary>
    int Capacity { get; }

    /// <summary>
    /// Gets the approximate number of descriptors currently queued.
    /// </summary>
    int Count { get; }

    /// <summary>
    /// Gets the configured maximum active in-flight task budget.
    /// </summary>
    long MaxInFlightTasks { get; }

    /// <summary>
    /// Gets the configured maximum active in-flight byte budget.
    /// </summary>
    long MaxInFlightBytes { get; }

    /// <summary>
    /// Gets the current active in-flight task count.
    /// </summary>
    long ActiveInFlightTasks { get; }

    /// <summary>
    /// Gets the current active in-flight byte usage.
    /// </summary>
    long ActiveInFlightBytes { get; }

    /// <summary>
    /// Attempts to enqueue <paramref name="descriptor"/> without blocking.
    /// </summary>
    bool TryEnqueue(in TaskDescriptor descriptor);

    /// <summary>
    /// Asynchronously enqueues <paramref name="descriptor"/>, applying backpressure when full.
    /// </summary>
    ValueTask EnqueueAsync(TaskDescriptor descriptor, CancellationToken ct = default);

    /// <summary>
    /// Asynchronously waits until at least one descriptor is available or the queue completes.
    /// </summary>
    ValueTask<bool> WaitToReadAsync(CancellationToken ct = default);

    /// <summary>
    /// Attempts to dequeue a single descriptor and immediately frees its queue slot.
    /// </summary>
    bool TryDequeue(out TaskDescriptor descriptor);

    /// <summary>
    /// Dequeues up to <paramref name="destination"/> length descriptors in FIFO order without intermediate allocations.
    /// </summary>
    int DequeueBatch(Span<TaskDescriptor> destination);

    /// <summary>
    /// Attempts to reserve an independent active in-flight task and byte budget for an executing item.
    /// </summary>
    bool TryAcquireInFlightBudget(long estimatedBytes);

    /// <summary>
    /// Releases a previously acquired active in-flight task and byte budget.
    /// </summary>
    void ReleaseInFlightBudget(long estimatedBytes);

    /// <summary>
    /// Marks the queue as completed so no further descriptors can be enqueued.
    /// </summary>
    void Complete();
}
