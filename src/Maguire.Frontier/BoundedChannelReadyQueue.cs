using System.Threading.Channels;

namespace Maguire.Frontier;

/// <summary>
/// MPMC bounded <see cref="Channel{T}"/> ready queue with independent active in-flight task and byte budgets
/// (<c>TECHNICAL-SPEC.md</c> §7.5). Dequeuing immediately releases the channel slot.
/// </summary>
public sealed class BoundedChannelReadyQueue : IReadyQueue
{
    private readonly Channel<TaskDescriptor> _channel;
    private int _queuedCount;
    private long _activeInFlightTasks;
    private long _activeInFlightBytes;

    /// <summary>
    /// Initializes a new <see cref="BoundedChannelReadyQueue"/>.
    /// </summary>
    /// <param name="capacity">Hard bounded queue slot capacity (&gt;= 1).</param>
    /// <param name="maxInFlightTasks">Maximum independent active in-flight tasks (&gt;= 1).</param>
    /// <param name="maxInFlightBytes">Maximum independent active in-flight bytes (&gt;= 0).</param>
    /// <param name="singleReader">Optional channel single-reader optimization hint.</param>
    /// <param name="singleWriter">Optional channel single-writer optimization hint.</param>
    public BoundedChannelReadyQueue(
        int capacity,
        long maxInFlightTasks = 1024,
        long maxInFlightBytes = 64L * 1024 * 1024,
        bool singleReader = false,
        bool singleWriter = false)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(capacity);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maxInFlightTasks);
        ArgumentOutOfRangeException.ThrowIfNegative(maxInFlightBytes);

        Capacity = capacity;
        MaxInFlightTasks = maxInFlightTasks;
        MaxInFlightBytes = maxInFlightBytes;

        _channel = Channel.CreateBounded<TaskDescriptor>(new BoundedChannelOptions(capacity)
        {
            SingleReader = singleReader,
            SingleWriter = singleWriter,
            AllowSynchronousContinuations = false,
            FullMode = BoundedChannelFullMode.Wait,
        });
    }

    /// <inheritdoc />
    public int Capacity { get; }

    /// <inheritdoc />
    public int Count => Math.Max(0, Volatile.Read(ref _queuedCount));

    /// <inheritdoc />
    public long MaxInFlightTasks { get; }

    /// <inheritdoc />
    public long MaxInFlightBytes { get; }

    /// <inheritdoc />
    public long ActiveInFlightTasks => Interlocked.Read(ref _activeInFlightTasks);

    /// <inheritdoc />
    public long ActiveInFlightBytes => Interlocked.Read(ref _activeInFlightBytes);

    /// <inheritdoc />
    public bool TryEnqueue(in TaskDescriptor descriptor)
    {
        if (!_channel.Writer.TryWrite(descriptor))
        {
            return false;
        }

        Interlocked.Increment(ref _queuedCount);
        return true;
    }

    /// <inheritdoc />
    public async ValueTask EnqueueAsync(TaskDescriptor descriptor, CancellationToken ct = default)
    {
        await _channel.Writer.WriteAsync(descriptor, ct).ConfigureAwait(false);
        Interlocked.Increment(ref _queuedCount);
    }

    /// <inheritdoc />
    public ValueTask<bool> WaitToReadAsync(CancellationToken ct = default) =>
        _channel.Reader.WaitToReadAsync(ct);

    /// <inheritdoc />
    public bool TryDequeue(out TaskDescriptor descriptor)
    {
        if (!_channel.Reader.TryRead(out descriptor))
        {
            return false;
        }

        Interlocked.Decrement(ref _queuedCount);
        return true;
    }

    /// <inheritdoc />
    public int DequeueBatch(Span<TaskDescriptor> destination)
    {
        int count = 0;
        while (count < destination.Length && _channel.Reader.TryRead(out TaskDescriptor item))
        {
            destination[count++] = item;
        }

        if (count > 0)
        {
            Interlocked.Add(ref _queuedCount, -count);
        }

        return count;
    }

    /// <inheritdoc />
    public bool TryAcquireInFlightBudget(long estimatedBytes)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(estimatedBytes);

        while (true)
        {
            long currentTasks = Interlocked.Read(ref _activeInFlightTasks);
            if (currentTasks >= MaxInFlightTasks)
            {
                return false;
            }

            if (Interlocked.CompareExchange(ref _activeInFlightTasks, currentTasks + 1, currentTasks) == currentTasks)
            {
                break;
            }
        }

        while (true)
        {
            long currentBytes = Interlocked.Read(ref _activeInFlightBytes);
            if (currentBytes + estimatedBytes > MaxInFlightBytes)
            {
                Interlocked.Decrement(ref _activeInFlightTasks);
                return false;
            }

            if (Interlocked.CompareExchange(ref _activeInFlightBytes, currentBytes + estimatedBytes, currentBytes) == currentBytes)
            {
                return true;
            }
        }
    }

    /// <inheritdoc />
    public void ReleaseInFlightBudget(long estimatedBytes)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(estimatedBytes);

        if (estimatedBytes > 0)
        {
            DecrementClampedAtZero(ref _activeInFlightBytes, estimatedBytes);
        }

        DecrementClampedAtZero(ref _activeInFlightTasks, 1);
    }

    private static void DecrementClampedAtZero(ref long location, long amount)
    {
        while (true)
        {
            long current = Volatile.Read(ref location);
            if (current <= 0)
            {
                return;
            }

            long next = current > amount ? current - amount : 0;
            if (Interlocked.CompareExchange(ref location, next, current) == current)
            {
                return;
            }
        }
    }

    /// <inheritdoc />
    public void Complete() => _channel.Writer.TryComplete();
}
