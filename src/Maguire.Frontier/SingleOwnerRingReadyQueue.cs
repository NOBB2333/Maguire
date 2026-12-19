using System.Numerics;

namespace Maguire.Frontier;

/// <summary>
/// Single-owner power-of-two circular ring ready queue (<c>TECHNICAL-SPEC.md</c> §7.5)
/// avoiding <c>List.RemoveRange</c> and array cloning while providing O(1) enqueue/dequeue batching.
/// </summary>
public sealed class SingleOwnerRingReadyQueue : IReadyQueue, IDisposable
{
    private readonly TaskDescriptor[] _buffer;
    private readonly int _mask;
    private readonly Lock _gate = new();
    private readonly SemaphoreSlim _writeSignal;
    private TaskCompletionSource<bool>? _readWaiter;
    private int _head;
    private int _tail;
    private int _count;
    private bool _completed;
    private long _activeInFlightTasks;
    private long _activeInFlightBytes;

    /// <summary>
    /// Initializes a new <see cref="SingleOwnerRingReadyQueue"/> rounded up to the next power of two (&gt;= 2).
    /// </summary>
    /// <param name="capacity">Minimum requested slot capacity (&gt;= 1).</param>
    /// <param name="maxInFlightTasks">Maximum active in-flight tasks.</param>
    /// <param name="maxInFlightBytes">Maximum active in-flight bytes.</param>
    public SingleOwnerRingReadyQueue(
        int capacity,
        long maxInFlightTasks = 1024,
        long maxInFlightBytes = 64L * 1024 * 1024)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(capacity);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maxInFlightTasks);
        ArgumentOutOfRangeException.ThrowIfNegative(maxInFlightBytes);

        int pow2 = (int)BitOperations.RoundUpToPowerOf2((uint)Math.Max(2, capacity));
        _buffer = new TaskDescriptor[pow2];
        _mask = pow2 - 1;
        _writeSignal = new SemaphoreSlim(pow2, pow2);
        MaxInFlightTasks = maxInFlightTasks;
        MaxInFlightBytes = maxInFlightBytes;
    }

    /// <inheritdoc />
    public int Capacity => _buffer.Length;

    /// <inheritdoc />
    public int Count
    {
        get
        {
            using (_gate.EnterScope())
            {
                return _count;
            }
        }
    }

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
        if (!_writeSignal.Wait(0))
        {
            return false;
        }

        TaskCompletionSource<bool>? toWake;
        using (_gate.EnterScope())
        {
            if (_completed || _count == _buffer.Length)
            {
                _writeSignal.Release();
                return false;
            }

            _buffer[_tail] = descriptor;
            _tail = (_tail + 1) & _mask;
            _count++;
            toWake = _readWaiter;
            _readWaiter = null;
        }

        toWake?.TrySetResult(true);
        return true;
    }

    /// <inheritdoc />
    public async ValueTask EnqueueAsync(TaskDescriptor descriptor, CancellationToken ct = default)
    {
        await _writeSignal.WaitAsync(ct).ConfigureAwait(false);
        TaskCompletionSource<bool>? toWake = null;
        bool enqueued = false;
        try
        {
            using (_gate.EnterScope())
            {
                if (_completed)
                {
                    throw new InvalidOperationException("Cannot enqueue into a completed SingleOwnerRingReadyQueue.");
                }

                _buffer[_tail] = descriptor;
                _tail = (_tail + 1) & _mask;
                _count++;
                enqueued = true;
                toWake = _readWaiter;
                _readWaiter = null;
            }
        }
        finally
        {
            if (!enqueued)
            {
                _writeSignal.Release();
            }
        }

        toWake?.TrySetResult(true);
    }

    /// <inheritdoc />
    public async ValueTask<bool> WaitToReadAsync(CancellationToken ct = default)
    {
        while (true)
        {
            ct.ThrowIfCancellationRequested();

            Task<bool> waitTask;
            using (_gate.EnterScope())
            {
                if (_count > 0)
                {
                    return true;
                }

                if (_completed)
                {
                    return false;
                }

                _readWaiter ??= new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
                waitTask = _readWaiter.Task;
            }

            await waitTask.WaitAsync(ct).ConfigureAwait(false);
        }
    }

    /// <inheritdoc />
    public bool TryDequeue(out TaskDescriptor descriptor)
    {
        using (_gate.EnterScope())
        {
            if (_count == 0)
            {
                descriptor = default;
                return false;
            }

            descriptor = _buffer[_head];
            _buffer[_head] = default;
            _head = (_head + 1) & _mask;
            _count--;
        }

        _writeSignal.Release();
        return true;
    }

    /// <inheritdoc />
    public int DequeueBatch(Span<TaskDescriptor> destination)
    {
        if (destination.IsEmpty)
        {
            return 0;
        }

        int dequeued = 0;
        using (_gate.EnterScope())
        {
            int toTake = Math.Min(destination.Length, _count);
            for (int i = 0; i < toTake; i++)
            {
                destination[i] = _buffer[_head];
                _buffer[_head] = default;
                _head = (_head + 1) & _mask;
            }

            _count -= toTake;
            dequeued = toTake;
        }

        if (dequeued > 0)
        {
            _writeSignal.Release(dequeued);
        }

        return dequeued;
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
    public void Complete()
    {
        TaskCompletionSource<bool>? toWake;
        using (_gate.EnterScope())
        {
            _completed = true;
            toWake = _readWaiter;
            _readWaiter = null;
        }

        toWake?.TrySetResult(false);
    }

    /// <inheritdoc />
    public void Dispose()
    {
        Complete();
        _writeSignal.Dispose();
    }
}
