using System.Diagnostics.CodeAnalysis;

namespace Maguire.Abstractions.Identifiers;

/// <summary>
/// Generation-fenced handle referencing a reusable slot in a <see cref="SlotPool{T}"/>.
/// </summary>
public readonly record struct SlotHandle
{
    /// <summary>
    /// Initializes a new <see cref="SlotHandle"/>.
    /// </summary>
    /// <param name="index">Zero-based slot index.</param>
    /// <param name="generation">Non-zero slot generation.</param>
    public SlotHandle(int index, uint generation)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(index);
        if (generation == 0)
        {
            throw new ArgumentOutOfRangeException(nameof(generation), "Slot generation must be non-zero.");
        }

        Index = index;
        Generation = generation;
    }

    /// <summary>
    /// Gets the zero-based slot index.
    /// </summary>
    public int Index { get; }

    /// <summary>
    /// Gets the non-zero slot generation.
    /// </summary>
    public uint Generation { get; }

    /// <summary>
    /// Gets a value indicating whether this handle is structurally non-default.
    /// </summary>
    public bool IsValid => Index >= 0 && Generation != 0;
}

/// <summary>
/// Bounded, thread-safe slot pool implementing generation fencing to prevent ABA corruption (R17).
/// </summary>
/// <typeparam name="T">The slot payload type.</typeparam>
public sealed class SlotPool<T>
{
    private readonly Lock _gate = new();
    private readonly SlotEntry[] _entries;
    private readonly int[] _freeIndices;
    private int _freeCount;
    private int _activeCount;

    /// <summary>
    /// Initializes a new bounded <see cref="SlotPool{T}"/>.
    /// </summary>
    /// <param name="capacity">Maximum concurrent slots (<c>&gt; 0</c>).</param>
    public SlotPool(int capacity)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(capacity);
        Capacity = capacity;
        _entries = new SlotEntry[capacity];
        _freeIndices = new int[capacity];

        for (int i = 0; i < capacity; i++)
        {
            _entries[i].Generation = 1;
            _freeIndices[i] = capacity - 1 - i;
        }

        _freeCount = capacity;
    }

    /// <summary>
    /// Gets the fixed slot capacity of this pool.
    /// </summary>
    public int Capacity { get; }

    /// <summary>
    /// Gets the current number of occupied slots.
    /// </summary>
    public int ActiveCount
    {
        get
        {
            using (_gate.EnterScope())
            {
                return _activeCount;
            }
        }
    }

    /// <summary>
    /// Attempts to acquire a free slot and initialize it with <paramref name="initialValue"/>.
    /// </summary>
    /// <param name="initialValue">The initial value stored in the acquired slot.</param>
    /// <param name="handle">The generation-fenced handle if acquisition succeeded.</param>
    /// <returns><see langword="true"/> if a slot was acquired; <see langword="false"/> if the pool is full.</returns>
    public bool TryAcquire(T initialValue, out SlotHandle handle)
    {
        using (_gate.EnterScope())
        {
            if (_freeCount == 0)
            {
                handle = default;
                return false;
            }

            int index = _freeIndices[--_freeCount];
            ref SlotEntry entry = ref _entries[index];
            entry.Occupied = true;
            entry.Value = initialValue;
            _activeCount++;
            handle = new SlotHandle(index, entry.Generation);
            return true;
        }
    }

    /// <summary>
    /// Attempts to read the value referenced by <paramref name="handle"/> if the generation fence matches.
    /// </summary>
    /// <param name="handle">The slot handle.</param>
    /// <param name="value">The current slot value when valid.</param>
    /// <returns><see langword="true"/> if the slot is occupied and generation matches; otherwise <see langword="false"/>.</returns>
    public bool TryGet(SlotHandle handle, [MaybeNullWhen(false)] out T value)
    {
        if (!IsHandleInRange(handle))
        {
            value = default;
            return false;
        }

        using (_gate.EnterScope())
        {
            ref SlotEntry entry = ref _entries[handle.Index];
            if (!entry.Occupied || entry.Generation != handle.Generation)
            {
                value = default;
                return false;
            }

            value = entry.Value!;
            return true;
        }
    }

    /// <summary>
    /// Attempts to overwrite the slot referenced by <paramref name="handle"/> only if the generation fence matches.
    /// </summary>
    /// <param name="handle">The slot handle.</param>
    /// <param name="value">The updated value.</param>
    /// <returns><see langword="true"/> if written; <see langword="false"/> if the handle is stale or invalid.</returns>
    public bool TryWrite(SlotHandle handle, T value)
    {
        if (!IsHandleInRange(handle))
        {
            return false;
        }

        using (_gate.EnterScope())
        {
            ref SlotEntry entry = ref _entries[handle.Index];
            if (!entry.Occupied || entry.Generation != handle.Generation)
            {
                return false;
            }

            entry.Value = value;
            return true;
        }
    }

    /// <summary>
    /// Attempts to release the slot referenced by <paramref name="handle"/>, clearing its payload and advancing its generation.
    /// </summary>
    /// <param name="handle">The slot handle.</param>
    /// <returns><see langword="true"/> if released; <see langword="false"/> if already released or fenced out.</returns>
    public bool TryRelease(SlotHandle handle) => TryRelease(handle, out _);

    /// <summary>
    /// Attempts to release the slot referenced by <paramref name="handle"/>, returning the previous value.
    /// </summary>
    /// <param name="handle">The slot handle.</param>
    /// <param name="releasedValue">The slot value prior to clearing.</param>
    /// <returns><see langword="true"/> if released; <see langword="false"/> if already released or fenced out.</returns>
    public bool TryRelease(SlotHandle handle, [MaybeNullWhen(false)] out T releasedValue)
    {
        if (!IsHandleInRange(handle))
        {
            releasedValue = default;
            return false;
        }

        using (_gate.EnterScope())
        {
            ref SlotEntry entry = ref _entries[handle.Index];
            if (!entry.Occupied || entry.Generation != handle.Generation)
            {
                releasedValue = default;
                return false;
            }

            releasedValue = entry.Value!;
            entry.Value = default;
            entry.Occupied = false;
            uint nextGeneration = unchecked(entry.Generation + 1);
            entry.Generation = nextGeneration == 0 ? 1u : nextGeneration;
            _freeIndices[_freeCount++] = handle.Index;
            _activeCount--;
            return true;
        }
    }

    private bool IsHandleInRange(SlotHandle handle) =>
        handle.Generation != 0 && (uint)handle.Index < (uint)_entries.Length;

    private struct SlotEntry
    {
        public uint Generation;
        public bool Occupied;
        public T? Value;
    }
}
