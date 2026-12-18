namespace Maguire.Scheduling;

/// <summary>
/// Compact value-type handle for O(1) logical cancellation inside <see cref="HierarchicalTimingWheel"/>.
/// </summary>
/// <param name="SlotIndex">Internal slot pool index.</param>
/// <param name="Generation">Monotonic generation preventing ABA reuse hazards.</param>
public readonly record struct TimerHandle(int SlotIndex, uint Generation)
{
    /// <summary>
    /// Gets a value indicating whether this handle refers to a potentially active timer slot.
    /// </summary>
    public bool IsValid => SlotIndex >= 0 && Generation > 0;
}

/// <summary>
/// Compact value-type record emitted when a timer becomes due inside <see cref="HierarchicalTimingWheel"/>.
/// </summary>
/// <param name="TimerId">Caller-assigned timer identifier.</param>
/// <param name="TaskId">Associated logical task identifier (<c>GlobalTaskId.Value</c>).</param>
/// <param name="DeadlineTicks">Monotonic deadline in 100ns ticks.</param>
/// <param name="DueAtUtc">Authoritative wall-clock due time.</param>
public readonly record struct FiredTimer(
    long TimerId,
    long TaskId,
    long DeadlineTicks,
    DateTimeOffset DueAtUtc);

/// <summary>
/// 4-level hierarchical timing wheel with L0 (<c>10ms × 256</c>), L1 (<c>2560ms × 64</c>),
/// L2 (<c>163840ms × 64</c>), and L3 exact <see cref="PriorityQueue{TElement, TPriority}"/> overflow
/// (<c>TECHNICAL-SPEC.md</c> §8.3–8.4, <c>P17</c>).
/// Stores compact value-type slot entries with zero per-task <see cref="System.Threading.Timer"/> or <c>Task.Delay</c> allocations.
/// </summary>
public sealed class HierarchicalTimingWheel
{
    /// <summary>
    /// Base tick duration in 100ns <see cref="TimeSpan"/> ticks (10 ms).
    /// </summary>
    public const long DefaultTickDurationTicks = 10 * TimeSpan.TicksPerMillisecond;

    private const int L0Size = 256;
    private const int L0Mask = L0Size - 1;
    private const int L1Size = 64;
    private const int L1Mask = L1Size - 1;
    private const int L2Size = 64;
    private const int L2Mask = L2Size - 1;

    private const long L0SpanTicks = L0Size; // 256 ticks = 2.56s
    private const long L1SpanTicks = L0SpanTicks * L1Size; // 16,384 ticks = 163.84s
    private const long L2SpanTicks = L1SpanTicks * L2Size; // 1,048,576 ticks ≈ 2.91h

    private readonly long _tickDurationTicks;
    private readonly int[] _l0Heads = new int[L0Size];
    private readonly int[] _l1Heads = new int[L1Size];
    private readonly int[] _l2Heads = new int[L2Size];
    private readonly PriorityQueue<OverflowKey, long> _l3Overflow = new();
    private readonly PriorityQueue<OverflowKey, (long DeadlineTicks, long TimerId)> _subTickHeap = new();
    private readonly Stack<int> _freeSlots = new();

    private TimerSlot[] _slots;
    private int _slotHighWaterMark;
    private long _currentTick;
    private long _currentMonotonicTicks;
    private int _activeCount;

    /// <summary>
    /// Initializes a new <see cref="HierarchicalTimingWheel"/> starting at <paramref name="initialMonotonicTicks"/>.
    /// </summary>
    public HierarchicalTimingWheel(
        long initialMonotonicTicks = 0,
        long tickDurationTicks = DefaultTickDurationTicks,
        int initialSlotCapacity = 1024)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(tickDurationTicks);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(initialSlotCapacity);

        _tickDurationTicks = tickDurationTicks;
        _currentMonotonicTicks = initialMonotonicTicks;
        _currentTick = FloorDiv(initialMonotonicTicks, tickDurationTicks);
        _slots = new TimerSlot[initialSlotCapacity];

        Array.Fill(_l0Heads, -1);
        Array.Fill(_l1Heads, -1);
        Array.Fill(_l2Heads, -1);
    }

    /// <summary>
    /// Gets the number of currently active (non-cancelled, un-fired) timers.
    /// </summary>
    public int ActiveCount => _activeCount;

    /// <summary>
    /// Schedules a timer at <paramref name="deadlineTicks"/> and <paramref name="dueAtUtc"/>, returning an O(1) cancellation handle.
    /// </summary>
    public TimerHandle Schedule(
        long timerId,
        long taskId,
        long deadlineTicks,
        DateTimeOffset dueAtUtc)
    {
        int slotIdx = AllocateSlot();
        ref TimerSlot slot = ref _slots[slotIdx];
        uint gen = slot.Generation == 0 ? 1u : slot.Generation;

        slot.TimerId = timerId;
        slot.TaskId = taskId;
        slot.DeadlineTicks = deadlineTicks;
        slot.DueAtUtc = dueAtUtc;
        slot.Generation = gen;
        slot.InUse = true;
        slot.Cancelled = false;
        slot.Prev = -1;
        slot.Next = -1;
        slot.BucketIndex = -1;

        _activeCount++;
        InsertSlot(slotIdx, ref slot);
        return new TimerHandle(slotIdx, gen);
    }

    /// <summary>
    /// Cancels a scheduled timer in O(1) time. Cancelled timers are never fired.
    /// </summary>
    public bool Cancel(TimerHandle handle)
    {
        if (!handle.IsValid || (uint)handle.SlotIndex >= (uint)_slotHighWaterMark)
        {
            return false;
        }

        ref TimerSlot slot = ref _slots[handle.SlotIndex];
        if (!slot.InUse || slot.Cancelled || slot.Generation != handle.Generation)
        {
            return false;
        }

        slot.Cancelled = true;
        _activeCount--;

        if (slot.Level <= 2)
        {
            UnlinkFromWheelBucket(handle.SlotIndex, ref slot);
            FreeSlot(handle.SlotIndex);
        }

        return true;
    }

    /// <summary>
    /// Advances the wheel to <paramref name="monotonicTicks"/>, appending due timers to <paramref name="output"/>
    /// in exact <c>(DeadlineTicks, TimerId)</c> order up to <paramref name="maxItemsToFire"/> (bounded catch-up).
    /// Returns <see langword="true"/> if all due timers up to <paramref name="monotonicTicks"/> were drained;
    /// <see langword="false"/> if bounded by <paramref name="maxItemsToFire"/>.
    /// </summary>
    public bool AdvanceTo(
        long monotonicTicks,
        DateTimeOffset utcNow,
        List<FiredTimer> output,
        int maxItemsToFire = int.MaxValue)
    {
        ArgumentNullException.ThrowIfNull(output);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maxItemsToFire);

        if (monotonicTicks < _currentMonotonicTicks)
        {
            monotonicTicks = _currentMonotonicTicks;
        }

        long targetTick = FloorDiv(monotonicTicks, _tickDurationTicks);
        long tickDelta = targetTick - _currentTick;

        if (tickDelta > L0Size)
        {
            // Clock-jump fast path: collect all due buckets without iterating empty ticks.
            CollectClockJumpBuckets(targetTick);
        }
        else
        {
            while (_currentTick <= targetTick)
            {
                DrainL0Bucket(_currentTick);

                if (_currentTick == targetTick)
                {
                    break;
                }

                _currentTick++;
                if ((_currentTick & L0Mask) == 0)
                {
                    CascadeL1((int)((_currentTick >> 8) & L1Mask));
                    if ((_currentTick & (L1SpanTicks - 1)) == 0)
                    {
                        CascadeL2((int)((_currentTick >> 14) & L2Mask));
                    }
                }
            }
        }

        // Promote any L3 overflow entries whose target tick is now <= targetTick.
        while (_l3Overflow.TryPeek(out OverflowKey key, out long overflowDeadline) &&
               FloorDiv(overflowDeadline, _tickDurationTicks) <= targetTick)
        {
            _l3Overflow.Dequeue();
            if ((uint)key.SlotIndex >= (uint)_slotHighWaterMark)
            {
                continue;
            }

            ref TimerSlot slot = ref _slots[key.SlotIndex];
            if (!slot.InUse || slot.Cancelled || slot.Generation != key.Generation)
            {
                if (slot.InUse && slot.Generation == key.Generation)
                {
                    FreeSlot(key.SlotIndex);
                }

                continue;
            }

            slot.Level = 4; // sub-tick heap
            _subTickHeap.Enqueue(new OverflowKey(key.SlotIndex, key.Generation), (slot.DeadlineTicks, slot.TimerId));
        }

        _currentMonotonicTicks = monotonicTicks;

        int firedCount = 0;
        while (firedCount < maxItemsToFire &&
               _subTickHeap.TryPeek(out OverflowKey readyKey, out (long DeadlineTicks, long TimerId) priority))
        {
            if (priority.DeadlineTicks > monotonicTicks)
            {
                break;
            }

            _subTickHeap.Dequeue();
            ref TimerSlot slot = ref _slots[readyKey.SlotIndex];
            if (!slot.InUse || slot.Cancelled || slot.Generation != readyKey.Generation)
            {
                if (slot.InUse && slot.Generation == readyKey.Generation)
                {
                    FreeSlot(readyKey.SlotIndex);
                }

                continue;
            }

            _activeCount--;
            output.Add(new FiredTimer(slot.TimerId, slot.TaskId, slot.DeadlineTicks, slot.DueAtUtc));
            FreeSlot(readyKey.SlotIndex);
            firedCount++;
        }

        // Check if any remaining sub-tick item is already due.
        if (firedCount >= maxItemsToFire &&
            _subTickHeap.TryPeek(out _, out (long DeadlineTicks, long TimerId) nextPriority) &&
            nextPriority.DeadlineTicks <= monotonicTicks)
        {
            return false;
        }

        return true;
    }

    private void InsertSlot(int slotIdx, ref TimerSlot slot)
    {
        long targetTick = FloorDiv(slot.DeadlineTicks, _tickDurationTicks);
        long delta = targetTick - _currentTick;

        if (delta <= 0 && slot.DeadlineTicks <= _currentMonotonicTicks)
        {
            slot.Level = 4;
            _subTickHeap.Enqueue(new OverflowKey(slotIdx, slot.Generation), (slot.DeadlineTicks, slot.TimerId));
            return;
        }

        if (delta < 0)
        {
            delta = 0;
            targetTick = _currentTick;
        }

        if (delta < L0SpanTicks)
        {
            int bucket = (int)(targetTick & L0Mask);
            LinkIntoWheelBucket(slotIdx, ref slot, level: 0, bucket, _l0Heads);
        }
        else if (delta < L1SpanTicks)
        {
            int bucket = (int)((targetTick >> 8) & L1Mask);
            LinkIntoWheelBucket(slotIdx, ref slot, level: 1, bucket, _l1Heads);
        }
        else if (delta < L2SpanTicks)
        {
            int bucket = (int)((targetTick >> 14) & L2Mask);
            LinkIntoWheelBucket(slotIdx, ref slot, level: 2, bucket, _l2Heads);
        }
        else
        {
            slot.Level = 3;
            _l3Overflow.Enqueue(new OverflowKey(slotIdx, slot.Generation), slot.DeadlineTicks);
        }
    }

    private void DrainL0Bucket(long tick)
    {
        int bucket = (int)(tick & L0Mask);
        int head = _l0Heads[bucket];
        _l0Heads[bucket] = -1;

        while (head >= 0)
        {
            ref TimerSlot slot = ref _slots[head];
            int next = slot.Next;
            slot.Prev = -1;
            slot.Next = -1;
            slot.BucketIndex = -1;

            if (!slot.InUse || slot.Cancelled)
            {
                FreeSlot(head);
            }
            else
            {
                slot.Level = 4;
                _subTickHeap.Enqueue(new OverflowKey(head, slot.Generation), (slot.DeadlineTicks, slot.TimerId));
            }

            head = next;
        }
    }

    private void CascadeL1(int l1Bucket)
    {
        int head = _l1Heads[l1Bucket];
        _l1Heads[l1Bucket] = -1;

        while (head >= 0)
        {
            ref TimerSlot slot = ref _slots[head];
            int next = slot.Next;
            slot.Prev = -1;
            slot.Next = -1;
            slot.BucketIndex = -1;

            if (!slot.InUse || slot.Cancelled)
            {
                FreeSlot(head);
            }
            else
            {
                InsertSlot(head, ref slot);
            }

            head = next;
        }
    }

    private void CascadeL2(int l2Bucket)
    {
        int head = _l2Heads[l2Bucket];
        _l2Heads[l2Bucket] = -1;

        while (head >= 0)
        {
            ref TimerSlot slot = ref _slots[head];
            int next = slot.Next;
            slot.Prev = -1;
            slot.Next = -1;
            slot.BucketIndex = -1;

            if (!slot.InUse || slot.Cancelled)
            {
                FreeSlot(head);
            }
            else
            {
                InsertSlot(head, ref slot);
            }

            head = next;
        }
    }

    private void CollectClockJumpBuckets(long targetTick)
    {
        long prevTick = _currentTick;
        _currentTick = targetTick;

        // Re-evaluate all occupied L0/L1/L2 buckets against the new _currentTick.
        ReevaluateWheelArray(_l0Heads, targetTick);
        ReevaluateWheelArray(_l1Heads, targetTick);
        ReevaluateWheelArray(_l2Heads, targetTick);

        // Ensure tick value updates cleanly; L3 overflow will be checked in AdvanceTo.
        _ = prevTick;
    }

    private void ReevaluateWheelArray(int[] heads, long targetTick)
    {
        for (int b = 0; b < heads.Length; b++)
        {
            int head = heads[b];
            if (head < 0)
            {
                continue;
            }

            heads[b] = -1;
            while (head >= 0)
            {
                ref TimerSlot slot = ref _slots[head];
                int next = slot.Next;
                slot.Prev = -1;
                slot.Next = -1;
                slot.BucketIndex = -1;

                if (!slot.InUse || slot.Cancelled)
                {
                    FreeSlot(head);
                }
                else if (FloorDiv(slot.DeadlineTicks, _tickDurationTicks) <= targetTick)
                {
                    slot.Level = 4;
                    _subTickHeap.Enqueue(new OverflowKey(head, slot.Generation), (slot.DeadlineTicks, slot.TimerId));
                }
                else
                {
                    InsertSlot(head, ref slot);
                }

                head = next;
            }
        }
    }

    private void LinkIntoWheelBucket(int slotIdx, ref TimerSlot slot, byte level, int bucket, int[] heads)
    {
        int oldHead = heads[bucket];
        slot.Level = level;
        slot.BucketIndex = bucket;
        slot.Prev = -1;
        slot.Next = oldHead;

        if (oldHead >= 0)
        {
            _slots[oldHead].Prev = slotIdx;
        }

        heads[bucket] = slotIdx;
    }

    private void UnlinkFromWheelBucket(int slotIdx, ref TimerSlot slot)
    {
        if (slot.BucketIndex < 0)
        {
            return;
        }

        int[] heads = slot.Level switch
        {
            0 => _l0Heads,
            1 => _l1Heads,
            2 => _l2Heads,
            _ => throw new InvalidOperationException($"Invalid wheel level {slot.Level}."),
        };

        int prev = slot.Prev;
        int next = slot.Next;

        if (prev >= 0)
        {
            _slots[prev].Next = next;
        }
        else if (heads[slot.BucketIndex] == slotIdx)
        {
            heads[slot.BucketIndex] = next;
        }

        if (next >= 0)
        {
            _slots[next].Prev = prev;
        }

        slot.Prev = -1;
        slot.Next = -1;
        slot.BucketIndex = -1;
    }

    private int AllocateSlot()
    {
        if (_freeSlots.Count > 0)
        {
            return _freeSlots.Pop();
        }

        if (_slotHighWaterMark == _slots.Length)
        {
            Array.Resize(ref _slots, _slots.Length * 2);
        }

        return _slotHighWaterMark++;
    }

    private void FreeSlot(int slotIdx)
    {
        ref TimerSlot slot = ref _slots[slotIdx];
        if (!slot.InUse)
        {
            return;
        }

        slot.InUse = false;
        slot.Cancelled = false;
        slot.Prev = -1;
        slot.Next = -1;
        slot.BucketIndex = -1;
        slot.Generation = slot.Generation == uint.MaxValue ? 1u : slot.Generation + 1u;
        _freeSlots.Push(slotIdx);
    }

    private static long FloorDiv(long value, long divisor)
    {
        long q = value / divisor;
        long r = value % divisor;
        if (r != 0 && ((r < 0) != (divisor < 0)))
        {
            q--;
        }

        return q;
    }

    private readonly record struct OverflowKey(int SlotIndex, uint Generation);

    private struct TimerSlot
    {
        public long TimerId;
        public long TaskId;
        public long DeadlineTicks;
        public DateTimeOffset DueAtUtc;
        public uint Generation;
        public int Prev;
        public int Next;
        public int BucketIndex;
        public byte Level;
        public bool InUse;
        public bool Cancelled;
    }
}
