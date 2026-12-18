using BenchmarkDotNet.Attributes;
using Maguire.Scheduling;

namespace Maguire.Benchmarks.Micro;

[MemoryDiagnoser]
public class TimingWheelBenchmarks
{
    private readonly HierarchicalTimingWheel _wheel = new(initialMonotonicTicks: 0, initialSlotCapacity: 4096);
    private readonly PriorityQueue<long, long> _priorityQueue = new(4096);
    private readonly List<FiredTimer> _firedOutput = new(64);
    private long _seq;

    [Benchmark(Baseline = true)]
    public int PriorityQueueEnqueueDequeue()
    {
        long id = ++_seq;
        _priorityQueue.Enqueue(id, id);
        return _priorityQueue.TryDequeue(out _, out _) ? 1 : 0;
    }

    [Benchmark]
    public bool TimingWheelScheduleAndCancel()
    {
        long id = ++_seq;
        TimerHandle handle = _wheel.Schedule(id, id, deadlineTicks: HierarchicalTimingWheel.DefaultTickDurationTicks * 10, DateTimeOffset.UnixEpoch);
        return _wheel.Cancel(handle);
    }

    [Benchmark]
    public int TimingWheelScheduleAndFire()
    {
        long id = ++_seq;
        long nowTicks = id * HierarchicalTimingWheel.DefaultTickDurationTicks;
        _wheel.Schedule(id, id, nowTicks, DateTimeOffset.UnixEpoch);
        _firedOutput.Clear();
        _wheel.AdvanceTo(nowTicks, DateTimeOffset.UnixEpoch, _firedOutput);
        return _firedOutput.Count;
    }
}
