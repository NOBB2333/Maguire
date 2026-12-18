using BenchmarkDotNet.Attributes;
using Maguire.Abstractions.Identifiers;
using Maguire.Frontier;

namespace Maguire.Benchmarks.Micro;

[MemoryDiagnoser]
public class ReadyQueueBenchmarks
{
    private SingleOwnerRingReadyQueue _ring = null!;
    private BoundedChannelReadyQueue _channel = null!;
    private TaskDescriptor _sampleDescriptor;

    [GlobalSetup]
    public void Setup()
    {
        _ring = new SingleOwnerRingReadyQueue(capacity: 4096);
        _channel = new BoundedChannelReadyQueue(capacity: 4096, singleReader: true, singleWriter: true);
        _sampleDescriptor = new TaskDescriptor(
            new GlobalTaskId(1001),
            new AttemptEpoch(1),
            42,
            1_700_000_000_000L,
            0x1234ABCDu,
            1,
            (ushort)TaskDescriptorFlags.None);
    }

    [GlobalCleanup]
    public void Cleanup() => _ring.Dispose();

    [Benchmark(Baseline = true)]
    public bool BoundedChannelEnqueueDequeue()
    {
        if (!_channel.TryEnqueue(in _sampleDescriptor))
        {
            return false;
        }

        return _channel.TryDequeue(out _);
    }

    [Benchmark]
    public bool SingleOwnerRingEnqueueDequeue()
    {
        if (!_ring.TryEnqueue(in _sampleDescriptor))
        {
            return false;
        }

        return _ring.TryDequeue(out _);
    }
}
