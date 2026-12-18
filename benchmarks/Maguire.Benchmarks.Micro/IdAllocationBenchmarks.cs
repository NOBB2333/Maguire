using System.Runtime.CompilerServices;
using BenchmarkDotNet.Attributes;
using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Ports;
using Maguire.Frontier;

namespace Maguire.Benchmarks.Micro;

[MemoryDiagnoser]
public class IdAllocationBenchmarks
{
    private HiLoIdAllocator _allocator = null!;
    private long _interlockedCounter;

    [GlobalSetup]
    public void Setup()
    {
        _allocator = new HiLoIdAllocator(new InMemoryBlockStore(), defaultBlockSize: 1_048_576);
        _ = _allocator.NextIdAsync("bench-task").AsTask().GetAwaiter().GetResult();
    }

    [GlobalCleanup]
    public void Cleanup() => _allocator.Dispose();

    [Benchmark(Baseline = true)]
    [MethodImpl(MethodImplOptions.NoInlining)]
    public long InterlockedIncrement() => Interlocked.Increment(ref _interlockedCounter);

    [Benchmark]
    public long HiLoHotPathNextId() => _allocator.NextIdAsync("bench-task").GetAwaiter().GetResult();

    internal sealed class InMemoryBlockStore : IIdBlockStore
    {
        private long _next = 1;

        public ValueTask<IdRange> AllocateBlockAsync(string @namespace, int blockSize, CancellationToken ct = default)
        {
            long start = Interlocked.Add(ref _next, blockSize) - blockSize;
            return ValueTask.FromResult(new IdRange(start, start + blockSize - 1));
        }
    }
}
