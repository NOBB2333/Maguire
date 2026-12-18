using System.Collections.Concurrent;
using BenchmarkDotNet.Attributes;
using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Models;
using Maguire.Frontier;

namespace Maguire.Benchmarks.Micro;

[MemoryDiagnoser]
public class ExactIndexAndFilterBenchmarks
{
    private const int KeyCount = 10_000;
    private DenseOrdinalBitmap _bitmap = null!;
    private ShardedExactKeyIndex _shardedIndex = null!;
    private BinaryFuse16SegmentFilter _fuseFilter = null!;
    private ConcurrentDictionary<DedupKey, GlobalTaskId> _concurrentDict = null!;
    private DedupKey[] _keys = null!;
    private int _cursor;

    [GlobalSetup]
    public void Setup()
    {
        _bitmap = new DenseOrdinalBitmap(1_000_000);
        _shardedIndex = new ShardedExactKeyIndex(shardCount: 64);
        _concurrentDict = new ConcurrentDictionary<DedupKey, GlobalTaskId>();
        _keys = new DedupKey[KeyCount];

        DedupScope scope = new(new TenantId("bench"), DedupScopeKind.Run, "42", "bench-src", "bench-auth", "Operation");
        for (int i = 0; i < KeyCount; i++)
        {
            DedupKey key = DedupKeyFactory.CreateFromCanonicalBytes(scope, System.Text.Encoding.UTF8.GetBytes($"https://example.com/item/{i}"));
            _keys[i] = key;
            _shardedIndex.TryPut(in key, new GlobalTaskId(i + 1));
            _concurrentDict[key] = new GlobalTaskId(i + 1);
            _bitmap.Set(i);
        }

        _fuseFilter = BinaryFuse16SegmentFilter.Build(new SegmentId(1), _keys);
    }

    [Benchmark(Baseline = true)]
    public bool ConcurrentDictionaryLookup()
    {
        ref readonly DedupKey k = ref _keys[_cursor++ & 8191];
        return _concurrentDict.TryGetValue(k, out _);
    }

    [Benchmark]
    public bool ShardedExactIndexTryGet()
    {
        ref readonly DedupKey k = ref _keys[_cursor++ & 8191];
        return _shardedIndex.TryGet(in k, out _);
    }

    [Benchmark]
    public bool BinaryFuse16MayContain()
    {
        ref readonly DedupKey k = ref _keys[_cursor++ & 8191];
        return _fuseFilter.MayContain(in k);
    }

    [Benchmark]
    public bool DenseBitmapTest() => _bitmap.Test(_cursor++ & 8191);
}
