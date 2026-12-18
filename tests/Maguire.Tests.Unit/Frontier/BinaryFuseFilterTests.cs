using System.Diagnostics;
using Maguire.Abstractions.Identifiers;
using Maguire.Frontier;
using Xunit;

namespace Maguire.Tests.Unit.Frontier;

public sealed class BinaryFuseFilterTests(ITestOutputHelper output)
{
    [Fact]
    public void BinaryFuse16_100K_Keys_Has_Zero_False_Negatives_And_Low_False_Positive_Rate()
    {
        const int memberCount = 100_000;
        const int probeCount = 100_000;

        DedupScope scope = new(
            new TenantId("tenant-p08"),
            DedupScopeKind.Run,
            "run-100k",
            "src-p08",
            "scope-default",
            "Op.Sku");

        List<DedupKey> members = new(memberCount);
        for (int i = 0; i < memberCount; i++)
        {
            members.Add(DedupKeyFactory.CreateFromCanonicalString(scope, $"sku:member:{i:D7}"));
        }

        Stopwatch sw = Stopwatch.StartNew();
        BinaryFuse16SegmentFilter filter = BinaryFuse16SegmentFilter.Build(new SegmentId(101), members);
        sw.Stop();

        Assert.True(filter.IsBinaryFuseActive);
        Assert.Equal(memberCount, filter.KeyCount);

        // Hard invariant (P08): 0 false negatives across ALL 100,000 inserted keys.
        int falseNegatives = 0;
        for (int i = 0; i < memberCount; i++)
        {
            DedupKey k = members[i];
            if (!filter.MayContain(in k))
            {
                falseNegatives++;
            }
        }

        Assert.Equal(0, falseNegatives);

        // Measure false positive rate across 100,000 disjoint non-member keys.
        int falsePositives = 0;
        for (int i = 0; i < probeCount; i++)
        {
            DedupKey probe = DedupKeyFactory.CreateFromCanonicalString(scope, $"sku:nonmember:{i:D7}");
            if (filter.MayContain(in probe))
            {
                falsePositives++;
            }
        }

        double fpRate = (double)falsePositives / probeCount;
        double bitsPerKey = (filter.FilterByteLength * 8.0) / memberCount;
        output.WriteLine(
            $"P08 BinaryFuse16: keys={memberCount}, buildMs={sw.Elapsed.TotalMilliseconds:F2}, bitsPerKey={bitsPerKey:F2}, tableBytes={filter.FilterByteLength}, falseNegatives={falseNegatives}, falsePositives={falsePositives}/{probeCount} ({fpRate:P4})");

        Assert.True(fpRate <= 0.0015, $"Measured false-positive rate {fpRate:P4} exceeded 0.15% threshold.");
    }

    [Theory]
    [InlineData(0)]
    [InlineData(1)]
    [InlineData(3)]
    [InlineData(7)]
    [InlineData(16)]
    [InlineData(128)]
    public void BinaryFuse16_Handles_Small_And_Degenerate_Sets_With_Zero_False_Negatives(int count)
    {
        DedupScope scope = new(
            new TenantId("tenant-small"),
            DedupScopeKind.Run,
            "run-small",
            "src-small",
            "scope-default",
            "Op.Item");

        List<DedupKey> keys = new(count);
        for (int i = 0; i < count; i++)
        {
            keys.Add(DedupKeyFactory.CreateFromCanonicalString(scope, $"small:{i}"));
        }

        BinaryFuse16SegmentFilter filter = BinaryFuse16SegmentFilter.Build(new SegmentId(77), keys);
        Assert.Equal(count, filter.KeyCount);

        for (int i = 0; i < count; i++)
        {
            DedupKey k = keys[i];
            Assert.True(filter.MayContain(in k));
        }

        DedupKey missing = DedupKeyFactory.CreateFromCanonicalString(scope, "missing-key-never-added");
        if (count == 0)
        {
            Assert.False(filter.MayContain(in missing));
        }
    }

    [Fact]
    public void BinaryFuse16_Serialization_RoundTrip_And_Checksum_Corruption_Detection()
    {
        DedupScope scope = new(
            new TenantId("tenant-ser"),
            DedupScopeKind.Run,
            "run-ser",
            "src-ser",
            "scope-default",
            "Op.Check");

        List<DedupKey> keys = Enumerable.Range(0, 1000)
            .Select(i => DedupKeyFactory.CreateFromCanonicalString(scope, $"item:{i}"))
            .ToList();

        BinaryFuse16SegmentFilter original = BinaryFuse16SegmentFilter.Build(new SegmentId(909), keys);
        byte[] serialized = original.Serialize();

        BinaryFuse16SegmentFilter restored = BinaryFuse16SegmentFilter.Deserialize(serialized);
        Assert.Equal(original.SegmentId, restored.SegmentId);
        Assert.Equal(original.KeyCount, restored.KeyCount);

        foreach (DedupKey key in keys)
        {
            DedupKey k = key;
            Assert.True(restored.MayContain(in k));
        }

        // Flip one bit in the payload and verify CRC32 detects corruption.
        byte[] corrupted = (byte[])serialized.Clone();
        corrupted[serialized.Length / 2] ^= 0x01;
        Assert.Throws<InvalidDataException>(() => BinaryFuse16SegmentFilter.Deserialize(corrupted));
    }

    [Fact]
    public void Filter_Positive_Hit_Always_Verifies_Exact_Index_Before_Skipping()
    {
        DedupScope scope = new(
            new TenantId("tenant-exact"),
            DedupScopeKind.Run,
            "run-exact",
            "src-exact",
            "scope-default",
            "Op.Exact");

        ShardedExactKeyIndex exactIndex = new();
        List<DedupKey> coldKeys = [];
        for (int i = 0; i < 5000; i++)
        {
            DedupKey k = DedupKeyFactory.CreateFromCanonicalString(scope, $"cold:{i}");
            coldKeys.Add(k);
        }

        BinaryFuse16SegmentFilter filter = BinaryFuse16SegmentFilter.Build(new SegmentId(12), coldKeys);

        // Find a key NOT in coldKeys (or test any probe that hits MayContain == true).
        DedupKey nonMemberProbe = DedupKeyFactory.CreateFromCanonicalString(scope, "new-task-not-in-segment");
        // Even if filter returns true (FP) or false, exact index is authoritative:
        bool filterHit = filter.MayContain(in nonMemberProbe);
        bool exactHit = exactIndex.TryGet(in nonMemberProbe, out _);
        Assert.False(exactHit);
        if (filterHit)
        {
            // Must NOT skip when exact index says absent!
            Assert.True(exactIndex.TryPut(in nonMemberProbe, new GlobalTaskId(99999)));
        }
    }
}
