using System.Collections.Concurrent;
using System.Text;
using System.Text.Json;
using FsCheck;
using FsCheck.Xunit;
using Maguire.Abstractions.Identifiers;
using Xunit;

namespace Maguire.Tests.Unit.Identifiers;

public sealed class IdentifierAndSlotTests
{
    [Fact]
    public void PositiveInt64Ids_Serialize_As_Decimal_Strings_Above_2Pow53_And_Roundtrip()
    {
        const long aboveJsSafeInteger = 9_007_199_254_740_993L; // 2^53 + 1

        GlobalTaskId taskId = new(aboveJsSafeInteger);
        RunId runId = new(aboveJsSafeInteger + 1);
        InvocationId invId = new(aboveJsSafeInteger + 2);
        EventId eventId = new(aboveJsSafeInteger + 3);
        BlockId blockId = new(aboveJsSafeInteger + 4);
        SegmentId segmentId = new(aboveJsSafeInteger + 5);

        Assert.Equal("\"9007199254740993\"", JsonSerializer.Serialize(taskId));
        Assert.Equal("\"9007199254740994\"", JsonSerializer.Serialize(runId));
        Assert.Equal("\"9007199254740995\"", JsonSerializer.Serialize(invId));
        Assert.Equal("\"9007199254740996\"", JsonSerializer.Serialize(eventId));
        Assert.Equal("\"9007199254740997\"", JsonSerializer.Serialize(blockId));
        Assert.Equal("\"9007199254740998\"", JsonSerializer.Serialize(segmentId));

        Assert.Equal(taskId, JsonSerializer.Deserialize<GlobalTaskId>("\"9007199254740993\""));
        Assert.Equal(runId, JsonSerializer.Deserialize<RunId>("\"9007199254740994\""));
        Assert.Equal(invId, JsonSerializer.Deserialize<InvocationId>("\"9007199254740995\""));
        Assert.Equal(eventId, JsonSerializer.Deserialize<EventId>("\"9007199254740996\""));
        Assert.Equal(blockId, JsonSerializer.Deserialize<BlockId>("\"9007199254740997\""));
        Assert.Equal(segmentId, JsonSerializer.Deserialize<SegmentId>("\"9007199254740998\""));

        // Also reads positive integer JSON tokens
        Assert.Equal(new GlobalTaskId(42), JsonSerializer.Deserialize<GlobalTaskId>("42"));

        // Dictionary key roundtrip
        Dictionary<GlobalTaskId, string> map = new() { [taskId] = "ok" };
        string mapJson = JsonSerializer.Serialize(map);
        Assert.Contains("\"9007199254740993\":\"ok\"", mapJson, StringComparison.Ordinal);
        Dictionary<GlobalTaskId, string>? roundtripped = JsonSerializer.Deserialize<Dictionary<GlobalTaskId, string>>(mapJson);
        Assert.NotNull(roundtripped);
        Assert.Equal("ok", roundtripped[taskId]);
    }

    [Theory]
    [InlineData(0L)]
    [InlineData(-1L)]
    [InlineData(long.MinValue)]
    public void PositiveInt64Ids_Reject_NonPositive_Values(long invalid)
    {
        Assert.Throws<ArgumentOutOfRangeException>(() => new GlobalTaskId(invalid));
        Assert.Throws<ArgumentOutOfRangeException>(() => new RunId(invalid));
        Assert.Throws<ArgumentOutOfRangeException>(() => new InvocationId(invalid));
        Assert.Throws<ArgumentOutOfRangeException>(() => new EventId(invalid));
        Assert.Throws<ArgumentOutOfRangeException>(() => new BlockId(invalid));
        Assert.Throws<ArgumentOutOfRangeException>(() => new SegmentId(invalid));
    }

    [Theory]
    [InlineData("0")]
    [InlineData("-1")]
    [InlineData("\"0\"")]
    [InlineData("\"-42\"")]
    [InlineData("\"abc\"")]
    [InlineData("null")]
    [InlineData("true")]
    public void PositiveInt64Ids_Json_Rejects_Invalid_Tokens(string json)
    {
        Assert.Throws<JsonException>(() => JsonSerializer.Deserialize<GlobalTaskId>(json));
        Assert.Throws<JsonException>(() => JsonSerializer.Deserialize<RunId>(json));
    }

    [Property(MaxTest = 200)]
    public bool PositiveInt64Ids_Roundtrip_All_Positive_Int64_Values(PositiveInt seed, long raw)
    {
        long positive = raw == long.MinValue ? seed.Get : Math.Abs(raw);
        if (positive <= 0)
        {
            positive = seed.Get;
        }

        GlobalTaskId original = new(positive);
        string json = JsonSerializer.Serialize(original);
        GlobalTaskId restored = JsonSerializer.Deserialize<GlobalTaskId>(json);
        return json.StartsWith('\"') && json.EndsWith('\"') && restored == original && restored.Value == positive;
    }

    [Fact]
    public void Monotonic_Epochs_And_Scoped_Ids_Enforce_Invariants()
    {
        AttemptEpoch epoch = AttemptEpoch.Zero;
        AttemptEpoch next = epoch.Next();
        Assert.Equal(0, epoch.Value);
        Assert.Equal(1, next.Value);
        Assert.True(next.ValidateFence(new AttemptEpoch(1)));
        Assert.False(next.ValidateFence(epoch));

        Assert.Throws<ArgumentOutOfRangeException>(() => new AttemptEpoch(-1));
        Assert.Throws<ArgumentOutOfRangeException>(() => new OwnerEpoch(-1));
        Assert.Throws<ArgumentOutOfRangeException>(() => new PolicyRevision(-1));
        Assert.Throws<ArgumentOutOfRangeException>(() => new CommandRevision(-1));
        Assert.Throws<ArgumentOutOfRangeException>(() => new RunGeneration(0));
        Assert.Throws<ArgumentOutOfRangeException>(() => new LocalOrdinal(-1));
        Assert.Throws<ArgumentOutOfRangeException>(() => new PartitionId(-1));

        TenantId tenant = new("  tenant-a  ");
        Assert.Equal("tenant-a", tenant.Value);
        Assert.Throws<ArgumentException>(() => new TenantId("   "));
        Assert.Throws<ArgumentException>(() => new SpiderId(""));

        WorkerIdentity worker = new(new WorkerId("w-01"), 1);
        Assert.Equal("w-01:1", worker.ToString());
        Assert.Throws<ArgumentOutOfRangeException>(() => new WorkerIdentity(new WorkerId("w-01"), 0));

        AssetId digest = AssetId.FromContent(Encoding.UTF8.GetBytes("maguire-asset"));
        Assert.Equal(AssetId.Sha256HexLength, digest.Value.Length);
        Assert.Throws<ArgumentException>(() => new AssetId(digest.Value.ToUpperInvariant()));
        Assert.Throws<ArgumentException>(() => new AssetId("deadbeef"));
        Assert.Throws<ArgumentException>(() => new AssetId(new string('z', 64)));
    }

    [Fact]
    public void SlotPool_Fences_Stale_Handles_And_Prevents_ABA_Corruption_R17()
    {
        SlotPool<string> pool = new(capacity: 2);

        Assert.True(pool.TryAcquire("slot-a-v1", out SlotHandle h1));
        Assert.True(pool.TryAcquire("slot-b-v1", out SlotHandle h2));
        Assert.False(pool.TryAcquire("overflow", out _));
        Assert.Equal(2, pool.ActiveCount);

        Assert.True(pool.TryGet(h1, out string? v1));
        Assert.Equal("slot-a-v1", v1);
        Assert.True(pool.TryWrite(h1, "slot-a-v1-updated"));

        // Release h1 -> frees slot index and increments generation
        Assert.True(pool.TryRelease(h1, out string? released));
        Assert.Equal("slot-a-v1-updated", released);
        Assert.Equal(1, pool.ActiveCount);

        // Stale access before re-acquire MUST fail
        Assert.False(pool.TryGet(h1, out _));
        Assert.False(pool.TryWrite(h1, "stale-write"));
        Assert.False(pool.TryRelease(h1));

        // Re-acquire reuses index of h1 with new generation
        Assert.True(pool.TryAcquire("slot-a-v2", out SlotHandle h1Reused));
        Assert.Equal(h1.Index, h1Reused.Index);
        Assert.NotEqual(h1.Generation, h1Reused.Generation);

        // Old async handle h1 MUST still be fenced out and MUST NOT corrupt h1Reused (R17)
        Assert.False(pool.TryGet(h1, out _));
        Assert.False(pool.TryWrite(h1, "aba-corruption"));
        Assert.False(pool.TryRelease(h1));

        Assert.True(pool.TryGet(h1Reused, out string? current));
        Assert.Equal("slot-a-v2", current);

        Assert.True(pool.TryRelease(h1Reused));
        Assert.True(pool.TryRelease(h2));
        Assert.Equal(0, pool.ActiveCount);
    }

    [Fact]
    public async Task SlotPool_Concurrent_Stress_Maintains_Generation_Fencing()
    {
        const int capacity = 16;
        SlotPool<int> pool = new(capacity);
        ConcurrentBag<string> errors = [];

        Task[] workers = Enumerable.Range(0, 8).Select(workerIdx => Task.Run(() =>
        {
            for (int iter = 0; iter < 500; iter++)
            {
                if (pool.TryAcquire(workerIdx * 1000 + iter, out SlotHandle handle))
                {
                    if (!pool.TryGet(handle, out int val) || val != workerIdx * 1000 + iter)
                    {
                        errors.Add($"Unexpected read for handle {handle}");
                    }

                    if (!pool.TryRelease(handle))
                    {
                        errors.Add($"Failed to release own handle {handle}");
                    }

                    // Immediate stale write attempt after release must always fail
                    if (pool.TryWrite(handle, -1))
                    {
                        errors.Add($"Stale write succeeded for {handle}");
                    }
                }
            }
        })).ToArray();

        await Task.WhenAll(workers);
        Assert.Empty(errors);
        Assert.Equal(0, pool.ActiveCount);
    }

    [Fact]
    public void DedupKey_Collision_Safety_Compares_Full_Scope_And_CanonicalBytes_R10()
    {
        DedupScope scope = new(
            new TenantId("tenant-1"),
            DedupScopeKind.Run,
            scopeId: "run-100",
            sourceId: "catalog-api",
            authorizationScope: "public",
            taskKind: "price.query");

        UInt128 identicalCollisionFingerprint = new(0xAABBCCDDEEFF0011UL, 0x1122334455667788UL);

        DedupKey keyA = new(scope, Encoding.UTF8.GetBytes("GET:/product/1001"), identicalCollisionFingerprint);
        DedupKey keyB = new(scope, Encoding.UTF8.GetBytes("GET:/product/1002"), identicalCollisionFingerprint);
        DedupKey keyACopy = new(scope, Encoding.UTF8.GetBytes("GET:/product/1001"), identicalCollisionFingerprint);

        // Identical fingerprint + different canonical bytes MUST NOT be equal (R10)
        Assert.False(keyA.Equals(keyB));
        Assert.True(keyA != keyB);

        // Identical scope + byte-equal canonical bytes across distinct arrays MUST be equal
        Assert.True(keyA.Equals(keyACopy));
        Assert.True(keyA == keyACopy);
        Assert.Equal(keyA.GetHashCode(), keyACopy.GetHashCode());

        // Dictionary must store both colliding keys independently
        Dictionary<DedupKey, GlobalTaskId> index = new()
        {
            [keyA] = new GlobalTaskId(101),
            [keyB] = new GlobalTaskId(102),
        };
        Assert.Equal(2, index.Count);
        Assert.Equal(new GlobalTaskId(101), index[keyACopy]);
        Assert.Equal(new GlobalTaskId(102), index[keyB]);

        // Different scope with identical bytes must not collide
        DedupScope otherTenantScope = new(
            new TenantId("tenant-2"),
            DedupScopeKind.Run,
            scopeId: "run-100",
            sourceId: "catalog-api",
            authorizationScope: "public",
            taskKind: "price.query");
        DedupKey keyOtherTenant = new(otherTenantScope, Encoding.UTF8.GetBytes("GET:/product/1001"), identicalCollisionFingerprint);
        Assert.NotEqual(keyA, keyOtherTenant);
    }
}
