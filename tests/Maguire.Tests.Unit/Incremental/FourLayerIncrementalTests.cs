using System.Text;
using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Ports;
using Maguire.Runtime.Incremental;
using Xunit;

namespace Maguire.Tests.Unit.Incremental;

public sealed class FourLayerIncrementalTests
{
    [Fact]
    public void RefreshGroupScheduler_Never_Exceeds_MaxSlaInterval_And_Resets_On_Change()
    {
        RefreshGroupPolicy policy = new(
            "price-tier-a",
            MinInterval: TimeSpan.FromMinutes(1),
            MaxSlaInterval: TimeSpan.FromMinutes(15),
            BackoffMultiplierOnUnchanged: 2.0);

        DateTimeOffset t0 = new(2026, 12, 17, 12, 0, 0, TimeSpan.Zero);
        int unchanged = 0;

        for (int i = 0; i < 60; i++)
        {
            RefreshScheduleDecision decision = RefreshGroupScheduler.ComputeNextCheckAt(policy, t0, changed: false, unchanged);
            Assert.True(decision.AppliedInterval >= policy.MinInterval);
            Assert.True(decision.AppliedInterval <= policy.MaxSlaInterval);
            Assert.Equal(t0 + decision.AppliedInterval, decision.NextCheckAtUtc);
            unchanged = decision.NextConsecutiveUnchangedCount;
        }

        // After many unchanged cycles, it stays strictly capped at 15 minutes (never infinity).
        RefreshScheduleDecision capped = RefreshGroupScheduler.ComputeNextCheckAt(policy, t0, changed: false, unchanged);
        Assert.Equal(TimeSpan.FromMinutes(15), capped.AppliedInterval);

        // When a business change is detected, cadence immediately resets to MinInterval.
        RefreshScheduleDecision onChange = RefreshGroupScheduler.ComputeNextCheckAt(policy, t0, changed: true, unchanged);
        Assert.Equal(TimeSpan.FromMinutes(1), onChange.AppliedInterval);
        Assert.Equal(0, onChange.NextConsecutiveUnchangedCount);
    }

    [Fact]
    public void CanonicalBusinessFieldEncoder_Normalizes_Decimals_Nulls_Utc_And_FieldOrder()
    {
        CanonicalBusinessFieldEncoder a = new(schemaVersion: 1);
        a.WriteString("SKU-100")
            .WriteDecimal(199.50m)
            .WriteInt64(42)
            .WriteBoolean(true)
            .WriteNull()
            .WriteUtcTimestamp(new DateTimeOffset(2026, 12, 17, 12, 0, 0, TimeSpan.Zero));

        CanonicalBusinessFieldEncoder b = new(schemaVersion: 1);
        b.WriteString("SKU-100")
            .WriteDecimal(199.5m)
            .WriteInt64(42)
            .WriteBoolean(true)
            .WriteNull()
            .WriteUtcTimestamp(new DateTimeOffset(2026, 12, 17, 20, 0, 0, TimeSpan.FromHours(8)));

        Assert.Equal(a.ComputeBusinessHashHex(), b.ComputeBusinessHashHex());

        // -0.00m vs 0m normalize identically
        a.Reset(1);
        a.WriteDecimal(-0.00m);
        b.Reset(1);
        b.WriteDecimal(0m);
        Assert.Equal(a.ComputeBusinessHashHex(), b.ComputeBusinessHashHex());

        // Null vs empty string MUST differ
        a.Reset(1);
        a.WriteNull();
        b.Reset(1);
        b.WriteString(string.Empty);
        Assert.NotEqual(a.ComputeBusinessHashHex(), b.ComputeBusinessHashHex());

        // Field order MUST change hash
        a.Reset(1);
        a.WriteString("A").WriteString("B");
        b.Reset(1);
        b.WriteString("B").WriteString("A");
        Assert.NotEqual(a.ComputeBusinessHashHex(), b.ComputeBusinessHashHex());
    }

    [Fact]
    public async Task HttpValidatorCache_Reuses_304_On_Same_Schema_And_Forces_Reparse_On_Schema_Upgrade()
    {
        InMemoryIncrementalStore store = new();
        HttpValidatorCache cache = new(store);

        HttpValidatorCacheKey v1Key = new(
            new TenantId("t1"),
            "catalog",
            "public",
            "/api/conditional-product/SKU-1",
            "accept-encoding",
            ParserSchemaVersion: 1);

        byte[] rawBytes = Encoding.UTF8.GetBytes("{\"sku\":\"SKU-1\",\"price\":100.00}");
        ConditionalResponseEvaluation initial = await cache.EvaluateAndRecordAsync(
            v1Key,
            System.Net.HttpStatusCode.OK,
            priorEntry: null,
            responseETag: "\"etag-v1\"",
            responseLastModifiedUtc: null,
            responseBodyBytes: rawBytes,
            parsedPayloadUtf8Json: rawBytes,
            businessHash: "hash-1",
            TestContext.Current.CancellationToken);

        Assert.False(initial.UsedCachedPayload);
        Assert.NotNull(initial.Entry);

        // Same ParserSchemaVersion (1): conditional headers include If-None-Match, 304 reuses cache
        (HttpValidatorEntry? hitEntry, IReadOnlyDictionary<string, string> hitHeaders) =
            await cache.PrepareConditionalHeadersAsync(v1Key, TestContext.Current.CancellationToken);
        Assert.NotNull(hitEntry);
        Assert.Equal("\"etag-v1\"", hitHeaders["If-None-Match"]);

        ConditionalResponseEvaluation on304 = await cache.EvaluateAndRecordAsync(
            v1Key,
            System.Net.HttpStatusCode.NotModified,
            hitEntry,
            "\"etag-v1\"",
            null,
            responseBodyBytes: null,
            parsedPayloadUtf8Json: null,
            businessHash: null,
            TestContext.Current.CancellationToken);
        Assert.True(on304.UsedCachedPayload);
        Assert.False(on304.RequiresFullReparse);
        Assert.True(on304.EffectivePayloadUtf8Json!.Value.Span.SequenceEqual(rawBytes));

        // Upgraded ParserSchemaVersion (2): conditional headers omitted and 304 forces full re-parse
        HttpValidatorCacheKey v2Key = v1Key with { ParserSchemaVersion = 2 };
        (HttpValidatorEntry? missEntry, IReadOnlyDictionary<string, string> missHeaders) =
            await cache.PrepareConditionalHeadersAsync(v2Key, TestContext.Current.CancellationToken);
        Assert.Null(missEntry);
        Assert.Empty(missHeaders);

        ConditionalResponseEvaluation forced = await cache.EvaluateAndRecordAsync(
            v2Key,
            System.Net.HttpStatusCode.NotModified,
            hitEntry,
            "\"etag-v1\"",
            null,
            responseBodyBytes: null,
            parsedPayloadUtf8Json: null,
            businessHash: null,
            TestContext.Current.CancellationToken);
        Assert.False(forced.UsedCachedPayload);
        Assert.True(forced.RequiresFullReparse);
    }

    [Fact]
    public void WindowedPaginationReconciler_Deduplicates_Overlap_And_Never_Deletes_On_Partial_Miss()
    {
        WindowedPaginationReconciler reconciler = new(overlapWindowSize: 3);
        IReadOnlyList<string> page1 = reconciler.AcceptPage(["k1", "k2", "k3"]);
        IReadOnlyList<string> page2 = reconciler.AcceptPage(["k2", "k3", "k4"]); // overlap k2, k3

        Assert.Equal(["k1", "k2", "k3"], page1);
        Assert.Equal(["k4"], page2);

        HashSet<string> known = ["k1", "k2", "k3", "k4", "k5"];
        IReadOnlySet<string> partialDeletions = reconciler.ComputeConfirmedDeletions(known, isFullSweepCompleted: false);
        Assert.Empty(partialDeletions);

        IReadOnlySet<string> explicitDeletions = reconciler.ComputeConfirmedDeletions(known, isFullSweepCompleted: false, ["k5"]);
        Assert.Equal(["k5"], explicitDeletions);

        IReadOnlySet<string> fullSweepDeletions = reconciler.ComputeConfirmedDeletions(known, isFullSweepCompleted: true);
        Assert.Equal(["k5"], fullSweepDeletions);
    }

    [Fact]
    public async Task ContentStreamHasher_Computes_SinglePass_Digest_And_Skips_Redundant_Storage_On_Match()
    {
        byte[] payload = Encoding.UTF8.GetBytes("{\"sku\":\"SKU-9\",\"price\":55.25}");
        await using MemoryStream ms = new(payload);
        ContentDigestResult streamDigest = await ContentStreamHasher.HashStreamAsync(ms, parserSchemaVersion: 1, TestContext.Current.CancellationToken);
        ContentDigestResult memDigest = ContentStreamHasher.HashMemory(payload, parserSchemaVersion: 1);

        Assert.Equal(memDigest.Sha256LowerHex, streamDigest.Sha256LowerHex);
        Assert.Equal(payload.Length, streamDigest.TotalBytes);

        HttpValidatorEntry cached = new(
            new HttpValidatorCacheKey(new TenantId("t1"), "src", "pub", "/p", "none", 1),
            "\"e1\"",
            null,
            memDigest.Sha256LowerHex,
            payload,
            "bh",
            DateTimeOffset.UtcNow);

        Assert.True(ContentStreamHasher.ShouldSkipRawStorage(cached, streamDigest));
        Assert.False(ContentStreamHasher.ShouldSkipRawStorage(cached, streamDigest with { ParserSchemaVersion = 2 }));
    }

    private sealed class InMemoryIncrementalStore : IIncrementalStateStore
    {
        private readonly Dictionary<HttpValidatorCacheKey, HttpValidatorEntry> _validators = new();

        public ValueTask<HttpValidatorEntry?> GetHttpValidatorAsync(HttpValidatorCacheKey key, CancellationToken ct = default) =>
            ValueTask.FromResult(_validators.GetValueOrDefault(key));

        public ValueTask UpsertHttpValidatorAsync(HttpValidatorEntry entry, CancellationToken ct = default)
        {
            _validators[entry.Key] = entry;
            return ValueTask.CompletedTask;
        }

        public ValueTask<EntityUpsertOutcome> UpsertEntityStateAsync(EntityUpsertRequest request, CancellationToken ct = default) =>
            throw new NotSupportedException();

        public ValueTask<EntityStateRecord?> GetEntityStateAsync(TenantId tenantId, string sourceId, string entityType, string entityKey, CancellationToken ct = default) =>
            throw new NotSupportedException();

        public ValueTask<IReadOnlyList<EntityHistoryRecord>> GetEntityHistoryAsync(TenantId tenantId, string sourceId, string entityType, string entityKey, CancellationToken ct = default) =>
            throw new NotSupportedException();
    }
}
