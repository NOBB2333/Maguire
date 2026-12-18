using System.Net;
using System.Text;
using System.Text.Json;
using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Ports;
using Maguire.Benchmarks.WorkloadServer;
using Maguire.Persistence.PostgreSql;
using Maguire.Persistence.Sqlite;
using Maguire.Runtime.Incremental;
using Maguire.Tests.Integration.Persistence;
using Xunit;

namespace Maguire.Tests.Integration.Incremental;

public sealed class IncrementalP16IntegrationTests
{
    public static TheoryData<StoreBackend> Backends() =>
    [
        StoreBackend.Sqlite,
        StoreBackend.PostgreSql,
    ];

    [Theory]
    [MemberData(nameof(Backends))]
    public async Task P16_EndToEnd_Zero_Ten_Percent_And_SchemaUpgrade_On_Real_Stores_And_Kestrel(StoreBackend backend)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;

        await using FrontierStoreFixture fixture = await FrontierStoreFixture.CreateAsync(backend, ct);
        await using SyntheticWorkloadServer server = await SyntheticWorkloadServer.StartAsync(ct: ct);

        IIncrementalStateStore incrementalStore = backend == StoreBackend.Sqlite
            ? new SqliteIncrementalStateStore(fixture.ConnectionString)
            : new PostgresIncrementalStateStore(fixture.ConnectionString);
        IOutboxStore outboxStore = backend == StoreBackend.Sqlite
            ? new SqliteDeliveryStore(fixture.ConnectionString)
            : new PostgresDeliveryStore(fixture.ConnectionString);

        try
        {
            const int productCount = 50;
            for (int i = 1; i <= productCount; i++)
            {
                server.Stats.ConfigureConditionalProduct($"SKU-{i:D3}", 100.00m + i, "v1");
            }

            using HttpClient http = new() { BaseAddress = server.BaseUri };
            HttpValidatorCache validatorCache = new(incrementalStore);
            IncrementalEntityEvaluator evaluator = new(incrementalStore);
            TenantId tenant = new("tenant-p16");
            long nextEventId = 1000;

            async Task<(int NotModifiedCount, int ChangedCount, long BodyBytesDownloaded)> RunPassAsync(
                long runIdVal,
                int schemaVersion,
                bool force200 = false)
            {
                int notMod = 0;
                int changed = 0;
                long bodyBytes = 0;

                for (int i = 1; i <= productCount; i++)
                {
                    string sku = $"SKU-{i:D3}";
                    string path = force200 ? $"/api/conditional-product/{sku}?always200=true" : $"/api/conditional-product/{sku}";
                    HttpValidatorCacheKey cacheKey = new(tenant, "catalog", "public", $"/api/conditional-product/{sku}", "none", schemaVersion);

                    (HttpValidatorEntry? cached, IReadOnlyDictionary<string, string> condHeaders) =
                        await validatorCache.PrepareConditionalHeadersAsync(cacheKey, ct);

                    using HttpRequestMessage req = new(HttpMethod.Get, path);
                    foreach (KeyValuePair<string, string> h in condHeaders)
                    {
                        req.Headers.TryAddWithoutValidation(h.Key, h.Value);
                    }

                    using HttpResponseMessage resp = await http.SendAsync(req, ct);
                    string? etag = resp.Headers.ETag?.Tag ?? (resp.Headers.TryGetValues("ETag", out IEnumerable<string>? vals) ? vals.FirstOrDefault() : null);

                    ReadOnlyMemory<byte> effectiveJson;
                    if (resp.StatusCode == HttpStatusCode.NotModified)
                    {
                        notMod++;
                        ConditionalResponseEvaluation eval = await validatorCache.EvaluateAndRecordAsync(
                            cacheKey,
                            resp.StatusCode,
                            cached,
                            etag,
                            null,
                            null,
                            null,
                            null,
                            ct);
                        Assert.True(eval.UsedCachedPayload);
                        effectiveJson = eval.EffectivePayloadUtf8Json!.Value;
                    }
                    else
                    {
                        Assert.Equal(HttpStatusCode.OK, resp.StatusCode);
                        byte[] raw = await resp.Content.ReadAsByteArrayAsync(ct);
                        bodyBytes += raw.Length;

                        using JsonDocument doc = JsonDocument.Parse(raw);
                        decimal price = doc.RootElement.GetProperty("price").GetDecimal();
                        string title = doc.RootElement.GetProperty("title").GetString()!;

                        CanonicalBusinessFieldEncoder encoder = new(schemaVersion: 1);
                        encoder.WriteString(sku).WriteString(title).WriteDecimal(price);
                        string bh = encoder.ComputeBusinessHashHex();

                        ConditionalResponseEvaluation eval = await validatorCache.EvaluateAndRecordAsync(
                            cacheKey,
                            resp.StatusCode,
                            cached,
                            etag,
                            null,
                            raw,
                            raw,
                            bh,
                            ct);
                        effectiveJson = eval.EffectivePayloadUtf8Json!.Value;
                    }

                    using JsonDocument effectiveDoc = JsonDocument.Parse(effectiveJson);
                    decimal effectivePrice = effectiveDoc.RootElement.GetProperty("price").GetDecimal();
                    string effectiveTitle = effectiveDoc.RootElement.GetProperty("title").GetString()!;

                    CanonicalBusinessFieldEncoder businessEncoder = new(schemaVersion: 1);
                    businessEncoder.WriteString(sku).WriteString(effectiveTitle).WriteDecimal(effectivePrice);
                    string businessHash = businessEncoder.ComputeBusinessHashHex();

                    EntityUpsertOutcome outcome = await evaluator.EvaluateAndUpsertAsync(
                        tenant,
                        "catalog",
                        "product",
                        sku,
                        businessHash,
                        schemaVersion,
                        effectiveJson,
                        new RunId(runIdVal),
                        new GlobalTaskId(i),
                        new EventId(++nextEventId),
                        ct);

                    if (outcome.Changed)
                    {
                        changed++;
                    }
                }

                return (notMod, changed, bodyBytes);
            }

            // Run 1: Initial collect -> 50 changed, 50 outbox events
            (int r1NotMod, int r1Changed, long r1Bytes) = await RunPassAsync(1, schemaVersion: 1);
            Assert.Equal(0, r1NotMod);
            Assert.Equal(50, r1Changed);
            Assert.True(r1Bytes > 0);
            Assert.Equal(50, await outboxStore.CountByTypeAsync("entity.changed", ct));

            // Run 2A: 0% change via HTTP 304 -> 0 body bytes downloaded, 0 new history rows, 0 new outbox events (P16)
            (int r2aNotMod, int r2aChanged, long r2aBytes) = await RunPassAsync(2, schemaVersion: 1);
            Assert.Equal(50, r2aNotMod);
            Assert.Equal(0, r2aChanged);
            Assert.Equal(0, r2aBytes);
            Assert.Equal(50, await outboxStore.CountByTypeAsync("entity.changed", ct));

            // Run 2B: 0% change via HTTP 200 identical payload (Layer 4 path) -> 0 new history rows, 0 new outbox events (P16)
            (int r2bNotMod, int r2bChanged, long r2bBytes) = await RunPassAsync(3, schemaVersion: 1, force200: true);
            Assert.Equal(0, r2bNotMod);
            Assert.Equal(0, r2bChanged);
            Assert.True(r2bBytes > 0);
            Assert.Equal(50, await outboxStore.CountByTypeAsync("entity.changed", ct));

            // Verify SKU-001 still has strictly 1 history row at version 1
            IReadOnlyList<EntityHistoryRecord> sku1Hist = await incrementalStore.GetEntityHistoryAsync(tenant, "catalog", "product", "SKU-001", ct);
            Assert.Single(sku1Hist);

            // Run 3: 10% change (5 prices updated) -> strictly 5 new history rows and 5 new outbox events
            for (int i = 1; i <= 5; i++)
            {
                server.Stats.ConfigureConditionalProduct($"SKU-{i:D3}", 250.00m + i, "v2");
            }

            (int r3NotMod, int r3Changed, _) = await RunPassAsync(4, schemaVersion: 1);
            Assert.Equal(45, r3NotMod);
            Assert.Equal(5, r3Changed);
            Assert.Equal(55, await outboxStore.CountByTypeAsync("entity.changed", ct));

            IReadOnlyList<EntityHistoryRecord> sku1HistAfter = await incrementalStore.GetEntityHistoryAsync(tenant, "catalog", "product", "SKU-001", ct);
            Assert.Equal(2, sku1HistAfter.Count);
            Assert.Equal(2, sku1HistAfter[1].EntityVersion);

            // Run 4: ParserSchemaVersion bumped (1 -> 2) -> invalidates 304 shortcut, re-fetches 50 x 200 OK cleanly
            (int r4NotMod, int r4Changed, long r4Bytes) = await RunPassAsync(5, schemaVersion: 2);
            Assert.Equal(0, r4NotMod);
            Assert.Equal(0, r4Changed); // BusinessHash still identical!
            Assert.True(r4Bytes > 0);
            Assert.Equal(55, await outboxStore.CountByTypeAsync("entity.changed", ct));
        }
        finally
        {
            await ((IAsyncDisposable)incrementalStore).DisposeAsync();
            await ((IAsyncDisposable)outboxStore).DisposeAsync();
        }
    }
}
