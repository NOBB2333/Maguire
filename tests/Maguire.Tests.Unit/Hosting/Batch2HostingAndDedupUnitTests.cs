using System.Collections.Concurrent;
using System.IO.Hashing;
using System.Text;
using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Lifecycle;
using Maguire.Abstractions.Models;
using Maguire.Abstractions.Ports;
using Maguire.Delivery;
using Maguire.Frontier;
using Maguire.Hosting.Api;
using Maguire.Hosting.Grpc;
using Maguire.Hosting.Plugins.Development;
using Maguire.Hosting.Plugins.Loading;
using Maguire.Hosting.Plugins.Packaging;
using Maguire.Hosting.Plugins.Registry;
using Maguire.Hosting.Server;
using Xunit;

namespace Maguire.Tests.Unit.Hosting;

public sealed class Batch2HostingAndDedupUnitTests
{
    [Fact]
    public void DedupKeyFingerprint_Matches_SystemIoHashing_XxHash128_Across_All_Length_Regimes()
    {
        for (int len = 0; len <= 300; len++)
        {
            byte[] data = new byte[len];
            for (int i = 0; i < len; i++)
            {
                data[i] = unchecked((byte)((i * 31) + 17));
            }

            UInt128 expected = XxHash128.HashToUInt128(data);
            UInt128 actual = DedupKeyFingerprint.ComputeXxHash128(data);
            Assert.Equal(expected, actual);
        }

        foreach (int len in new[] { 512, 1024, 1025, 2048, 4096 })
        {
            byte[] data = new byte[len];
            Random.Shared.NextBytes(data);
            UInt128 expected = XxHash128.HashToUInt128(data);
            UInt128 actual = DedupKeyFingerprint.ComputeXxHash128(data);
            Assert.Equal(expected, actual);
        }

        DedupScope scope = new(
            new TenantId("tenant-alpha"),
            DedupScopeKind.Run,
            "42",
            "src-1",
            "tenant:tenant-alpha",
            "price.fast");
        byte[] canonical = Encoding.UTF8.GetBytes("canonical-key-payload");
        Assert.Equal(
            DedupKeyFactory.ComputeFingerprint(scope, canonical),
            DedupKeyFingerprint.ComputeFingerprint(scope, canonical));
    }

    [Fact]
    public void WorkerHostedService_PartitionEpochGuard_DoesNotEvictOrCancelNewerEpoch()
    {
        ConcurrentDictionary<int, MaguireWorkerHostedService.PartitionEpochSlot> owned = new();
        using CancellationTokenSource cts1 = new();
        using CancellationTokenSource cts2 = new();

        PartitionOwnership ownership1 = new(
            new PartitionId(3),
            new WorkerId("w-1"),
            new OwnerEpoch(1),
            DateTimeOffset.UtcNow.AddSeconds(-1),
            RebalancePhase.Active);
        PartitionOwnership ownership2 = new(
            new PartitionId(3),
            new WorkerId("w-1"),
            new OwnerEpoch(2),
            DateTimeOffset.UtcNow.AddSeconds(30),
            RebalancePhase.Active);

        owned[3] = new MaguireWorkerHostedService.PartitionEpochSlot(ownership2, cts2);

        // Stale renewal failure for epoch 1 MUST NOT evict or cancel epoch 2.
        bool evictedStale = MaguireWorkerHostedService.TryEvictStalePartitionSlot(owned, 3, new OwnerEpoch(1), out _);
        Assert.False(evictedStale);
        Assert.True(owned.ContainsKey(3));
        Assert.False(cts2.IsCancellationRequested);

        // Renewal failure matching current epoch 2 MUST evict and cancel cts2.
        bool evictedCurrent = MaguireWorkerHostedService.TryEvictStalePartitionSlot(owned, 3, new OwnerEpoch(2), out var evicted);
        Assert.True(evictedCurrent);
        Assert.NotNull(evicted);
        Assert.False(owned.ContainsKey(3));
        Assert.True(cts2.IsCancellationRequested);
        Assert.False(cts1.IsCancellationRequested);
    }

    [Fact]
    public void GrpcRegisterWorker_TryParsePluginVersion_PreservesContentHashAfterHashDelimiter()
    {
        SpiderVersionId original = new("acme.catalog", "1.2.3-beta.1", "sha256:abcdef0123456789");
        Assert.True(MaguireClusterGrpcService.TryParsePluginVersion(original.ToString(), out SpiderVersionId? parsed));
        Assert.Equal(original, parsed);

        Assert.True(MaguireClusterGrpcService.TryParsePluginVersion("acme.catalog@1.2.3@sha256:legacy", out SpiderVersionId? legacy));
        Assert.Equal(new SpiderVersionId("acme.catalog", "1.2.3", "sha256:legacy"), legacy);

        Assert.True(MaguireClusterGrpcService.TryParsePluginVersion("acme.catalog@1.2.3", out SpiderVersionId? bare));
        Assert.Equal(new SpiderVersionId("acme.catalog", "1.2.3", "sha256:unknown"), bare);

        Assert.False(MaguireClusterGrpcService.TryParsePluginVersion("invalid-without-at", out _));
    }

    [Fact]
    public void FormatSseEvent_SplitsMultilinePayloadsIntoPerLineDataFrames()
    {
        string formatted = MaguireOpenControlExtensions.FormatSseEvent(
            "42",
            "run.progress",
            "{\n  \"line1\": true,\r\n  \"line2\": false\r}");

        Assert.Equal(
            "id: 42\nevent: run.progress\ndata: {\ndata:   \"line1\": true,\ndata:   \"line2\": false\ndata: }\n\n",
            formatted);
    }

    [Fact]
    public async Task WebhookDeliveryTransport_FailsClosed_WhenTenantSecretResolverReturnsNull()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        bool resolverInvoked = false;

        using WebhookDeliveryTransport transport = new(
            options: new WebhookTransportOptions
            {
                SecurityPolicy = new WebhookSecurityPolicy
                {
                    AllowedLoopbackAuthorities = new HashSet<string>(["127.0.0.1:65500"], StringComparer.OrdinalIgnoreCase),
                },
            },
            tenantSecretResolver: (tenant, secretRef, _) =>
            {
                resolverInvoked = true;
                return ValueTask.FromResult<string?>(null);
            });

        DeliverySubscription sub = new(
            "sub-missing-secret",
            new TenantId("tenant-x"),
            SubscriptionKind.Webhook,
            "http://127.0.0.1:65500/webhook",
            "missing-secret-ref",
            null,
            IsActive: true,
            DateTimeOffset.UtcNow);
        DeliveryMessage msg = new(
            new EventId(1),
            new RunId(1),
            new GlobalTaskId(1),
            "entity.changed",
            Encoding.UTF8.GetBytes("{\"tenantId\":\"tenant-x\"}"),
            DateTimeOffset.UtcNow);

        DeliveryResult result = await transport.DeliverAsync(sub, msg, ct);
        Assert.True(resolverInvoked);
        Assert.False(result.Delivered);
        Assert.False(result.IsPermanentFailure);
        Assert.Contains("missing-secret-ref", result.ErrorMessage, StringComparison.Ordinal);
    }
}
