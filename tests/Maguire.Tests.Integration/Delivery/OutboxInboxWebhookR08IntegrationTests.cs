using System.Text;
using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Ports;
using Maguire.Benchmarks.WorkloadServer;
using Maguire.Delivery;
using Maguire.Persistence.PostgreSql;
using Maguire.Persistence.Sqlite;
using Maguire.Tests.Integration.Persistence;
using Xunit;

namespace Maguire.Tests.Integration.Delivery;

public sealed class OutboxInboxWebhookR08IntegrationTests
{
    public static TheoryData<StoreBackend> Backends() =>
    [
        StoreBackend.Sqlite,
        StoreBackend.PostgreSql,
    ];

    [Theory]
    [MemberData(nameof(Backends))]
    public async Task R08_ConfirmLoss_Retry_InboxDedup_DeadLetter_And_AuditedReplay_On_Real_Stores(StoreBackend backend)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;

        await using FrontierStoreFixture fixture = await FrontierStoreFixture.CreateAsync(backend, ct);
        await using SyntheticWorkloadServer server = await SyntheticWorkloadServer.StartAsync(ct: ct);

        IAsyncDisposable deliveryDisposable;
        IOutboxStore outboxStore;
        IInboxStore inboxStore;
        ISubscriptionStore subStore;

        if (backend == StoreBackend.Sqlite)
        {
            SqliteDeliveryStore s = new(fixture.ConnectionString);
            deliveryDisposable = s;
            outboxStore = s;
            inboxStore = s;
            subStore = s;
        }
        else
        {
            PostgresDeliveryStore p = new(fixture.ConnectionString);
            deliveryDisposable = p;
            outboxStore = p;
            inboxStore = p;
            subStore = p;
        }

        try
        {
            const string secret = "maguire-webhook-secret";
            server.Stats.ConfigureWebhookReceiver(secret: secret);

            TenantId tenant = new("tenant-r08");
            await subStore.UpsertSubscriptionAsync(new DeliverySubscription(
                "wh-sub-1",
                tenant,
                SubscriptionKind.Webhook,
                $"{server.BaseUri}api/webhook-receiver",
                secret,
                "entity.",
                IsActive: true,
                DateTimeOffset.UtcNow), ct);

            using WebhookDeliveryTransport transport = new(options: new WebhookTransportOptions
            {
                RequestTimeout = TimeSpan.FromSeconds(2),
                SecurityPolicy = new WebhookSecurityPolicy
                {
                    AllowedLoopbackAuthorities = new HashSet<string>([server.Authority], StringComparer.OrdinalIgnoreCase),
                },
            });

            DateTimeOffset clockNow = DateTimeOffset.UtcNow.AddSeconds(1);
            ManualTimeProvider clock = new(clockNow);
            OutboxDispatcher dispatcher = new(outboxStore, subStore, [transport], new OutboxDispatcherOptions
            {
                MaxAttempts = 3,
                BaseRetryDelay = TimeSpan.FromMilliseconds(20),
                MaxRetryDelay = TimeSpan.FromMilliseconds(50),
                MaxJitter = TimeSpan.FromMilliseconds(5),
                TimeProvider = clock,
            });
            InboxProcessor inbox = new(inboxStore);

            // 1. Confirm-loss scenario: receiver receives payload #1, returns 500 before OutboxDispatcher sees 200 ACK.
            EventId ev1 = new(9001);
            await outboxStore.EnqueueAsync(ev1, new RunId(1), new GlobalTaskId(1), "entity.changed", Encoding.UTF8.GetBytes("{\"tenantId\":\"tenant-r08\",\"sku\":\"SKU-1\"}"), tenant, ct);

            await AdvanceClockPastDueAsync(clock, outboxStore, ev1, ct);
            server.Stats.ConfigureWebhookReceiver(secret: secret, confirmLossNextCount: 1);
            OutboxDispatchSummary s1 = await dispatcher.DispatchDueOnceAsync(ct);
            Assert.Equal(1, s1.Claimed);
            Assert.Equal(0, s1.Succeeded);
            Assert.Equal(1, s1.Retrying);

            OutboxEventRecord? ev1Mid = await outboxStore.GetEventAsync(ev1, ct);
            Assert.Equal(OutboxDeliveryState.RetryWait, ev1Mid!.DeliveryState);

            // Advance clock past backoff -> OutboxDispatcher re-sends -> succeeds
            await AdvanceClockPastDueAsync(clock, outboxStore, ev1, ct);
            OutboxDispatchSummary s2 = await dispatcher.DispatchDueOnceAsync(ct);
            Assert.Equal(1, s2.Succeeded);

            // Receiver saw 2 HTTP deliveries (both with valid HMAC signatures); InboxProcessor deduplicates to 1 side effect!
            RecordedWebhookDelivery[] ev1Deliveries = server.Stats.WebhookDeliveries
                .Where(static d => d.EventId == "9001")
                .ToArray();
            Assert.Equal(2, ev1Deliveries.Length);
            Assert.All(ev1Deliveries, static d => Assert.True(d.SignatureValid));

            int businessSideEffects = 0;
            foreach (RecordedWebhookDelivery d in ev1Deliveries)
            {
                await inbox.ProcessAsync("wh-consumer", new EventId(long.Parse(d.EventId)), _ =>
                {
                    businessSideEffects++;
                    return ValueTask.CompletedTask;
                }, ct);
            }

            Assert.Equal(1, businessSideEffects);
            Assert.Equal(1, inbox.ProcessedCount);
            Assert.Equal(1, inbox.DeduplicatedCount);

            // 2. Unreachable/500 failure -> retries up to MaxAttempts=3 -> DeadLetter -> audited ReplayDeadLetterAsync -> Succeeded!
            EventId ev2 = new(9002);
            await outboxStore.EnqueueAsync(ev2, new RunId(1), new GlobalTaskId(2), "entity.changed", Encoding.UTF8.GetBytes("{\"tenantId\":\"tenant-r08\",\"sku\":\"SKU-2\"}"), tenant, ct);
            server.Stats.ConfigureWebhookReceiver(secret: secret, failNextCount: 10);

            for (int attempt = 1; attempt <= 3; attempt++)
            {
                await AdvanceClockPastDueAsync(clock, outboxStore, ev2, ct);
                OutboxDispatchSummary stepSummary = await dispatcher.DispatchDueOnceAsync(ct);
                Assert.Equal(1, stepSummary.Claimed);

                OutboxEventRecord? stepRec = await outboxStore.GetEventAsync(ev2, ct);
                Assert.NotNull(stepRec);
                Assert.Equal(attempt, stepRec.Attempts);
                Assert.Equal(
                    attempt < 3 ? OutboxDeliveryState.RetryWait : OutboxDeliveryState.DeadLetter,
                    stepRec.DeliveryState);
            }

            OutboxEventRecord? ev2Dlq = await outboxStore.GetEventAsync(ev2, ct);
            Assert.NotNull(ev2Dlq);
            Assert.Equal(OutboxDeliveryState.DeadLetter, ev2Dlq.DeliveryState);
            Assert.Equal(3, ev2Dlq.Attempts);

            IReadOnlyList<DeliveryAttemptRecord> auditRows = await outboxStore.GetDeliveriesAsync(ev2, ct);
            Assert.Equal(3, auditRows.Count);
            Assert.Equal(DeliveryAttemptStatus.DeadLettered, auditRows[^1].Status);

            // Fix receiver & replay dead letter
            server.Stats.ConfigureWebhookReceiver(secret: secret, failNextCount: 0);
            bool replayed = await outboxStore.ReplayDeadLetterAsync(ev2, "ops-engineer", clock.GetUtcNow(), ct);
            Assert.True(replayed);

            await AdvanceClockPastDueAsync(clock, outboxStore, ev2, ct);
            OutboxDispatchSummary replayDispatch = await dispatcher.DispatchDueOnceAsync(ct);
            Assert.Equal(1, replayDispatch.Succeeded);

            OutboxEventRecord? ev2Done = await outboxStore.GetEventAsync(ev2, ct);
            Assert.Equal(OutboxDeliveryState.Succeeded, ev2Done!.DeliveryState);

            // 3. SSRF block verification (metadata IP blocked immediately as permanent failure)
            DeliveryResult ssrf = await transport.DeliverAsync(
                new DeliverySubscription("ssrf", tenant, SubscriptionKind.Webhook, "http://169.254.169.254/latest/meta-data", secret, null, true, DateTimeOffset.UtcNow),
                new DeliveryMessage(new EventId(9003), new RunId(1), new GlobalTaskId(3), "entity.changed", Encoding.UTF8.GetBytes("{}"), DateTimeOffset.UtcNow),
                ct);
            Assert.False(ssrf.Delivered);
            Assert.True(ssrf.IsPermanentFailure);

            // 4. Multi-tenant isolation: Tenant B subscription MUST NEVER receive Tenant A's event,
            //    and missing-tenant events fail closed without routing to any tenant subscription!
            await using SyntheticWorkloadServer tenantBServer = await SyntheticWorkloadServer.StartAsync(ct: ct);
            tenantBServer.Stats.ConfigureWebhookReceiver(secret: "tenant-b-secret");
            await subStore.UpsertSubscriptionAsync(new DeliverySubscription(
                "wh-sub-tenant-b",
                new TenantId("tenant-b"),
                SubscriptionKind.Webhook,
                $"{tenantBServer.BaseUri}api/webhook-receiver",
                "tenant-b-secret",
                "entity.",
                IsActive: true,
                DateTimeOffset.UtcNow), ct);

            using WebhookDeliveryTransport multiTenantTransport = new(options: new WebhookTransportOptions
            {
                RequestTimeout = TimeSpan.FromSeconds(2),
                SecurityPolicy = new WebhookSecurityPolicy
                {
                    AllowedLoopbackAuthorities = new HashSet<string>([server.Authority, tenantBServer.Authority], StringComparer.OrdinalIgnoreCase),
                },
            });
            OutboxDispatcher isolatedDispatcher = new(outboxStore, subStore, [multiTenantTransport], new OutboxDispatcherOptions
            {
                MaxAttempts = 2,
                BaseRetryDelay = TimeSpan.FromMilliseconds(10),
                MaxRetryDelay = TimeSpan.FromMilliseconds(20),
                MaxJitter = TimeSpan.Zero,
                TimeProvider = clock,
            });

            EventId evTenantA = new(9004);
            await outboxStore.EnqueueAsync(evTenantA, new RunId(1), new GlobalTaskId(4), "entity.changed", Encoding.UTF8.GetBytes("{\"tenantId\":\"tenant-r08\",\"sku\":\"SKU-ISO\"}"), tenant, ct);
            await AdvanceClockPastDueAsync(clock, outboxStore, evTenantA, ct);
            OutboxDispatchSummary isoSummary = await isolatedDispatcher.DispatchDueOnceAsync(ct);
            Assert.Equal(1, isoSummary.Succeeded);
            Assert.Contains(server.Stats.WebhookDeliveries, static d => d.EventId == "9004");
            Assert.Empty(tenantBServer.Stats.WebhookDeliveries);

            // Missing tenant attribution fails closed as __unroutable__ and never leaks to Tenant A or Tenant B.
            EventId evNoTenant = new(9005);
            await outboxStore.EnqueueAsync(evNoTenant, new RunId(1), new GlobalTaskId(5), "entity.changed", Encoding.UTF8.GetBytes("{\"sku\":\"NO-TENANT\"}"), ct);
            await AdvanceClockPastDueAsync(clock, outboxStore, evNoTenant, ct);
            OutboxDispatchSummary noTenantSummary = await isolatedDispatcher.DispatchDueOnceAsync(ct);
            Assert.Equal(0, noTenantSummary.Succeeded);
            Assert.Equal(1, noTenantSummary.Retrying);
            Assert.DoesNotContain(server.Stats.WebhookDeliveries, static d => d.EventId == "9005");
            Assert.Empty(tenantBServer.Stats.WebhookDeliveries);
        }
        finally
        {
            await deliveryDisposable.DisposeAsync();
        }
    }

    private static async ValueTask AdvanceClockPastDueAsync(
        ManualTimeProvider clock,
        IOutboxStore store,
        EventId eventId,
        CancellationToken ct)
    {
        if (store is PostgresDeliveryStore)
        {
            // PostgresDeliveryStore uses authoritative PG clock_timestamp() for available_at; wait past the 50ms test backoff.
            OutboxEventRecord? pgRec = await store.GetEventAsync(eventId, ct);
            if (pgRec is not null && pgRec.DeliveryState == OutboxDeliveryState.RetryWait)
            {
                await Task.Delay(TimeSpan.FromMilliseconds(80), ct);
            }

            return;
        }

        OutboxEventRecord? record = await store.GetEventAsync(eventId, ct);
        DateTimeOffset floor = DateTimeOffset.UtcNow;
        if (record is not null && record.AvailableAtUtc > floor)
        {
            floor = record.AvailableAtUtc;
        }

        if (clock.GetUtcNow() > floor)
        {
            floor = clock.GetUtcNow();
        }

        clock.Set(floor.AddSeconds(2));
    }

    private sealed class ManualTimeProvider(DateTimeOffset start) : TimeProvider
    {
        private DateTimeOffset _now = start;
        public override DateTimeOffset GetUtcNow() => _now;
        public void Set(DateTimeOffset value) => _now = value;
    }
}
