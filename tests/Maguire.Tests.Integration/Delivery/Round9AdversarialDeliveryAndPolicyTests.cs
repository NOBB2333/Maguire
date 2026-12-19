using System.Collections.Concurrent;
using System.Diagnostics;
using System.Net;
using System.Net.Http.Headers;
using System.Net.Http.Json;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Lifecycle;
using Maguire.Abstractions.Models;
using Maguire.Abstractions.Ports;
using Maguire.Benchmarks.WorkloadServer;
using Maguire.Delivery;
using Maguire.Persistence.PostgreSql;
using Maguire.Persistence.Sqlite;
using Maguire.Tests.Integration.Persistence;
using Maguire.Tests.Integration.Plugins;
using Microsoft.Data.Sqlite;
using Npgsql;
using Xunit;

namespace Maguire.Tests.Integration.Delivery;

public sealed class Round9AdversarialDeliveryAndPolicyTests
{
    public static TheoryData<StoreBackend> Backends() =>
    [
        StoreBackend.Sqlite,
        StoreBackend.PostgreSql,
    ];

    [Fact]
    public async Task L8_FirstSubscription_Postgres_Concurrent_Race_Locks_And_Allows_Only_Single_Winner()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using FrontierStoreFixture fixture = await FrontierStoreFixture.CreateAsync(StoreBackend.PostgreSql, ct);
        await using PostgresDeliveryStore store = new(fixture.ConnectionString);

        TenantId tenantA = new("tenant-a");
        TenantId tenantB = new("tenant-b");
        const string subId = "sub-race-1";

        await using NpgsqlConnection coordConn = new(fixture.ConnectionString);
        await coordConn.OpenAsync(ct);
        await using NpgsqlTransaction coordTx = await coordConn.BeginTransactionAsync(ct);

        await using (NpgsqlCommand lockCmd = new("LOCK TABLE events.subscription IN SHARE MODE;", coordConn, coordTx))
        {
            await lockCmd.ExecuteNonQueryAsync(ct);
        }

        DeliverySubscription subA = new(
            subId,
            tenantA,
            SubscriptionKind.Webhook,
            "https://dest-a.example.invalid/hook",
            "ref-a",
            "a.",
            IsActive: true,
            DateTimeOffset.UtcNow);
        DeliverySubscription subB = new(
            subId,
            tenantB,
            SubscriptionKind.Webhook,
            "https://dest-b.example.invalid/hook",
            "ref-b",
            "b.",
            IsActive: true,
            DateTimeOffset.UtcNow);

        Task<Exception?> taskA = CaptureUpsertAsync(store, subA, ct);
        Task<Exception?> taskB = CaptureUpsertAsync(store, subB, ct);

        // Poll pg_locks until BOTH RowExclusiveLock waiters are visibly blocked behind the SHARE lock!
        DateTimeOffset lockWaitDeadline = DateTimeOffset.UtcNow.AddSeconds(10);
        int blockedWaiters = 0;
        while (DateTimeOffset.UtcNow < lockWaitDeadline)
        {
            await using NpgsqlCommand pollCmd = new("""
                SELECT COUNT(*)
                FROM pg_locks l
                JOIN pg_class c ON c.oid = l.relation
                JOIN pg_namespace n ON n.oid = c.relnamespace
                WHERE n.nspname = 'events'
                  AND c.relname = 'subscription'
                  AND l.mode = 'RowExclusiveLock'
                  AND NOT l.granted;
                """, coordConn, coordTx);
            blockedWaiters = Convert.ToInt32(await pollCmd.ExecuteScalarAsync(ct));
            if (blockedWaiters >= 2)
            {
                break;
            }

            await Task.Delay(15, ct);
        }

        Assert.True(blockedWaiters >= 2, $"Expected 2 blocked RowExclusiveLock waiters in pg_locks, observed {blockedWaiters}.");

        // Release SHARE lock so both blocked INSERT ... ON CONFLICT transactions race at the exact same instant.
        await coordTx.CommitAsync(ct);

        Exception?[] results = await Task.WhenAll(taskA, taskB);
        int successes = results.Count(static ex => ex is null);
        Exception[] failures = results.Where(static ex => ex is not null).Cast<Exception>().ToArray();

        Assert.Equal(1, successes);
        Assert.Single(failures);
        Assert.IsType<UnauthorizedAccessException>(failures[0]);

        string winnerTenant = results[0] is null ? tenantA.Value : tenantB.Value;
        DeliverySubscription expectedWinner = results[0] is null ? subA : subB;

        // Verify 100% of persisted columns belong to the single winner (no mixed-tenant row!).
        await using (NpgsqlConnection verifyConn = new(fixture.ConnectionString))
        {
            await verifyConn.OpenAsync(ct);
            await using NpgsqlCommand rowCmd = new("""
                SELECT tenant_id, kind, destination, secret_ref, event_type_filter, is_active
                FROM events.subscription
                WHERE subscription_id = @sub_id;
                """, verifyConn);
            rowCmd.Parameters.AddWithValue("@sub_id", subId);

            await using NpgsqlDataReader reader = await rowCmd.ExecuteReaderAsync(ct);
            Assert.True(await reader.ReadAsync(ct));
            Assert.Equal(winnerTenant, reader.GetString(0));
            Assert.Equal((int)expectedWinner.Kind, reader.GetInt32(1));
            Assert.Equal(expectedWinner.Destination, reader.GetString(2));
            Assert.Equal(expectedWinner.SecretRef, reader.GetString(3));
            Assert.Equal(expectedWinner.EventTypeFilter, reader.GetString(4));
            Assert.Equal(expectedWinner.IsActive, reader.GetBoolean(5));
            Assert.False(await reader.ReadAsync(ct));
        }

        // Dispatching an event for winner vs loser delivers ONLY to the winner!
        TenantId loserTenant = results[0] is null ? tenantB : tenantA;
        RunRecord winnerRun = await fixture.RunStore.CreateRunAsync(
            new CreateRunRequest(new TenantId(winnerTenant), new SolutionId("sol"), new SpiderId("sp"), new SpiderVersionId("pkg", "1.0.0", "sha256:w"), InitialState: RunState.Running),
            ct);
        RunRecord loserRun = await fixture.RunStore.CreateRunAsync(
            new CreateRunRequest(loserTenant, new SolutionId("sol"), new SpiderId("sp"), new SpiderVersionId("pkg", "1.0.0", "sha256:l"), InitialState: RunState.Running),
            ct);

        List<(string SubscriptionId, string Destination)> delivered = [];
        DelegateTransport transport = new((sub, _) =>
        {
            lock (delivered)
            {
                delivered.Add((sub.SubscriptionId, sub.Destination));
            }

            return new DeliveryResult(true, false);
        });

        await store.EnqueueAsync(new EventId(9101), winnerRun.RunId, new GlobalTaskId(1), expectedWinner.EventTypeFilter + "evt", "{}"u8.ToArray(), ct);
        await store.EnqueueAsync(new EventId(9102), loserRun.RunId, new GlobalTaskId(2), "a.evt", "{}"u8.ToArray(), ct);

        OutboxDispatcher dispatcher = new(store, store, [transport], new OutboxDispatcherOptions
        {
            MaxAttempts = 1,
            BaseRetryDelay = TimeSpan.Zero,
            MaxRetryDelay = TimeSpan.Zero,
            MaxJitter = TimeSpan.Zero,
        });
        await dispatcher.DispatchDueOnceAsync(ct);

        Assert.Single(delivered);
        Assert.Equal((subId, expectedWinner.Destination), delivered[0]);
    }

    [Fact]
    public async Task L8_FirstSubscription_Sqlite_And_HostHttp_Concurrent_Race_Allows_Only_Single_Winner()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        string tempRoot = Path.Combine(Path.GetTempPath(), $"maguire_r9_subrace_{Guid.NewGuid():N}");
        Directory.CreateDirectory(tempRoot);

        try
        {
            string sqliteDb = Path.Combine(tempRoot, "sub_race.db");
            string sqliteConn = $"Data Source={sqliteDb};Mode=ReadWriteCreate;Cache=Shared";
            await using SqliteDeliveryStore sqliteStore = new(sqliteConn);
            await sqliteStore.InitializeAsync(ct);

            DeliverySubscription sA = new("sub-race-sqlite", new TenantId("tenant-a"), SubscriptionKind.Webhook, "https://a.invalid/h", "ref-a", "a.", true, DateTimeOffset.UtcNow);
            DeliverySubscription sB = new("sub-race-sqlite", new TenantId("tenant-b"), SubscriptionKind.Webhook, "https://b.invalid/h", "ref-b", "b.", true, DateTimeOffset.UtcNow);

            using Barrier barrier = new(2);
            Task<Exception?> rA = Task.Run(async () =>
            {
                barrier.SignalAndWait(ct);
                return await CaptureUpsertAsync(sqliteStore, sA, ct);
            }, ct);
            Task<Exception?> rB = Task.Run(async () =>
            {
                barrier.SignalAndWait(ct);
                return await CaptureUpsertAsync(sqliteStore, sB, ct);
            }, ct);

            Exception?[] sqliteResults = await Task.WhenAll(rA, rB);
            Assert.Equal(1, sqliteResults.Count(static e => e is null));
            Assert.Single(sqliteResults, static e => e is UnauthorizedAccessException);

            DeliverySubscription expected = sqliteResults[0] is null ? sA : sB;
            IReadOnlyList<DeliverySubscription> active = await sqliteStore.GetActiveSubscriptionsAsync(expected.TenantId, ct: ct);
            DeliverySubscription persisted = Assert.Single(active);
            Assert.Equal(expected.Destination, persisted.Destination);
            Assert.Equal(expected.SecretRef, persisted.SecretRef);
            Assert.Equal(expected.EventTypeFilter, persisted.EventTypeFilter);

            // Also verify concurrent HTTP POST /v1/subscriptions against live Maguire.Host (201 vs 403).
            await using SyntheticWorkloadServer webhookTarget = await SyntheticWorkloadServer.StartAsync(ct: ct);
            string hostDb = Path.Combine(tempRoot, "host_sub_race.db");
            string hostConn = $"Data Source={hostDb};Mode=ReadWriteCreate;Cache=Shared";
            string packagesRoot = Path.Combine(tempRoot, "packages");
            Directory.CreateDirectory(packagesRoot);

            const string tokenA = "r9-sub-a";
            const string tokenB = "r9-sub-b";
            string apiKeys = $"{tokenA}=tenant-a:false:runs:write,policies:write;{tokenB}=tenant-b:false:runs:write,policies:write";
            string masterKey = Convert.ToBase64String(RandomNumberGenerator.GetBytes(32));

            await using HostProcHandle host = await StartHostAsync(
                hostConn,
                packagesRoot,
                apiKeys,
                webhookTarget.Authority,
                allowLoopbackWebhooks: true,
                masterKey);

            using HttpClient httpA = CreateClient(host.HttpUrl, tokenA);
            using HttpClient httpB = CreateClient(host.HttpUrl, tokenB);

            using Barrier httpBarrier = new(2);
            Task<HttpStatusCode> httpCallA = Task.Run(async () =>
            {
                httpBarrier.SignalAndWait(ct);
                using HttpResponseMessage resp = await httpA.PostAsJsonAsync("/v1/subscriptions", new
                {
                    subscriptionId = "sub-http-race",
                    kind = "Webhook",
                    destination = $"{webhookTarget.BaseUri}api/webhook-receiver?t=a",
                    secretRef = "ref-a",
                }, ct);
                return resp.StatusCode;
            }, ct);
            Task<HttpStatusCode> httpCallB = Task.Run(async () =>
            {
                httpBarrier.SignalAndWait(ct);
                using HttpResponseMessage resp = await httpB.PostAsJsonAsync("/v1/subscriptions", new
                {
                    subscriptionId = "sub-http-race",
                    kind = "Webhook",
                    destination = $"{webhookTarget.BaseUri}api/webhook-receiver?t=b",
                    secretRef = "ref-b",
                }, ct);
                return resp.StatusCode;
            }, ct);

            HttpStatusCode[] httpCodes = await Task.WhenAll(httpCallA, httpCallB);
            Assert.Contains(HttpStatusCode.Created, httpCodes);
            Assert.Contains(HttpStatusCode.Forbidden, httpCodes);
        }
        finally
        {
            SqliteConnection.ClearAllPools();
            TryDeleteDirectory(tempRoot);
        }
    }

    [Theory]
    [MemberData(nameof(Backends))]
    public async Task L8_TenantSource_Payload_Never_Grants_Routing_Authority_On_Real_Stores(StoreBackend backend)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using FrontierStoreFixture fixture = await FrontierStoreFixture.CreateAsync(backend, ct);

        IAsyncDisposable disp;
        IOutboxStore outbox;
        ISubscriptionStore subs;
        if (backend == StoreBackend.Sqlite)
        {
            SqliteDeliveryStore s = new(fixture.ConnectionString);
            disp = s;
            outbox = s;
            subs = s;
        }
        else
        {
            PostgresDeliveryStore p = new(fixture.ConnectionString);
            disp = p;
            outbox = p;
            subs = p;
        }

        try
        {
            TenantId tenantA = new("tenant-a");
            TenantId tenantB = new("tenant-b");

            await subs.UpsertSubscriptionAsync(new DeliverySubscription("sub-a", tenantA, SubscriptionKind.Webhook, "https://a.invalid/hook", null, "entity.", true, DateTimeOffset.UtcNow), ct);
            await subs.UpsertSubscriptionAsync(new DeliverySubscription("sub-b", tenantB, SubscriptionKind.Webhook, "https://b.invalid/hook", null, "entity.", true, DateTimeOffset.UtcNow), ct);

            RunRecord runA = await fixture.RunStore.CreateRunAsync(
                new CreateRunRequest(tenantA, new SolutionId("sol-1"), new SpiderId("sp-1"), new SpiderVersionId("pkg", "1.0.0", "sha256:a"), InitialState: RunState.Running),
                ct);

            ConcurrentDictionary<string, int> deliveryCounts = new(StringComparer.Ordinal);
            DelegateTransport transport = new((sub, _) =>
            {
                deliveryCounts.AddOrUpdate(sub.TenantId.Value, 1, static (_, c) => c + 1);
                return new DeliveryResult(true, false);
            });

            ManualTimeProvider clock = new(DateTimeOffset.UtcNow.AddSeconds(5));
            OutboxDispatcher dispatcher = new(outbox, subs, [transport], new OutboxDispatcherOptions
            {
                MaxAttempts = 2,
                BaseRetryDelay = TimeSpan.Zero,
                MaxRetryDelay = TimeSpan.Zero,
                MaxJitter = TimeSpan.Zero,
                TimeProvider = clock,
            });

            byte[] spoofedPayload = Encoding.UTF8.GetBytes("{\"tenantId\":\"tenant-b\",\"sku\":\"SPOOF-1\"}");

            // Case 1: 6-arg EnqueueAsync (no explicit tenantId) with malicious payload {"tenantId":"tenant-b"} for tenant-a Run
            // MUST deliver 1 time to tenant-a and 0 times to tenant-b!
            EventId ev1 = new(8101);
            await outbox.EnqueueAsync(ev1, runA.RunId, new GlobalTaskId(1), "entity.changed", spoofedPayload, ct);
            clock.Advance(TimeSpan.FromSeconds(1));
            OutboxDispatchSummary s1 = await dispatcher.DispatchDueOnceAsync(ct);
            Assert.Equal(1, s1.Succeeded);
            Assert.Equal(1, deliveryCounts.GetValueOrDefault("tenant-a"));
            Assert.Equal(0, deliveryCounts.GetValueOrDefault("tenant-b"));

            // Case 2: 7-arg EnqueueAsync with conflicting explicit tenantId ("tenant-b") for tenant-a's Run
            // MUST throw UnauthorizedAccessException, insert 0 rows, and deliver 0 times!
            EventId ev2 = new(8102);
            await Assert.ThrowsAsync<UnauthorizedAccessException>(() =>
                outbox.EnqueueAsync(ev2, runA.RunId, new GlobalTaskId(2), "entity.changed", spoofedPayload, tenantB, ct).AsTask());
            Assert.Null(await outbox.GetEventAsync(ev2, ct));
            clock.Advance(TimeSpan.FromSeconds(1));
            OutboxDispatchSummary s2 = await dispatcher.DispatchDueOnceAsync(ct);
            Assert.Equal(0, s2.Claimed);
            Assert.Equal(1, deliveryCounts.GetValueOrDefault("tenant-a"));
            Assert.Equal(0, deliveryCounts.GetValueOrDefault("tenant-b"));

            // Case 3: No runtime.run row + 6-arg EnqueueAsync with payload {"tenantId":"tenant-b"}
            // MUST quarantine as unroutable (RetryWait/DeadLetter) and deliver 0 times to tenant-b!
            EventId ev3 = new(8103);
            await outbox.EnqueueAsync(ev3, new RunId(999_999), new GlobalTaskId(3), "entity.changed", spoofedPayload, ct);
            clock.Advance(TimeSpan.FromSeconds(1));
            OutboxDispatchSummary s3 = await dispatcher.DispatchDueOnceAsync(ct);
            Assert.Equal(1, s3.Claimed);
            Assert.Equal(0, s3.Succeeded);
            Assert.Equal(1, s3.Retrying);
            OutboxEventRecord? ev3Rec = await outbox.GetEventAsync(ev3, ct);
            Assert.NotNull(ev3Rec);
            Assert.Null(ev3Rec.TenantId);
            Assert.Equal(OutboxDeliveryState.RetryWait, ev3Rec.DeliveryState);
            Assert.Equal(1, deliveryCounts.GetValueOrDefault("tenant-a"));
            Assert.Equal(0, deliveryCounts.GetValueOrDefault("tenant-b"));
        }
        finally
        {
            await disp.DisposeAsync();
        }
    }

    [Theory]
    [MemberData(nameof(Backends))]
    public async Task L8_LateDelivery_ClaimEpoch_Fencing_Prevents_Stale_Dispatcher_Regression_On_Real_Stores(StoreBackend backend)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using FrontierStoreFixture fixture = await FrontierStoreFixture.CreateAsync(backend, ct);

        IAsyncDisposable disp;
        IOutboxStore outbox;
        ISubscriptionStore subs;
        if (backend == StoreBackend.Sqlite)
        {
            SqliteDeliveryStore s = new(fixture.ConnectionString);
            disp = s;
            outbox = s;
            subs = s;
        }
        else
        {
            PostgresDeliveryStore p = new(fixture.ConnectionString);
            disp = p;
            outbox = p;
            subs = p;
        }

        try
        {
            TenantId tenant = new("tenant-fencing");
            await subs.UpsertSubscriptionAsync(new DeliverySubscription("sub-fence", tenant, SubscriptionKind.Webhook, "https://fence.invalid/hook", null, "order.", true, DateTimeOffset.UtcNow), ct);
            RunRecord run = await fixture.RunStore.CreateRunAsync(
                new CreateRunRequest(tenant, new SolutionId("sol"), new SpiderId("sp"), new SpiderVersionId("pkg", "1.0.0", "sha256:f"), InitialState: RunState.Running),
                ct);

            EventId evId = new(8201);
            await outbox.EnqueueAsync(evId, run.RunId, new GlobalTaskId(1), "order.paid", "{\"id\":1}"u8.ToArray(), tenant, ct);

            ManualTimeProvider clock = new(DateTimeOffset.UtcNow.AddSeconds(5));
            TaskCompletionSource round1Entered = new(TaskCreationOptions.RunContinuationsAsynchronously);
            TaskCompletionSource<DeliveryResult> round1Gate = new(TaskCreationOptions.RunContinuationsAsynchronously);
            int callIndex = 0;
            int ackCount = 0;

            AsyncGateTransport transport = new(async (_, _) =>
            {
                int idx = Interlocked.Increment(ref callIndex);
                if (idx == 1)
                {
                    round1Entered.TrySetResult();
                    return await round1Gate.Task.ConfigureAwait(false);
                }

                Interlocked.Increment(ref ackCount);
                return new DeliveryResult(true, false);
            });

            TimeSpan claimLease = backend == StoreBackend.PostgreSql
                ? TimeSpan.FromMilliseconds(200)
                : TimeSpan.FromSeconds(30);

            OutboxDispatcher dispatcher1 = new(outbox, subs, [transport], new OutboxDispatcherOptions
            {
                MaxAttempts = 3,
                BaseRetryDelay = TimeSpan.FromMilliseconds(10),
                MaxRetryDelay = TimeSpan.FromMilliseconds(20),
                MaxJitter = TimeSpan.Zero,
                ClaimLeaseDuration = claimLease,
                TimeProvider = clock,
            });
            OutboxDispatcher dispatcher2 = new(outbox, subs, [transport], new OutboxDispatcherOptions
            {
                MaxAttempts = 3,
                BaseRetryDelay = TimeSpan.FromMilliseconds(10),
                MaxRetryDelay = TimeSpan.FromMilliseconds(20),
                MaxJitter = TimeSpan.Zero,
                ClaimLeaseDuration = claimLease,
                TimeProvider = clock,
            });

            // Round 1 claims (claim_epoch == 1) and stalls inside DeliverAsync.
            Task<OutboxDispatchSummary> round1Task = dispatcher1.DispatchDueOnceAsync(ct).AsTask();
            await round1Entered.Task.WaitAsync(TimeSpan.FromSeconds(5), ct);

            OutboxEventRecord? mid1 = await outbox.GetEventAsync(evId, ct);
            Assert.NotNull(mid1);
            Assert.Equal(OutboxDeliveryState.InFlight, mid1.DeliveryState);
            Assert.Equal(1, mid1.ClaimEpoch);

            // Wait/advance past lease -> Round 2 reclaims (claim_epoch == 2) and succeeds!
            if (backend == StoreBackend.PostgreSql)
            {
                await Task.Delay(TimeSpan.FromMilliseconds(300), ct);
            }
            else
            {
                clock.Advance(TimeSpan.FromSeconds(31));
            }
            OutboxDispatchSummary round2Summary = await dispatcher2.DispatchDueOnceAsync(ct);
            Assert.Equal(1, round2Summary.Claimed);
            Assert.Equal(1, round2Summary.Succeeded);
            Assert.Equal(1, Volatile.Read(ref ackCount));

            OutboxEventRecord? afterRound2 = await outbox.GetEventAsync(evId, ct);
            Assert.NotNull(afterRound2);
            Assert.Equal(OutboxDeliveryState.Succeeded, afterRound2.DeliveryState);
            Assert.Equal(2, afterRound2.ClaimEpoch);

            // Release stale Round 1 returning a transient failure -> MUST NOT regress Succeeded or write stale audits!
            round1Gate.SetResult(new DeliveryResult(false, false, "stale-late-503"));
            _ = await round1Task;

            OutboxEventRecord? afterStaleRelease = await outbox.GetEventAsync(evId, ct);
            Assert.NotNull(afterStaleRelease);
            Assert.Equal(OutboxDeliveryState.Succeeded, afterStaleRelease.DeliveryState);
            Assert.Equal(2, afterStaleRelease.ClaimEpoch);
            Assert.Null(afterStaleRelease.LastError);

            IReadOnlyDictionary<string, OutboxSubscriptionTargetState> targetStates = await outbox.GetSubscriptionStatesAsync(evId, ct);
            Assert.Equal(OutboxDeliveryState.Succeeded, targetStates["sub-fence"].State);

            IReadOnlyList<DeliveryAttemptRecord> audits = await outbox.GetDeliveriesAsync(evId, ct);
            Assert.Single(audits);
            Assert.Equal(DeliveryAttemptStatus.Succeeded, audits[0].Status);

            // Round 3 claims 0 events and total ACKs stays 1.
            clock.Advance(TimeSpan.FromSeconds(60));
            OutboxDispatchSummary round3Summary = await dispatcher2.DispatchDueOnceAsync(ct);
            Assert.Equal(0, round3Summary.Claimed);
            Assert.Equal(1, Volatile.Read(ref ackCount));

            // Verify normal retry + DeadLetter + ReplayDeadLetterAsync still works cleanly with claim_epoch fencing!
            EventId evRetryId = new(8202);
            await outbox.EnqueueAsync(evRetryId, run.RunId, new GlobalTaskId(2), "order.retry", "{\"id\":2}"u8.ToArray(), tenant, ct);
            bool failNormal = true;
            DelegateTransport normalTransport = new((_, _) =>
                failNormal
                    ? new DeliveryResult(false, false, "temp-503")
                    : new DeliveryResult(true, false));
            OutboxDispatcher normalDispatcher = new(outbox, subs, [normalTransport], new OutboxDispatcherOptions
            {
                MaxAttempts = 2,
                BaseRetryDelay = TimeSpan.FromMilliseconds(10),
                MaxRetryDelay = TimeSpan.FromMilliseconds(10),
                MaxJitter = TimeSpan.Zero,
                TimeProvider = clock,
            });

            OutboxDispatchSummary n1 = await normalDispatcher.DispatchDueOnceAsync(ct);
            Assert.Equal(1, n1.Retrying);
            if (backend == StoreBackend.PostgreSql)
            {
                await Task.Delay(TimeSpan.FromMilliseconds(40), ct);
            }
            else
            {
                clock.Advance(TimeSpan.FromSeconds(1));
            }

            OutboxDispatchSummary n2 = await normalDispatcher.DispatchDueOnceAsync(ct);
            Assert.Equal(1, n2.DeadLettered);
            Assert.Equal(OutboxDeliveryState.DeadLetter, (await outbox.GetEventAsync(evRetryId, ct))!.DeliveryState);

            failNormal = false;
            Assert.True(await outbox.ReplayDeadLetterAsync(evRetryId, "ops-r9", clock.GetUtcNow(), ct));
            clock.Advance(TimeSpan.FromSeconds(1));
            OutboxDispatchSummary n3 = await normalDispatcher.DispatchDueOnceAsync(ct);
            Assert.Equal(1, n3.Succeeded);
            Assert.Equal(OutboxDeliveryState.Succeeded, (await outbox.GetEventAsync(evRetryId, ct))!.DeliveryState);
        }
        finally
        {
            await disp.DisposeAsync();
        }
    }

    private static async Task<Exception?> CaptureUpsertAsync(
        ISubscriptionStore store,
        DeliverySubscription subscription,
        CancellationToken ct)
    {
        try
        {
            await store.UpsertSubscriptionAsync(subscription, ct).ConfigureAwait(false);
            return null;
        }
        catch (Exception ex)
        {
            return ex;
        }
    }

    private sealed class DelegateTransport(
        Func<DeliverySubscription, DeliveryMessage, DeliveryResult> handler) : IDeliveryTransport
    {
        public SubscriptionKind Kind => SubscriptionKind.Webhook;

        public ValueTask<DeliveryResult> DeliverAsync(
            DeliverySubscription subscription,
            DeliveryMessage message,
            CancellationToken ct = default) =>
            ValueTask.FromResult(handler(subscription, message));
    }

    private sealed class AsyncGateTransport(
        Func<DeliverySubscription, DeliveryMessage, Task<DeliveryResult>> handler) : IDeliveryTransport
    {
        public SubscriptionKind Kind => SubscriptionKind.Webhook;

        public async ValueTask<DeliveryResult> DeliverAsync(
            DeliverySubscription subscription,
            DeliveryMessage message,
            CancellationToken ct = default) =>
            await handler(subscription, message).ConfigureAwait(false);
    }

    private sealed class ManualTimeProvider(DateTimeOffset start) : TimeProvider
    {
        private DateTimeOffset _now = start;
        public override DateTimeOffset GetUtcNow() => _now;
        public void Advance(TimeSpan delta) => _now = _now.Add(delta);
    }

    private static HttpClient CreateClient(string baseUrl, string bearerToken)
    {
        HttpClient client = new() { BaseAddress = new Uri(baseUrl, UriKind.Absolute) };
        client.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Bearer", bearerToken);
        return client;
    }

    private static async Task<HostProcHandle> StartHostAsync(
        string connectionString,
        string packagesRoot,
        string apiKeysEncoded,
        string allowLoopbackAuthority,
        bool allowLoopbackWebhooks,
        string secretMasterKeyBase64)
    {
        string repoRoot = DynamicPluginBuildHelper.FindRepoRoot();
        string releaseDll = Path.Combine(repoRoot, "host", "Maguire.Host", "bin", "Release", "net11.0", "Maguire.Host.dll");
        string debugDll = Path.Combine(repoRoot, "host", "Maguire.Host", "bin", "Debug", "net11.0", "Maguire.Host.dll");
        string hostDll = File.Exists(releaseDll) ? releaseDll : debugDll;

        ProcessStartInfo psi = new("dotnet")
        {
            RedirectStandardOutput = true,
            RedirectStandardError = true,
            UseShellExecute = false,
        };
        psi.ArgumentList.Add("exec");
        psi.ArgumentList.Add(hostDll);
        psi.ArgumentList.Add("serve");
        psi.ArgumentList.Add("--role");
        psi.ArgumentList.Add("all");
        psi.ArgumentList.Add("--storage");
        psi.ArgumentList.Add("sqlite");
        psi.ArgumentList.Add("--connection");
        psi.ArgumentList.Add(connectionString);
        psi.ArgumentList.Add("--packages-root");
        psi.ArgumentList.Add(packagesRoot);
        psi.ArgumentList.Add("--port");
        psi.ArgumentList.Add("0");
        psi.ArgumentList.Add("--grpc-port");
        psi.ArgumentList.Add("0");
        psi.ArgumentList.Add("--api-keys");
        psi.ArgumentList.Add(apiKeysEncoded);
        psi.ArgumentList.Add("--secret-master-key");
        psi.ArgumentList.Add(secretMasterKeyBase64);
        psi.ArgumentList.Add("--allow-loopback");
        psi.ArgumentList.Add(allowLoopbackAuthority);
        if (allowLoopbackWebhooks)
        {
            psi.ArgumentList.Add("--allow-loopback-webhooks");
        }

        psi.ArgumentList.Add("--print-ready-json");

        Process proc = Process.Start(psi) ?? throw new InvalidOperationException("Failed to start Maguire.Host.");
        Task<string> stderrTask = proc.StandardError.ReadToEndAsync();
        using CancellationTokenSource cts = new(TimeSpan.FromSeconds(20));
        string? readyLine = await proc.StandardOutput.ReadLineAsync(cts.Token);
        if (string.IsNullOrWhiteSpace(readyLine))
        {
            throw new InvalidOperationException($"Maguire.Host exited prematurely. Stderr: {await stderrTask}");
        }

        using JsonDocument doc = JsonDocument.Parse(readyLine);
        return new HostProcHandle(proc, doc.RootElement.GetProperty("httpUrl").GetString()!, stderrTask);
    }

    private sealed class HostProcHandle(Process process, string httpUrl, Task<string> stderrTask) : IAsyncDisposable
    {
        public string HttpUrl { get; } = httpUrl;

        public async ValueTask DisposeAsync()
        {
            try
            {
                if (!process.HasExited)
                {
                    process.Kill(entireProcessTree: true);
                    await process.WaitForExitAsync().WaitAsync(TimeSpan.FromSeconds(5));
                }
            }
            catch
            {
            }
            finally
            {
                process.Dispose();
                _ = stderrTask;
            }
        }
    }

    private static void TryDeleteDirectory(string path)
    {
        try
        {
            if (Directory.Exists(path))
            {
                Directory.Delete(path, recursive: true);
            }
        }
        catch
        {
        }
    }
}
