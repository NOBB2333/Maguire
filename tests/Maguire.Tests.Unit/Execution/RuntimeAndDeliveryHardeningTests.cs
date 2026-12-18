using System.Collections.Concurrent;
using System.Collections.ObjectModel;
using System.Text;
using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Lifecycle;
using Maguire.Abstractions.Models;
using Maguire.Abstractions.Ownership;
using Maguire.Abstractions.Ports;
using Maguire.Delivery;
using Maguire.Messaging.RabbitMq;
using Maguire.Runtime.Execution;
using Maguire.Runtime.Governance;
using Maguire.Runtime.Session;
using Xunit;

namespace Maguire.Tests.Unit.Execution;

public sealed class RuntimeAndDeliveryHardeningTests
{
    [Fact]
    public async Task WorkerExecutionLoop_Slot_Survives_NonCancellation_Exception_And_Completes_Remaining_Tasks()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        using LocalResourceGovernor governor = new();
        InMemorySessionManager sessions = new();
        RequestExecutor reqExecutor = new(governor, sessions, new DummyTransport());
        ExecutionEngine engine = new(new SimpleOpPackageExecutor(), reqExecutor, sessions, governor);

        StubFrontierAndRunStore store = new(throwOnFirstCommit: true);
        List<Exception> observedExceptions = [];
        WorkerExecutionLoop loop = new(
            store,
            store,
            engine,
            options: new WorkerExecutionLoopOptions
            {
                WorkerConcurrency = 1,
                ClaimBatchSize = 2,
                IdlePollInterval = TimeSpan.FromMilliseconds(10),
                OnUnhandledSlotException = ex =>
                {
                    lock (observedExceptions)
                    {
                        observedExceptions.Add(ex);
                    }
                },
            });

        RunRecord completed = await loop.RunUntilCompletedAsync(new RunId(1), ct).AsTask().WaitAsync(TimeSpan.FromSeconds(5), ct);
        Assert.Equal(RunState.Succeeded, completed.State);
        Assert.Equal(2, store.CommittedTaskIds.Count);
        Assert.Equal(1, loop.UnhandledSlotExceptions);
        Assert.Single(observedExceptions);
    }

    [Fact]
    public async Task RequestExecutor_Redirect_Updates_Cookies_Disposes_On_Error_And_Cleans_Streaming_Map()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        using LocalResourceGovernor governor = new();
        InMemorySessionManager sessions = new();

        List<string?> observedCookies = [];
        List<TransportContext> observedContexts = [];
        int sendCount = 0;

        TrackingTransport transport = new((req, ctx, _) =>
        {
            observedContexts.Add(ctx);
            int idx = Interlocked.Increment(ref sendCount);
            if (idx == 1)
            {
                req.EffectiveHeaders.TryGetValue("Cookie", out IReadOnlyList<string>? c);
                observedCookies.Add(c?.FirstOrDefault());

                // 302 redirect sets a new cookie b=2!
                return ValueTask.FromResult(new TransportResponse(
                    new TransportMetadata(
                        302,
                        req.ResolvedUri,
                        new ReadOnlyDictionary<string, IReadOnlyList<string>>(
                            new Dictionary<string, IReadOnlyList<string>>(StringComparer.OrdinalIgnoreCase)
                            {
                                ["Location"] = ["https://example.invalid/final"],
                                ["Set-Cookie"] = ["b=2; Path=/"],
                            }),
                        null,
                        0,
                        "HTTP/1.1",
                        new TransportTimings(TimeSpan.Zero, TimeSpan.Zero, TimeSpan.Zero, TimeSpan.Zero, DateTimeOffset.UtcNow, DateTimeOffset.UtcNow)),
                    ResponseBody.Empty()));
            }

            req.EffectiveHeaders.TryGetValue("Cookie", out IReadOnlyList<string>? c2);
            observedCookies.Add(c2?.FirstOrDefault());
            byte[] streamPayload = Encoding.UTF8.GetBytes("stream-ok");
            return ValueTask.FromResult(new TransportResponse(
                new TransportMetadata(
                    200,
                    req.ResolvedUri,
                    new Dictionary<string, IReadOnlyList<string>>(),
                    "text/plain",
                    streamPayload.Length,
                    "HTTP/1.1",
                    new TransportTimings(TimeSpan.Zero, TimeSpan.Zero, TimeSpan.Zero, TimeSpan.Zero, DateTimeOffset.UtcNow, DateTimeOffset.UtcNow)),
                ResponseBody.FromStream(new MemoryStream(streamPayload), streamPayload.Length)));
        });

        RequestExecutor executor = new(governor, sessions, transport);
        ISessionHandle session = await sessions.GetOrCreateAsync(new TenantId("t-redir"), "scope-redir", "sess-redir", ct: ct);
        await session.ApplySetCookieHeadersAsync(["a=1; Path=/"], ct);

        RequestTarget target = new("src-redir", new Uri("https://example.invalid"), "scope-redir", sessionId: "sess-redir");
        RequestSpec spec = new("GET", new Uri("https://example.invalid/start"), target, responseMode: ResponseMode.Stream);
        RequestExecutionContext execCtx = new(
            new TenantId("t-redir"),
            new SolutionId("sol-redir"),
            new SpiderId("sp-redir"),
            new SpiderVersionId("Pkg", "1.0.0", "sha256:1"),
            new RunId(5),
            new GlobalTaskId(10),
            new AttemptEpoch(1),
            new WorkerIdentity(new WorkerId("w1"), 1),
            Session: session);

        await using (TransportResponse resp = await executor.ExecuteAsync(execCtx, spec, ct))
        {
            Assert.Equal(200, resp.Metadata.StatusCode);
            Assert.Equal(2, observedCookies.Count);
            Assert.Equal("a=1", observedCookies[0]);
            Assert.Contains("a=1", observedCookies[1], StringComparison.Ordinal);
            Assert.Contains("b=2", observedCookies[1], StringComparison.Ordinal);

            Assert.Equal(new TenantId("t-redir"), observedContexts[0].TenantId);
            Assert.Equal(new SolutionId("sol-redir"), observedContexts[0].SolutionId);
            Assert.Equal(new SpiderId("sp-redir"), observedContexts[0].SpiderId);
            Assert.Equal(new RunId(5), observedContexts[0].RunId);
            Assert.NotNull(observedContexts[0].TryConsumePreAcquiredPrimaryPermit);

            await using Stream s = resp.Body.TransferStream();
            using MemoryStream ms = new();
            await s.CopyToAsync(ms, ct);
            Assert.Equal("stream-ok", Encoding.UTF8.GetString(ms.ToArray()));
        }

        // Verify post-SendAsync exception disposes returned TransportResponse!
        int disposedCount = 0;
        TrackingTransport postFailTransport = new((req, _, _) =>
        {
            return ValueTask.FromResult(new TransportResponse(
                new TransportMetadata(
                    302,
                    req.ResolvedUri,
                    new Dictionary<string, IReadOnlyList<string>>
                    {
                        ["Location"] = ["https://example.invalid/next"],
                        ["Set-Cookie"] = ["c=3; Path=/"],
                    },
                    null,
                    0,
                    "HTTP/1.1",
                    new TransportTimings(TimeSpan.Zero, TimeSpan.Zero, TimeSpan.Zero, TimeSpan.Zero, DateTimeOffset.UtcNow, DateTimeOffset.UtcNow)),
                ResponseBody.FromMemory("body"u8.ToArray(), _ => Interlocked.Increment(ref disposedCount))));
        });

        RequestExecutor failingExecutor = new(governor, sessions, postFailTransport);
        ISessionHandle throwingSession = new ThrowingSetCookieSession();
        RequestExecutionContext failCtx = execCtx with { Session = throwingSession };
        await Assert.ThrowsAsync<InvalidOperationException>(() => failingExecutor.ExecuteAsync(failCtx, spec, ct).AsTask());
        Assert.Equal(1, disposedCount);
    }

    [Fact]
    public async Task OutboxDispatcher_PartialFailure_Delivers_Sub2_Without_Duplicating_On_Retry_And_Isolates_Tenants()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        InMemoryTrackingOutboxStore store = new();
        TenantId tenantA = new("tenant-alpha");
        TenantId tenantB = new("tenant-beta");

        await store.UpsertSubscriptionAsync(new DeliverySubscription("sub-a1", tenantA, SubscriptionKind.Webhook, "https://a1.invalid", null, "order.", true, DateTimeOffset.UtcNow), ct);
        await store.UpsertSubscriptionAsync(new DeliverySubscription("sub-a2", tenantA, SubscriptionKind.Webhook, "https://a2.invalid", null, "order.", true, DateTimeOffset.UtcNow), ct);
        await store.UpsertSubscriptionAsync(new DeliverySubscription("sub-b1", tenantB, SubscriptionKind.Webhook, "https://b1.invalid", null, "order.", true, DateTimeOffset.UtcNow), ct);

        ConcurrentDictionary<string, int> deliveryCounts = new(StringComparer.Ordinal);
        bool failSubA1 = true;

        StubDeliveryTransport transport = new(sub =>
        {
            deliveryCounts.AddOrUpdate(sub.SubscriptionId, 1, static (_, c) => c + 1);
            if (sub.SubscriptionId == "sub-a1" && failSubA1)
            {
                return new DeliveryResult(false, IsPermanentFailure: false, "sub-a1 transient 503");
            }

            return new DeliveryResult(true, IsPermanentFailure: false);
        });

        DateTimeOffset now = DateTimeOffset.UtcNow;
        OutboxDispatcher dispatcher = new(store, store, [transport], new OutboxDispatcherOptions
        {
            MaxAttempts = 3,
            BaseRetryDelay = TimeSpan.Zero,
            MaxRetryDelay = TimeSpan.Zero,
            MaxJitter = TimeSpan.Zero,
        });

        EventId evId = new(5001);
        await store.EnqueueAsync(evId, new RunId(1), new GlobalTaskId(1), "order.created", "{\"order\":1}"u8.ToArray(), tenantA, ct);

        // Pass 1: sub-a1 fails transiently, sub-a2 STILL receives the event, sub-b1 NEVER receives it!
        OutboxDispatchSummary s1 = await dispatcher.DispatchDueOnceAsync(ct);
        Assert.Equal(1, s1.Retrying);
        Assert.Equal(1, deliveryCounts.GetValueOrDefault("sub-a1"));
        Assert.Equal(1, deliveryCounts.GetValueOrDefault("sub-a2"));
        Assert.Equal(0, deliveryCounts.GetValueOrDefault("sub-b1"));

        // Pass 2: sub-a1 recovers -> succeeds, and sub-a2 is NOT duplicated!
        failSubA1 = false;
        OutboxDispatchSummary s2 = await dispatcher.DispatchDueOnceAsync(ct);
        Assert.Equal(1, s2.Succeeded);
        Assert.Equal(2, deliveryCounts.GetValueOrDefault("sub-a1"));
        Assert.Equal(1, deliveryCounts.GetValueOrDefault("sub-a2"));
        Assert.Equal(0, deliveryCounts.GetValueOrDefault("sub-b1"));
        Assert.Equal(OutboxDeliveryState.Succeeded, (await store.GetEventAsync(evId, ct))!.DeliveryState);
    }

    [Fact]
    public async Task RabbitMqInboxConsumer_Does_Not_DeadLetter_On_ObjectDisposedException()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        StubRabbitSession session = new();
        DisposedInboxStore disposedInbox = new();
        RabbitMqInboxConsumer consumer = new(session, disposedInbox);

        RabbitMqReceivedMessage msg = new(42UL, new EventId(100), "item.updated", "{}"u8.ToArray());
        await consumer.HandleMessageAsync(msg, (_, _) => ValueTask.CompletedTask, ct);

        Assert.Equal(0, session.AckCount);
        Assert.Equal(1, session.NackRequeueTrueCount);
        Assert.Equal(0, session.NackDlqCount);
    }

    private sealed class DummyTransport : ITransport
    {
        public ValueTask<TransportResponse> SendAsync(PreparedRequest request, TransportContext context, CancellationToken ct = default) =>
            throw new NotSupportedException();
    }

    private sealed class TrackingTransport(
        Func<PreparedRequest, TransportContext, CancellationToken, ValueTask<TransportResponse>> handler) : ITransport
    {
        public ValueTask<TransportResponse> SendAsync(PreparedRequest request, TransportContext context, CancellationToken ct = default) =>
            handler(request, context, ct);
    }

    private sealed class ThrowingSetCookieSession : ISessionHandle
    {
        public TenantId TenantId => new("t");
        public string AuthorizationScope => "scope";
        public string SessionId => "s";
        public IReadOnlyDictionary<string, string> Headers { get; } = new Dictionary<string, string>();
        public IReadOnlyDictionary<string, string> Cookies { get; } = new Dictionary<string, string>();
        public DateTimeOffset ExpiresAtUtc => DateTimeOffset.UtcNow.AddHours(1);
        public bool IsInvalidated => false;
        public ValueTask<string?> GetCookieAsync(string name, CancellationToken ct = default) => ValueTask.FromResult<string?>(null);
        public ValueTask SetCookieAsync(string name, string value, CancellationToken ct = default) => ValueTask.CompletedTask;
        public ValueTask ApplySetCookieHeadersAsync(IEnumerable<string> setCookieHeaders, CancellationToken ct = default) =>
            throw new InvalidOperationException("Simulated session store failure");
        public ValueTask SetHeaderAsync(string name, string value, CancellationToken ct = default) => ValueTask.CompletedTask;
        public ValueTask InvalidateAsync(CancellationToken ct = default) => ValueTask.CompletedTask;
    }

    private sealed class SimpleOpPackageExecutor : ISpiderPackageExecutor
    {
        public async IAsyncEnumerable<RequestSpec> SeedAsync(SpiderSeedExecutionRequest request, [System.Runtime.CompilerServices.EnumeratorCancellation] CancellationToken ct = default)
        {
            await Task.CompletedTask;
            yield break;
        }
        public bool IsOperationRetryable(SpiderVersionId version, SpiderId spiderId, string operationId) => true;
        public ValueTask<SpiderExecutionResult> ExecuteOperationAsync(SpiderExecutionRequest request, CancellationToken ct = default) =>
            ValueTask.FromResult(new SpiderExecutionResult(TaskEffects.Empty));
        public ValueTask<TaskEffects> ExecuteHandlerAsync(SpiderExecutionRequest request, TransportResponse response, CancellationToken ct = default) =>
            ValueTask.FromResult(TaskEffects.Empty);
    }

    private sealed class StubFrontierAndRunStore : IFrontierStore, IRunStore
    {
        private readonly bool _throwOnFirstCommit;
        private readonly ConcurrentQueue<LeasedTask> _ready = new();
        private readonly Lock _gate = new();
        private int _commitAttempts;
        private RunState _runState = RunState.Running;

        public List<GlobalTaskId> CommittedTaskIds { get; } = [];

        public StubFrontierAndRunStore(bool throwOnFirstCommit)
        {
            _throwOnFirstCommit = throwOnFirstCommit;
            for (long i = 1; i <= 2; i++)
            {
                _ready.Enqueue(new LeasedTask(
                    new GlobalTaskId(i),
                    new AttemptEpoch(1),
                    new TaskSpec(
                        TaskKind.Operation,
                        new SpiderId("sp"),
                        new SpiderVersionId("Pkg", "1.0.0", "sha256:1"),
                        "op.run",
                        "schema.v1",
                        "{}"u8.ToArray(),
                        largeInputRef: null,
                        declarativeRequest: null,
                        businessKey: null,
                        tenantId: new TenantId("t1"),
                        solutionId: new SolutionId("s1"),
                        sourceId: "src",
                        authorizationScope: "scope"),
                    DateTimeOffset.UtcNow.AddMinutes(1),
                    new RunId(1),
                    RunGeneration.Initial));
            }
        }

        public ValueTask<IReadOnlyList<TaskSubmissionReceipt>> SubmitAsync(RunId runId, IReadOnlyList<TaskSubmissionItem> items, CancellationToken ct = default) =>
            ValueTask.FromResult<IReadOnlyList<TaskSubmissionReceipt>>([]);

        public ValueTask<IReadOnlyList<LeasedTask>> ClaimAsync(TaskClaimRequest request, TimeSpan leaseDuration, CancellationToken ct = default)
        {
            List<LeasedTask> batch = [];
            while (batch.Count < request.MaxBatch && _ready.TryDequeue(out LeasedTask? item))
            {
                batch.Add(item);
            }

            return ValueTask.FromResult<IReadOnlyList<LeasedTask>>(batch);
        }

        public ValueTask<IReadOnlyList<LeaseRenewResult>> RenewLeasesAsync(WorkerIdentity worker, IReadOnlyList<LeaseRenewItem> items, TimeSpan leaseExtension, CancellationToken ct = default) =>
            ValueTask.FromResult<IReadOnlyList<LeaseRenewResult>>([]);

        public ValueTask<IReadOnlyList<CommitItemResult>> CommitBatchAsync(IReadOnlyList<CommitBatchItem> items, CancellationToken ct = default)
        {
            int attempt = Interlocked.Increment(ref _commitAttempts);
            if (_throwOnFirstCommit && attempt == 1)
            {
                throw new IOException("Simulated transient commit failure on task 1");
            }

            lock (_gate)
            {
                foreach (CommitBatchItem item in items)
                {
                    CommittedTaskIds.Add(item.TaskId);
                }
            }

            return ValueTask.FromResult<IReadOnlyList<CommitItemResult>>(
                items.Select(static i => new CommitItemResult(i.TaskId, i.AttemptEpoch, true)).ToArray());
        }

        public ValueTask<bool> ReleaseOrFailAsync(GlobalTaskId taskId, AttemptEpoch epoch, AttemptOutcome outcome, CancellationToken ct = default) =>
            ValueTask.FromResult(true);

        public ValueTask<int> RecoverExpiredLeasesAsync(DateTimeOffset utcNow, int maxBatch, CancellationToken ct = default)
        {
            lock (_gate)
            {
                // Re-enqueue task 1 once if its first commit threw!
                if (_throwOnFirstCommit && _commitAttempts >= 1 && !CommittedTaskIds.Contains(new GlobalTaskId(1)) && _ready.IsEmpty)
                {
                    _ready.Enqueue(new LeasedTask(
                        new GlobalTaskId(1),
                        new AttemptEpoch(2),
                        new TaskSpec(
                            TaskKind.Operation,
                            new SpiderId("sp"),
                            new SpiderVersionId("Pkg", "1.0.0", "sha256:1"),
                            "op.run",
                            "schema.v1",
                            "{}"u8.ToArray(),
                            largeInputRef: null,
                            declarativeRequest: null,
                            businessKey: null,
                            tenantId: new TenantId("t1"),
                            solutionId: new SolutionId("s1"),
                            sourceId: "src",
                            authorizationScope: "scope"),
                        DateTimeOffset.UtcNow.AddMinutes(1),
                        new RunId(1),
                        RunGeneration.Initial));
                    return ValueTask.FromResult(1);
                }
            }

            return ValueTask.FromResult(0);
        }

        public ValueTask<TaskQueryRecord?> QueryTaskAsync(GlobalTaskId taskId, CancellationToken ct = default) => ValueTask.FromResult<TaskQueryRecord?>(null);
        public ValueTask<RunProgressSnapshot?> GetRunProgressAsync(RunId runId, CancellationToken ct = default) => ValueTask.FromResult<RunProgressSnapshot?>(null);
        public ValueTask<RunRecord> CreateRunAsync(CreateRunRequest request, CancellationToken ct = default) => throw new NotSupportedException();
        public ValueTask<RunRecord> StartRunAsync(RunId runId, string? idempotencyKey = null, CancellationToken ct = default) => throw new NotSupportedException();
        public ValueTask<PauseBarrierResult> RequestPauseAsync(RunId runId, PauseMode mode, CommandRevision? expectedRevision = null, string? idempotencyKey = null, CancellationToken ct = default) => throw new NotSupportedException();
        public ValueTask<PauseBarrierResult> CompletePauseIfDrainedAsync(RunId runId, CancellationToken ct = default) => throw new NotSupportedException();
        public ValueTask<RunRecord> ResumeRunAsync(RunId runId, CommandRevision? expectedRevision = null, string? idempotencyKey = null, CancellationToken ct = default) => throw new NotSupportedException();
        public ValueTask<RunRecord> CancelRunAsync(RunId runId, CommandRevision? expectedRevision = null, string? idempotencyKey = null, CancellationToken ct = default) => throw new NotSupportedException();
        public ValueTask<RunRecord> SealInputAsync(RunId runId, CancellationToken ct = default) => throw new NotSupportedException();

        public ValueTask<RunRecord?> TryFinalizeRunAsync(RunId runId, CancellationToken ct = default)
        {
            lock (_gate)
            {
                if (_ready.IsEmpty && CommittedTaskIds.Count >= 2)
                {
                    _runState = RunState.Succeeded;
                    return ValueTask.FromResult<RunRecord?>(BuildRunRecord(runId, _runState));
                }
            }

            return ValueTask.FromResult<RunRecord?>(null);
        }

        public ValueTask<RunRecord?> GetRunAsync(RunId runId, CancellationToken ct = default) =>
            ValueTask.FromResult<RunRecord?>(BuildRunRecord(runId, _runState));

        public ValueTask<IReadOnlyList<CommittedResultRecord>> QueryResultsAsync(RunId runId, string? businessKey = null, CancellationToken ct = default) =>
            ValueTask.FromResult<IReadOnlyList<CommittedResultRecord>>([]);
        public ValueTask<IReadOnlyList<TaskAttemptRecord>> QueryAttemptsAsync(GlobalTaskId taskId, CancellationToken ct = default) =>
            ValueTask.FromResult<IReadOnlyList<TaskAttemptRecord>>([]);

        private static RunRecord BuildRunRecord(RunId runId, RunState state) => new(
            runId,
            new TenantId("t1"),
            new SolutionId("s1"),
            new SpiderId("sp"),
            new SpiderVersionId("Pkg", "1.0.0", "sha256:1"),
            state,
            PauseMode: null,
            RunGeneration.Initial,
            new CommandRevision(1),
            IsInputSealed: true,
            IdempotencyKey: null,
            DiscoveredCount: 2,
            DuplicateCount: 0,
            DateTimeOffset.UtcNow,
            DateTimeOffset.UtcNow);
    }

    private sealed class InMemoryTrackingOutboxStore : IOutboxStore, ISubscriptionStore
    {
        private readonly ConcurrentDictionary<long, OutboxEventRecord> _events = new();
        private readonly ConcurrentDictionary<string, DeliverySubscription> _subs = new(StringComparer.Ordinal);
        private readonly ConcurrentDictionary<(long EventId, string SubId), OutboxSubscriptionTargetState> _targets = new();
        private readonly List<DeliveryAttemptRecord> _deliveries = [];
        private long _deliveryId;

        public bool SupportsPerSubscriptionTracking => true;

        public ValueTask UpsertSubscriptionAsync(DeliverySubscription subscription, CancellationToken ct = default)
        {
            _subs[subscription.SubscriptionId] = subscription;
            return ValueTask.CompletedTask;
        }

        public ValueTask<IReadOnlyList<DeliverySubscription>> GetActiveSubscriptionsAsync(TenantId? tenantId = null, string? eventType = null, CancellationToken ct = default)
        {
            IReadOnlyList<DeliverySubscription> matched = _subs.Values
                .Where(s => s.IsActive &&
                            (tenantId is null || s.TenantId == tenantId.Value) &&
                            (string.IsNullOrEmpty(s.EventTypeFilter) || (eventType?.StartsWith(s.EventTypeFilter, StringComparison.Ordinal) ?? false)))
                .ToArray();
            return ValueTask.FromResult(matched);
        }

        public ValueTask EnqueueAsync(EventId eventId, RunId runId, GlobalTaskId taskId, string eventType, ReadOnlyMemory<byte> payloadUtf8Json, CancellationToken ct = default) =>
            EnqueueAsync(eventId, runId, taskId, eventType, payloadUtf8Json, tenantId: null, ct);

        public ValueTask EnqueueAsync(EventId eventId, RunId runId, GlobalTaskId taskId, string eventType, ReadOnlyMemory<byte> payloadUtf8Json, TenantId? tenantId, CancellationToken ct = default)
        {
            DateTimeOffset now = DateTimeOffset.UtcNow;
            _events.TryAdd(eventId.Value, new OutboxEventRecord(eventId, runId, taskId, eventType, payloadUtf8Json, OutboxDeliveryState.Pending, 0, now, now, null, tenantId));
            return ValueTask.CompletedTask;
        }

        public ValueTask<IReadOnlyList<OutboxEventRecord>> ClaimDueAsync(int maxBatch, DateTimeOffset utcNow, CancellationToken ct = default)
        {
            OutboxEventRecord[] due = _events.Values
                .Where(e => (e.DeliveryState == OutboxDeliveryState.Pending || e.DeliveryState == OutboxDeliveryState.RetryWait) && e.AvailableAtUtc <= utcNow)
                .Take(maxBatch)
                .ToArray();
            return ValueTask.FromResult<IReadOnlyList<OutboxEventRecord>>(due);
        }

        public ValueTask<IReadOnlyDictionary<string, OutboxSubscriptionTargetState>> GetSubscriptionStatesAsync(EventId eventId, CancellationToken ct = default)
        {
            Dictionary<string, OutboxSubscriptionTargetState> dict = _targets
                .Where(kv => kv.Key.EventId == eventId.Value)
                .ToDictionary(kv => kv.Key.SubId, kv => kv.Value, StringComparer.Ordinal);
            return ValueTask.FromResult<IReadOnlyDictionary<string, OutboxSubscriptionTargetState>>(dict);
        }

        public ValueTask RecordSubscriptionAttemptAsync(EventId eventId, string subscriptionId, int attemptNumber, DeliveryAttemptStatus status, DateTimeOffset? nextRetryAtUtc, string? errorMessage, DateTimeOffset utcNow, CancellationToken ct = default)
        {
            OutboxDeliveryState targetState = status switch
            {
                DeliveryAttemptStatus.Succeeded => OutboxDeliveryState.Succeeded,
                DeliveryAttemptStatus.DeadLettered => OutboxDeliveryState.DeadLetter,
                _ => OutboxDeliveryState.RetryWait,
            };
            _targets[(eventId.Value, subscriptionId)] = new OutboxSubscriptionTargetState(subscriptionId, targetState, attemptNumber, nextRetryAtUtc ?? utcNow, errorMessage);
            lock (_deliveries)
            {
                _deliveries.Add(new DeliveryAttemptRecord(Interlocked.Increment(ref _deliveryId), eventId, subscriptionId, attemptNumber, status, utcNow, nextRetryAtUtc, errorMessage));
            }

            return ValueTask.CompletedTask;
        }

        public ValueTask FinalizeDispatchPassAsync(EventId eventId, OutboxDeliveryState targetState, string summarySubscriptionId, int attemptNumber, DateTimeOffset nextRetryAtUtc, string? errorMessage, DateTimeOffset utcNow, CancellationToken ct = default)
        {
            _events[eventId.Value] = _events[eventId.Value] with
            {
                DeliveryState = targetState,
                Attempts = attemptNumber,
                AvailableAtUtc = nextRetryAtUtc,
                LastError = errorMessage,
            };
            return ValueTask.CompletedTask;
        }

        public ValueTask MarkSucceededAsync(EventId eventId, string subscriptionId, int attemptNumber, DateTimeOffset utcNow, CancellationToken ct = default) =>
            FinalizeDispatchPassAsync(eventId, OutboxDeliveryState.Succeeded, subscriptionId, attemptNumber, utcNow, null, utcNow, ct);

        public ValueTask MarkFailedAsync(EventId eventId, string subscriptionId, int attemptNumber, DateTimeOffset nextRetryAtUtc, bool moveToDeadLetter, string errorMessage, DateTimeOffset utcNow, CancellationToken ct = default) =>
            FinalizeDispatchPassAsync(eventId, moveToDeadLetter ? OutboxDeliveryState.DeadLetter : OutboxDeliveryState.RetryWait, subscriptionId, attemptNumber, nextRetryAtUtc, errorMessage, utcNow, ct);

        public ValueTask<bool> ReplayDeadLetterAsync(EventId eventId, string actor, DateTimeOffset utcNow, CancellationToken ct = default) => ValueTask.FromResult(false);
        public ValueTask<OutboxEventRecord?> GetEventAsync(EventId eventId, CancellationToken ct = default) =>
            ValueTask.FromResult(_events.TryGetValue(eventId.Value, out OutboxEventRecord? rec) ? rec : null);
        public ValueTask<IReadOnlyList<DeliveryAttemptRecord>> GetDeliveriesAsync(EventId eventId, CancellationToken ct = default) =>
            ValueTask.FromResult<IReadOnlyList<DeliveryAttemptRecord>>(_deliveries.Where(d => d.EventId == eventId).ToArray());
        public ValueTask<long> CountByTypeAsync(string eventType, CancellationToken ct = default) =>
            ValueTask.FromResult<long>(_events.Values.Count(e => e.EventType == eventType));
    }

    private sealed class StubDeliveryTransport(Func<DeliverySubscription, DeliveryResult> onDeliver) : IDeliveryTransport
    {
        public SubscriptionKind Kind => SubscriptionKind.Webhook;
        public ValueTask<DeliveryResult> DeliverAsync(DeliverySubscription subscription, DeliveryMessage message, CancellationToken ct = default) =>
            ValueTask.FromResult(onDeliver(subscription));
    }

    private sealed class StubRabbitSession : IRabbitMqChannelSession
    {
        public int AckCount { get; private set; }
        public int NackRequeueTrueCount { get; private set; }
        public int NackDlqCount { get; private set; }

        public ValueTask<RabbitMqPublishResult> PublishMandatoryAsync(string exchange, string routingKey, DeliveryMessage message, CancellationToken ct = default) =>
            throw new NotSupportedException();
        public ValueTask SetPrefetchAsync(ushort prefetchCount, CancellationToken ct = default) => ValueTask.CompletedTask;
        public ValueTask StartConsumingAsync(string queueName, Func<RabbitMqReceivedMessage, CancellationToken, ValueTask> onMessage, CancellationToken ct = default) => ValueTask.CompletedTask;
        public ValueTask AckAsync(ulong deliveryTag, CancellationToken ct = default) { AckCount++; return ValueTask.CompletedTask; }
        public ValueTask NackAsync(ulong deliveryTag, bool requeue, CancellationToken ct = default)
        {
            if (requeue)
            {
                NackRequeueTrueCount++;
            }
            else
            {
                NackDlqCount++;
            }

            return ValueTask.CompletedTask;
        }
        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }

    private sealed class DisposedInboxStore : IInboxStore
    {
        public ValueTask<bool> TryExecuteIdempotentAsync(string consumerId, EventId eventId, Func<CancellationToken, ValueTask> handler, CancellationToken ct = default) =>
            throw new ObjectDisposedException("RabbitMqOrPostgresInbox");
        public ValueTask<bool> HasProcessedAsync(string consumerId, EventId eventId, CancellationToken ct = default) =>
            throw new ObjectDisposedException("RabbitMqOrPostgresInbox");
    }
}
