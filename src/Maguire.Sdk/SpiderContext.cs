using System.Runtime.CompilerServices;
using System.Text.Json;
using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Models;

namespace Maguire.Sdk;

/// <summary>
/// Context passed to <see cref="Spider.SeedAsync"/> for reading finite or streaming run seed inputs.
/// </summary>
public sealed class SpiderSeedContext
{
    /// <summary>
    /// Initializes a new <see cref="SpiderSeedContext"/>.
    /// </summary>
    public SpiderSeedContext(
        TenantId tenantId,
        SolutionId solutionId,
        SpiderId spiderId,
        SpiderVersionId spiderVersion,
        RunId runId,
        ReadOnlyMemory<byte> seedInputUtf8Json,
        IReadOnlyDictionary<string, string>? parameters = null)
    {
        TenantId = tenantId;
        SolutionId = solutionId;
        SpiderId = spiderId;
        SpiderVersion = spiderVersion;
        RunId = runId;
        SeedInputUtf8Json = seedInputUtf8Json;
        Parameters = parameters ?? new Dictionary<string, string>(StringComparer.Ordinal);
    }

    /// <summary>
    /// Gets the owning tenant identifier.
    /// </summary>
    public TenantId TenantId { get; }

    /// <summary>
    /// Gets the owning solution identifier.
    /// </summary>
    public SolutionId SolutionId { get; }

    /// <summary>
    /// Gets the spider identifier.
    /// </summary>
    public SpiderId SpiderId { get; }

    /// <summary>
    /// Gets the pinned spider version identity.
    /// </summary>
    public SpiderVersionId SpiderVersion { get; }

    /// <summary>
    /// Gets the current Run identifier.
    /// </summary>
    public RunId RunId { get; }

    /// <summary>
    /// Gets the raw UTF-8 JSON seed input payload.
    /// </summary>
    public ReadOnlyMemory<byte> SeedInputUtf8Json { get; }

    /// <summary>
    /// Gets optional run-level string parameters.
    /// </summary>
    public IReadOnlyDictionary<string, string> Parameters { get; }

    /// <summary>
    /// Deserializes the seed input as a single typed object.
    /// </summary>
    public T? ReadInput<T>(JsonSerializerOptions? jsonOptions = null) =>
        SeedInputUtf8Json.IsEmpty
            ? default
            : JsonSerializer.Deserialize<T>(SeedInputUtf8Json.Span, jsonOptions ?? SpiderJsonDefaults.ForType<T>());

    /// <summary>
    /// Streams typed seed input elements from a JSON array payload.
    /// </summary>
    public async IAsyncEnumerable<T> ReadInputAsync<T>(
        [EnumeratorCancellation] CancellationToken cancellationToken = default)
    {
        if (SeedInputUtf8Json.IsEmpty)
        {
            yield break;
        }

        T[]? items = JsonSerializer.Deserialize<T[]>(SeedInputUtf8Json.Span, SpiderJsonDefaults.ForType<T[]>());
        if (items is null)
        {
            yield break;
        }

        foreach (T item in items)
        {
            cancellationToken.ThrowIfCancellationRequested();
            yield return item;
        }

        await Task.CompletedTask.ConfigureAwait(false);
    }
}

/// <summary>
/// Execution context passed to <c>[SpiderOperation]</c> and <c>[SpiderHandler]</c> methods (<c>01-SPIDER-SDK.md</c> §2).
/// Accumulates non-mutually-exclusive <see cref="TaskEffects"/> without exposing databases, Redis, or MQ clients.
/// </summary>
public sealed class SpiderContext
{
    private readonly TaskEffectsBuilder _effectsBuilder = new();
    private readonly Func<long> _nextEventId;
    private readonly Func<string, bool>? _isOperationRetryable;
    private readonly Func<string, CancellationToken, ValueTask<string?>>? _secretResolver;

    /// <summary>
    /// Initializes a new <see cref="SpiderContext"/> (legacy 16-parameter overload preserved for binary compatibility).
    /// </summary>
    public SpiderContext(
        TenantId tenantId,
        SolutionId solutionId,
        SpiderId spiderId,
        SpiderVersionId spiderVersion,
        RunId runId,
        GlobalTaskId taskId,
        AttemptEpoch attemptEpoch,
        ISpiderClient http,
        ISpiderSession session,
        ISpiderAssetClient? assets = null,
        string defaultSourceId = "default",
        string defaultAuthorizationScope = "default",
        Func<long>? nextEventId = null,
        CancellationToken cancellationToken = default,
        Func<string, bool>? isOperationRetryable = null,
        Func<string, CancellationToken, ValueTask<string?>>? secretResolver = null)
        : this(
            tenantId,
            solutionId,
            spiderId,
            spiderVersion,
            runId,
            taskId,
            attemptEpoch,
            http,
            session,
            assets,
            defaultSourceId,
            defaultAuthorizationScope,
            nextEventId,
            cancellationToken,
            isOperationRetryable,
            secretResolver,
            js: null)
    {
    }

    /// <summary>
    /// Initializes a new <see cref="SpiderContext"/> with an optional JS sandbox helper client (<c>ADR-0018</c>).
    /// </summary>
    public SpiderContext(
        TenantId tenantId,
        SolutionId solutionId,
        SpiderId spiderId,
        SpiderVersionId spiderVersion,
        RunId runId,
        GlobalTaskId taskId,
        AttemptEpoch attemptEpoch,
        ISpiderClient http,
        ISpiderSession session,
        ISpiderAssetClient? assets,
        string defaultSourceId,
        string defaultAuthorizationScope,
        Func<long>? nextEventId,
        CancellationToken cancellationToken,
        Func<string, bool>? isOperationRetryable,
        Func<string, CancellationToken, ValueTask<string?>>? secretResolver,
        ISpiderJsClient? js)
    {
        ArgumentNullException.ThrowIfNull(spiderVersion);
        ArgumentNullException.ThrowIfNull(http);
        ArgumentNullException.ThrowIfNull(session);
        ArgumentException.ThrowIfNullOrWhiteSpace(defaultSourceId);
        ArgumentException.ThrowIfNullOrWhiteSpace(defaultAuthorizationScope);

        TenantId = tenantId;
        SolutionId = solutionId;
        SpiderId = spiderId;
        SpiderVersion = spiderVersion;
        RunId = runId;
        TaskId = taskId;
        AttemptEpoch = attemptEpoch;
        Http = http;
        Session = session;
        Assets = assets ?? DefaultSpiderAssetClient.Instance;
        Js = js ?? DisabledSpiderJsClient.Instance;
        DefaultSourceId = defaultSourceId.Trim();
        DefaultAuthorizationScope = defaultAuthorizationScope.Trim();
        _nextEventId = nextEventId ?? CreateDefaultEventIdGenerator();
        _isOperationRetryable = isOperationRetryable;
        _secretResolver = secretResolver;
        CancellationToken = cancellationToken;
    }

    /// <summary>
    /// Gets the owning tenant identifier.
    /// </summary>
    public TenantId TenantId { get; }

    /// <summary>
    /// Gets the owning solution identifier.
    /// </summary>
    public SolutionId SolutionId { get; }

    /// <summary>
    /// Gets the spider identifier.
    /// </summary>
    public SpiderId SpiderId { get; }

    /// <summary>
    /// Gets the pinned spider version identity.
    /// </summary>
    public SpiderVersionId SpiderVersion { get; }

    /// <summary>
    /// Gets the current Run identifier.
    /// </summary>
    public RunId RunId { get; }

    /// <summary>
    /// Gets the current Task identifier.
    /// </summary>
    public GlobalTaskId TaskId { get; }

    /// <summary>
    /// Gets the current Attempt fencing epoch.
    /// </summary>
    public AttemptEpoch AttemptEpoch { get; }

    /// <summary>
    /// Gets the controlled HTTP client for imperative requests.
    /// </summary>
    public ISpiderClient Http { get; }

    /// <summary>
    /// Gets the isolated authorization session.
    /// </summary>
    public ISpiderSession Session { get; }

    /// <summary>
    /// Gets the asset helper client.
    /// </summary>
    public ISpiderAssetClient Assets { get; }

    /// <summary>
    /// Gets the optional isolated JavaScript sandbox helper client (<c>ADR-0018</c>).
    /// </summary>
    public ISpiderJsClient Js { get; }

    /// <summary>
    /// Gets the default authorized source identifier for derived tasks.
    /// </summary>
    public string DefaultSourceId { get; }

    /// <summary>
    /// Gets the default authorization scope for derived tasks.
    /// </summary>
    public string DefaultAuthorizationScope { get; }

    /// <summary>
    /// Gets the cancellation token governing this attempt.
    /// </summary>
    public CancellationToken CancellationToken { get; }

    /// <summary>
    /// Gets a value indicating whether at least one result has been explicitly emitted via <see cref="EmitResultAsync{T}"/>.
    /// Used by generated operation dispatchers so return values are not double-submitted.
    /// </summary>
    public bool HasEmittedResults => _effectsBuilder.HasResults;

    /// <summary>
    /// Emits a typed business result record to the independent Pipeline branch.
    /// </summary>
    public ValueTask EmitResultAsync<T>(
        T result,
        string? businessKey = null,
        string? idempotencyKey = null,
        CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        PersistenceContractValidator.ValidateOrThrow(result);

        byte[] payload = SpiderJsonDefaults.SerializeToUtf8Bytes(result);
        string schemaId = typeof(T).FullName ?? typeof(T).Name;
        _effectsBuilder.AddResult(new ResultEffect(schemaId, payload, businessKey, idempotencyKey));
        return ValueTask.CompletedTask;
    }

    /// <summary>
    /// Records pre-serialized UTF-8 JSON result bytes (used by generated operation dispatchers).
    /// </summary>
    public ValueTask EmitSerializedResultAsync(
        ReadOnlyMemory<byte> payloadUtf8Json,
        string schemaId,
        string? businessKey = null,
        string? idempotencyKey = null,
        CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        ArgumentException.ThrowIfNullOrWhiteSpace(schemaId);
        _effectsBuilder.AddResult(new ResultEffect(schemaId, payloadUtf8Json, businessKey, idempotencyKey));
        return ValueTask.CompletedTask;
    }

    /// <summary>
    /// Emits an explicit durable <see cref="TaskSpec"/> as a child task to be committed atomically.
    /// </summary>
    public ValueTask EmitTaskAsync(
        TaskSpec task,
        DedupKey? explicitDedupKey = null,
        CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        ArgumentNullException.ThrowIfNull(task);
        _effectsBuilder.AddChildTask(new ChildTaskEffect(task, explicitDedupKey));
        return ValueTask.CompletedTask;
    }

    /// <summary>
    /// Emits a durable child <see cref="TaskKind.Operation"/> task using the current context's tenant, solution, spider, and version.
    /// </summary>
    public ValueTask EmitOperationAsync<TInput>(
        string operationId,
        TInput input,
        string? businessKey = null,
        string? sourceId = null,
        string? authorizationScope = null,
        string? sessionAffinityKey = null,
        int priority = 0,
        DateTimeOffset? dueAtUtc = null,
        DateTimeOffset? deadlineUtc = null,
        DedupPolicy? dedupPolicy = null,
        RetryPolicy? retryPolicy = null,
        CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        ArgumentException.ThrowIfNullOrWhiteSpace(operationId);
        PersistenceContractValidator.ValidateOrThrow(input);

        byte[] inputBytes = SpiderJsonDefaults.SerializeToUtf8Bytes(input);
        string schemaId = typeof(TInput).FullName ?? typeof(TInput).Name;

        string trimmedOpId = operationId.Trim();
        RetryPolicy effectiveRetryPolicy = retryPolicy ?? RetryPolicy.Default;
        if (_isOperationRetryable is not null && !_isOperationRetryable(trimmedOpId))
        {
            effectiveRetryPolicy = effectiveRetryPolicy with { MaxAttempts = 1 };
        }

        TaskSpec spec = new(
            kind: TaskKind.Operation,
            spiderId: SpiderId,
            spiderVersion: SpiderVersion,
            targetName: trimmedOpId,
            schemaId: schemaId,
            inputUtf8Json: inputBytes,
            largeInputRef: null,
            declarativeRequest: null,
            businessKey: businessKey,
            tenantId: TenantId,
            solutionId: SolutionId,
            sourceId: sourceId ?? DefaultSourceId,
            authorizationScope: authorizationScope ?? DefaultAuthorizationScope,
            sessionAffinityKey: sessionAffinityKey ?? Session.Id,
            priority: priority,
            dueAtUtc: dueAtUtc,
            deadlineUtc: deadlineUtc,
            dedupPolicy: dedupPolicy,
            retryPolicy: effectiveRetryPolicy,
            parentTaskId: TaskId);

        _effectsBuilder.AddChildTask(new ChildTaskEffect(spec));
        return ValueTask.CompletedTask;
    }

    /// <summary>
    /// Emits a declarative child <see cref="TaskKind.Handler"/> task for a <see cref="RequestSpec"/>.
    /// </summary>
    public ValueTask EmitRequestAsync(
        RequestSpec request,
        string? businessKey = null,
        CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        ArgumentNullException.ThrowIfNull(request);

        string handlerId = string.IsNullOrWhiteSpace(request.HandlerId)
            ? throw new ArgumentException("Declarative RequestSpec emitted as a child task must specify HandlerId.", nameof(request))
            : request.HandlerId;

        TaskSpec spec = new(
            kind: TaskKind.Handler,
            spiderId: SpiderId,
            spiderVersion: SpiderVersion,
            targetName: handlerId,
            schemaId: typeof(RequestSpec).FullName!,
            inputUtf8Json: ReadOnlyMemory<byte>.Empty,
            largeInputRef: null,
            declarativeRequest: request,
            businessKey: businessKey,
            tenantId: TenantId,
            solutionId: SolutionId,
            sourceId: request.Target.SourceId,
            authorizationScope: request.Target.AuthorizationScope,
            sessionAffinityKey: request.SessionAffinityKey ?? request.Target.SessionId,
            priority: request.Priority,
            dueAtUtc: request.DueAtUtc,
            deadlineUtc: request.DeadlineUtc,
            dedupPolicy: request.DedupPolicy,
            retryPolicy: request.RetryPolicy,
            parentTaskId: TaskId);

        _effectsBuilder.AddChildTask(new ChildTaskEffect(spec));
        return ValueTask.CompletedTask;
    }

    /// <summary>
    /// Emits a remote asset download request to <c>AssetEngine</c>.
    /// </summary>
    public ValueTask EmitAssetAsync(
        RequestSpec request,
        string? logicalName = null,
        string? expectedSha256 = null,
        string? businessKey = null,
        CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        ArgumentNullException.ThrowIfNull(request);
        _effectsBuilder.AddRemoteAsset(new RemoteAssetEffect(request, logicalName, expectedSha256, businessKey));
        return ValueTask.CompletedTask;
    }

    /// <summary>
    /// Emits already-available binary asset content without re-downloading over the network.
    /// </summary>
    public ValueTask EmitAssetContentAsync(
        ReadOnlyMemory<byte> content,
        string contentType,
        string fileName,
        string? businessKey = null,
        CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        ArgumentException.ThrowIfNullOrWhiteSpace(contentType);
        ArgumentException.ThrowIfNullOrWhiteSpace(fileName);

        ReadOnlyMemory<byte> ownedCopy = content.ToArray();
        AssetId digest = AssetId.FromContent(ownedCopy.Span);
        _effectsBuilder.AddInlineAsset(new InlineAssetEffect(ownedCopy, contentType.Trim(), fileName.Trim(), digest, businessKey));
        return ValueTask.CompletedTask;
    }

    /// <summary>
    /// Emits a durable domain event persisted to the transactional outbox.
    /// </summary>
    public ValueTask EmitEventAsync<TPayload>(
        string eventType,
        TPayload payload,
        CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        ArgumentException.ThrowIfNullOrWhiteSpace(eventType);
        PersistenceContractValidator.ValidateOrThrow(payload);

        byte[] payloadBytes = SpiderJsonDefaults.SerializeToUtf8Bytes(payload);
        EventId eventId = new(_nextEventId());
        _effectsBuilder.AddDomainEvent(new DomainEventEffect(eventId, eventType.Trim(), payloadBytes, DateTimeOffset.UtcNow));
        return ValueTask.CompletedTask;
    }

    /// <summary>
    /// Emits a durable cursor checkpoint committed atomically with results and child tasks.
    /// </summary>
    public ValueTask SaveCheckpointAsync<TState>(
        string cursorName,
        TState state,
        long sequenceNumber,
        CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        ArgumentException.ThrowIfNullOrWhiteSpace(cursorName);
        ArgumentOutOfRangeException.ThrowIfNegative(sequenceNumber);
        PersistenceContractValidator.ValidateOrThrow(state);

        byte[] stateBytes = SpiderJsonDefaults.SerializeToUtf8Bytes(state);
        _effectsBuilder.AddCheckpoint(new CheckpointEffect(cursorName.Trim(), stateBytes, sequenceNumber));
        return ValueTask.CompletedTask;
    }

    /// <summary>
    /// Resolves a tenant-scoped secret reference at execution time from the runtime vault without
    /// persisting plaintext credentials in Tasks, Plans, or child effects (<c>P0-3</c>, <c>ADR-0010</c>).
    /// Environment-variable (<c>env:</c>) and cross-tenant/path references are rejected.
    /// </summary>
    public async ValueTask<string?> ResolveSecretAsync(string secretRef, CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(secretRef);
        string trimmed = secretRef.Trim();
        if (trimmed.StartsWith("env:", StringComparison.OrdinalIgnoreCase) ||
            trimmed.Contains("..", StringComparison.Ordinal) ||
            trimmed.Contains('/', StringComparison.Ordinal) ||
            trimmed.Contains('\\', StringComparison.Ordinal))
        {
            throw new ArgumentException(
                "Secret reference must be a valid tenant-scoped secret identifier (environment variable and path references are forbidden).",
                nameof(secretRef));
        }

        if (ct.CanBeCanceled && CancellationToken.CanBeCanceled && ct != CancellationToken)
        {
            using CancellationTokenSource linked = CancellationTokenSource.CreateLinkedTokenSource(ct, CancellationToken);
            linked.Token.ThrowIfCancellationRequested();
            return _secretResolver is null
                ? null
                : await _secretResolver(trimmed, linked.Token).ConfigureAwait(false);
        }

        CancellationToken effectiveCt = ct.CanBeCanceled ? ct : CancellationToken;
        effectiveCt.ThrowIfCancellationRequested();
        return _secretResolver is null
            ? null
            : await _secretResolver(trimmed, effectiveCt).ConfigureAwait(false);
    }

    /// <summary>
    /// Builds an immutable <see cref="TaskEffects"/> snapshot of all effects emitted during this attempt.
    /// </summary>
    public TaskEffects BuildEffects() => _effectsBuilder.Build();

    private static Func<long> CreateDefaultEventIdGenerator()
    {
        long sequence = 0;
        return () => Interlocked.Increment(ref sequence);
    }
}
