using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Ports;

namespace Maguire.Abstractions.Models;

/// <summary>
/// Extracted business data record emitted by a Task attempt.
/// </summary>
/// <param name="SchemaId">Versioned schema identifier.</param>
/// <param name="PayloadUtf8Json">UTF-8 JSON serialized payload.</param>
/// <param name="BusinessKey">Optional business correlation key.</param>
/// <param name="IdempotencyKey">Optional explicit delivery idempotency key.</param>
public sealed record ResultEffect(
    string SchemaId,
    ReadOnlyMemory<byte> PayloadUtf8Json,
    string? BusinessKey = null,
    string? IdempotencyKey = null);

/// <summary>
/// Durable child task derived atomically within the parent task commit transaction.
/// </summary>
/// <param name="Task">Durable child task specification.</param>
/// <param name="ExplicitDedupKey">Optional precomputed deduplication key.</param>
public sealed record ChildTaskEffect(
    TaskSpec Task,
    DedupKey? ExplicitDedupKey = null);

/// <summary>
/// Remote asset download request emitted to <c>AssetEngine</c>.
/// </summary>
/// <param name="Request">Declarative remote asset request.</param>
/// <param name="LogicalName">Optional logical file or asset name.</param>
/// <param name="ExpectedSha256">Optional expected SHA-256 hex digest.</param>
/// <param name="BusinessKey">Optional business correlation key.</param>
public sealed record RemoteAssetEffect(
    RequestSpec Request,
    string? LogicalName = null,
    string? ExpectedSha256 = null,
    string? BusinessKey = null);

/// <summary>
/// Inline binary asset already available in memory without requiring network download.
/// </summary>
/// <param name="ContentBytes">Asset payload bytes.</param>
/// <param name="ContentType">MIME media type.</param>
/// <param name="FileName">Logical file name.</param>
/// <param name="ContentDigest">SHA-256 content digest.</param>
/// <param name="BusinessKey">Optional business correlation key.</param>
public sealed record InlineAssetEffect(
    ReadOnlyMemory<byte> ContentBytes,
    string ContentType,
    string FileName,
    AssetId ContentDigest,
    string? BusinessKey = null);

/// <summary>
/// Domain event persisted to the transactional outbox alongside task state.
/// </summary>
/// <param name="EventId">Idempotent 64-bit event identifier.</param>
/// <param name="EventType">Versioned event type name.</param>
/// <param name="PayloadUtf8Json">UTF-8 JSON event payload.</param>
/// <param name="OccurredAtUtc">UTC timestamp when the event occurred.</param>
public sealed record DomainEventEffect(
    EventId EventId,
    string EventType,
    ReadOnlyMemory<byte> PayloadUtf8Json,
    DateTimeOffset OccurredAtUtc);

/// <summary>
/// Durable pagination or incremental cursor checkpoint committed atomically with results and child tasks.
/// </summary>
/// <param name="CursorName">Logical cursor identifier.</param>
/// <param name="CursorStateUtf8Json">UTF-8 JSON serialized cursor state.</param>
/// <param name="SequenceNumber">Monotonic sequence number for cursor ordering.</param>
public sealed record CheckpointEffect(
    string CursorName,
    ReadOnlyMemory<byte> CursorStateUtf8Json,
    long SequenceNumber);

/// <summary>
/// Non-mutually-exclusive aggregate of all side effects emitted by a single Task attempt (<c>01-SPIDER-SDK.md</c> §2).
/// An attempt may emit zero or more of every effect category simultaneously.
/// </summary>
public sealed class TaskEffects
{
    /// <summary>
    /// Gets an empty <see cref="TaskEffects"/> instance.
    /// </summary>
    public static TaskEffects Empty { get; } = new(
        Array.Empty<ResultEffect>(),
        Array.Empty<ChildTaskEffect>(),
        Array.Empty<RemoteAssetEffect>(),
        Array.Empty<InlineAssetEffect>(),
        Array.Empty<DomainEventEffect>(),
        Array.Empty<CheckpointEffect>());

    /// <summary>
    /// Initializes a new immutable <see cref="TaskEffects"/> snapshot.
    /// </summary>
    public TaskEffects(
        IReadOnlyList<ResultEffect> results,
        IReadOnlyList<ChildTaskEffect> childTasks,
        IReadOnlyList<RemoteAssetEffect> remoteAssets,
        IReadOnlyList<InlineAssetEffect> inlineAssets,
        IReadOnlyList<DomainEventEffect> domainEvents,
        IReadOnlyList<CheckpointEffect> checkpoints,
        IReadOnlyList<StagedAssetCommitRecord>? stagedAssets = null)
    {
        ArgumentNullException.ThrowIfNull(results);
        ArgumentNullException.ThrowIfNull(childTasks);
        ArgumentNullException.ThrowIfNull(remoteAssets);
        ArgumentNullException.ThrowIfNull(inlineAssets);
        ArgumentNullException.ThrowIfNull(domainEvents);
        ArgumentNullException.ThrowIfNull(checkpoints);

        Results = results;
        ChildTasks = childTasks;
        RemoteAssets = remoteAssets;
        InlineAssets = inlineAssets;
        DomainEvents = domainEvents;
        Checkpoints = checkpoints;
        StagedAssets = stagedAssets ?? Array.Empty<StagedAssetCommitRecord>();
    }

    /// <summary>
    /// Gets emitted business result records.
    /// </summary>
    public IReadOnlyList<ResultEffect> Results { get; }

    /// <summary>
    /// Gets emitted durable child tasks.
    /// </summary>
    public IReadOnlyList<ChildTaskEffect> ChildTasks { get; }

    /// <summary>
    /// Gets emitted remote asset download requests.
    /// </summary>
    public IReadOnlyList<RemoteAssetEffect> RemoteAssets { get; }

    /// <summary>
    /// Gets emitted inline binary assets.
    /// </summary>
    public IReadOnlyList<InlineAssetEffect> InlineAssets { get; }

    /// <summary>
    /// Gets emitted transactional outbox domain events.
    /// </summary>
    public IReadOnlyList<DomainEventEffect> DomainEvents { get; }

    /// <summary>
    /// Gets emitted pagination or progress checkpoints.
    /// </summary>
    public IReadOnlyList<CheckpointEffect> Checkpoints { get; }

    /// <summary>
    /// Gets pre-staged CAS asset commit descriptors ready for atomic DB catalog commit.
    /// </summary>
    public IReadOnlyList<StagedAssetCommitRecord> StagedAssets { get; }

    /// <summary>
    /// Gets a value indicating whether any effect was produced.
    /// </summary>
    public bool IsEmpty =>
        Results.Count == 0 &&
        ChildTasks.Count == 0 &&
        RemoteAssets.Count == 0 &&
        InlineAssets.Count == 0 &&
        DomainEvents.Count == 0 &&
        Checkpoints.Count == 0 &&
        StagedAssets.Count == 0;
}

/// <summary>
/// Thread-safe mutable builder used during a Task attempt to accumulate <see cref="TaskEffects"/>.
/// </summary>
public sealed class TaskEffectsBuilder
{
    private readonly Lock _gate = new();
    private readonly List<ResultEffect> _results = [];
    private readonly List<ChildTaskEffect> _childTasks = [];
    private readonly List<RemoteAssetEffect> _remoteAssets = [];
    private readonly List<InlineAssetEffect> _inlineAssets = [];
    private readonly List<DomainEventEffect> _domainEvents = [];
    private readonly List<CheckpointEffect> _checkpoints = [];
    private readonly List<StagedAssetCommitRecord> _stagedAssets = [];

    /// <summary>
    /// Gets a value indicating whether at least one <see cref="ResultEffect"/> has been added.
    /// </summary>
    public bool HasResults
    {
        get
        {
            using (_gate.EnterScope())
            {
                return _results.Count > 0;
            }
        }
    }

    /// <summary>
    /// Adds a business result effect.
    /// </summary>
    /// <param name="effect">The result effect.</param>
    public void AddResult(ResultEffect effect)
    {
        ArgumentNullException.ThrowIfNull(effect);
        using (_gate.EnterScope())
        {
            _results.Add(effect);
        }
    }

    /// <summary>
    /// Adds a durable child task effect.
    /// </summary>
    /// <param name="effect">The child task effect.</param>
    public void AddChildTask(ChildTaskEffect effect)
    {
        ArgumentNullException.ThrowIfNull(effect);
        using (_gate.EnterScope())
        {
            _childTasks.Add(effect);
        }
    }

    /// <summary>
    /// Adds a remote asset download effect.
    /// </summary>
    /// <param name="effect">The remote asset effect.</param>
    public void AddRemoteAsset(RemoteAssetEffect effect)
    {
        ArgumentNullException.ThrowIfNull(effect);
        using (_gate.EnterScope())
        {
            _remoteAssets.Add(effect);
        }
    }

    /// <summary>
    /// Adds an inline binary asset effect.
    /// </summary>
    /// <param name="effect">The inline asset effect.</param>
    public void AddInlineAsset(InlineAssetEffect effect)
    {
        ArgumentNullException.ThrowIfNull(effect);
        using (_gate.EnterScope())
        {
            _inlineAssets.Add(effect);
        }
    }

    /// <summary>
    /// Adds a domain event effect.
    /// </summary>
    /// <param name="effect">The domain event effect.</param>
    public void AddDomainEvent(DomainEventEffect effect)
    {
        ArgumentNullException.ThrowIfNull(effect);
        using (_gate.EnterScope())
        {
            _domainEvents.Add(effect);
        }
    }

    /// <summary>
    /// Adds a checkpoint effect.
    /// </summary>
    /// <param name="effect">The checkpoint effect.</param>
    public void AddCheckpoint(CheckpointEffect effect)
    {
        ArgumentNullException.ThrowIfNull(effect);
        using (_gate.EnterScope())
        {
            _checkpoints.Add(effect);
        }
    }

    /// <summary>
    /// Adds a staged asset commit record.
    /// </summary>
    /// <param name="record">The staged asset commit record.</param>
    public void AddStagedAsset(StagedAssetCommitRecord record)
    {
        ArgumentNullException.ThrowIfNull(record);
        using (_gate.EnterScope())
        {
            _stagedAssets.Add(record);
        }
    }

    /// <summary>
    /// Produces an immutable snapshot of all accumulated effects.
    /// </summary>
    /// <returns>An immutable <see cref="TaskEffects"/> snapshot.</returns>
    public TaskEffects Build()
    {
        using (_gate.EnterScope())
        {
            return new TaskEffects(
                Array.AsReadOnly(_results.ToArray()),
                Array.AsReadOnly(_childTasks.ToArray()),
                Array.AsReadOnly(_remoteAssets.ToArray()),
                Array.AsReadOnly(_inlineAssets.ToArray()),
                Array.AsReadOnly(_domainEvents.ToArray()),
                Array.AsReadOnly(_checkpoints.ToArray()),
                Array.AsReadOnly(_stagedAssets.ToArray()));
        }
    }
}

/// <summary>
/// Execution outcome classification for a single Task attempt.
/// </summary>
public enum AttemptOutcomeKind
{
    /// <summary>
    /// Attempt succeeded and its effects should be committed atomically.
    /// </summary>
    Succeeded = 0,

    /// <summary>
    /// Attempt failed transiently and may be retried subject to retry budget.
    /// </summary>
    RetryableFailure = 1,

    /// <summary>
    /// Attempt failed permanently and should transition to <c>Dead</c>.
    /// </summary>
    PermanentFailure = 2,

    /// <summary>
    /// Attempt was cancelled.
    /// </summary>
    Cancelled = 3,

    /// <summary>
    /// Worker lost lease ownership before commit.
    /// </summary>
    LeaseLost = 4,
}

/// <summary>
/// Optional per-phase timing and HTTP response metadata captured for a single Task attempt (Schema V12).
/// </summary>
/// <param name="QueueWaitMs">Elapsed milliseconds between task availability and worker lease claim.</param>
/// <param name="QuotaWaitMs">Cumulative milliseconds spent waiting for resource admission/stage permits.</param>
/// <param name="HttpMs">Cumulative milliseconds spent executing HTTP transport calls (excluding admission wait).</param>
/// <param name="PlaywrightMs">Cumulative milliseconds spent executing Playwright browser transport calls (excluding admission wait).</param>
/// <param name="DownloadMs">Cumulative milliseconds spent executing file/asset downloader transport calls (excluding admission wait).</param>
/// <param name="ParseMs">Cumulative milliseconds spent executing spider handler/operation parsing logic.</param>
/// <param name="CommitMs">Elapsed milliseconds spent committing attempt outcomes and effects.</param>
/// <param name="HttpStatusCode">Last observed HTTP response status code for this attempt, if any.</param>
/// <param name="ResponseBytes">Cumulative response payload byte count observed during this attempt, if any.</param>
/// <param name="PrimaryExchangeId">Identifier of the last captured <c>runtime.http_exchange</c> row for this attempt (Schema V13).</param>
public sealed record AttemptPhaseTimings(
    double? QueueWaitMs = null,
    double? QuotaWaitMs = null,
    double? HttpMs = null,
    double? PlaywrightMs = null,
    double? DownloadMs = null,
    double? ParseMs = null,
    double? CommitMs = null,
    int? HttpStatusCode = null,
    long? ResponseBytes = null,
    long? PrimaryExchangeId = null);

/// <summary>
/// Final outcome and accumulated <see cref="TaskEffects"/> produced by a Task attempt.
/// </summary>
/// <param name="Kind">Outcome classification.</param>
/// <param name="Effects">Accumulated side effects.</param>
/// <param name="ErrorCategory">Optional sanitized error category.</param>
/// <param name="ErrorMessage">Optional sanitized error summary.</param>
/// <param name="RetryAfter">Optional server-requested retry delay.</param>
/// <param name="CompletedAtUtc">UTC timestamp when the attempt completed.</param>
/// <param name="PhaseTimings">Optional per-phase timing and HTTP response telemetry (Schema V12).</param>
public sealed record AttemptOutcome(
    AttemptOutcomeKind Kind,
    TaskEffects Effects,
    string? ErrorCategory = null,
    string? ErrorMessage = null,
    TimeSpan? RetryAfter = null,
    DateTimeOffset CompletedAtUtc = default,
    AttemptPhaseTimings? PhaseTimings = null);
