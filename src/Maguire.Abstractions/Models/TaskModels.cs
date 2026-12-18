using Maguire.Abstractions.Identifiers;

namespace Maguire.Abstractions.Models;

/// <summary>
/// Durable logical task kind.
/// </summary>
public enum TaskKind
{
    /// <summary>
    /// Invokes a registered <c>[SpiderOperation]</c> method with typed durable business input.
    /// </summary>
    Operation = 0,

    /// <summary>
    /// Executes a declarative request and dispatches its response to a registered <c>[SpiderHandler]</c>.
    /// </summary>
    Handler = 1,

    /// <summary>
    /// Downloads and commits a binary asset through <c>AssetEngine</c>.
    /// </summary>
    AssetDownload = 2,
}

/// <summary>
/// Durable, serializable specification for a logical Task.
/// Stores only business inputs and stable Operation/Handler identifiers (never CLR delegates, closures, or <c>HttpClient</c>).
/// </summary>
public sealed record TaskSpec
{
    /// <summary>
    /// Initializes a new <see cref="TaskSpec"/>.
    /// </summary>
    public TaskSpec(
        TaskKind kind,
        SpiderId spiderId,
        SpiderVersionId spiderVersion,
        string targetName,
        string schemaId,
        ReadOnlyMemory<byte> inputUtf8Json,
        StoredObjectRef? largeInputRef,
        RequestSpec? declarativeRequest,
        string? businessKey,
        TenantId tenantId,
        SolutionId solutionId,
        string sourceId,
        string authorizationScope,
        string? sessionAffinityKey = null,
        int priority = 0,
        DateTimeOffset? dueAtUtc = null,
        DateTimeOffset? deadlineUtc = null,
        DedupPolicy? dedupPolicy = null,
        RetryPolicy? retryPolicy = null,
        GlobalTaskId? parentTaskId = null)
    {
        if (!Enum.IsDefined(kind))
        {
            throw new ArgumentOutOfRangeException(nameof(kind));
        }

        if (!spiderId.IsValid)
        {
            throw new ArgumentException("SpiderId must be valid.", nameof(spiderId));
        }

        ArgumentNullException.ThrowIfNull(spiderVersion);
        ArgumentException.ThrowIfNullOrWhiteSpace(targetName);
        ArgumentException.ThrowIfNullOrWhiteSpace(schemaId);

        if (!tenantId.IsValid)
        {
            throw new ArgumentException("TenantId must be valid.", nameof(tenantId));
        }

        if (!solutionId.IsValid)
        {
            throw new ArgumentException("SolutionId must be valid.", nameof(solutionId));
        }

        ArgumentException.ThrowIfNullOrWhiteSpace(sourceId);
        ArgumentException.ThrowIfNullOrWhiteSpace(authorizationScope);

        if (kind is TaskKind.Handler or TaskKind.AssetDownload && declarativeRequest is null)
        {
            throw new ArgumentException($"TaskKind.{kind} requires a non-null DeclarativeRequest.", nameof(declarativeRequest));
        }

        Kind = kind;
        SpiderId = spiderId;
        SpiderVersion = spiderVersion;
        TargetName = targetName.Trim();
        SchemaId = schemaId.Trim();
        InputUtf8Json = inputUtf8Json;
        LargeInputRef = largeInputRef;
        DeclarativeRequest = declarativeRequest;
        BusinessKey = string.IsNullOrWhiteSpace(businessKey) ? null : businessKey.Trim();
        TenantId = tenantId;
        SolutionId = solutionId;
        SourceId = sourceId.Trim();
        AuthorizationScope = authorizationScope.Trim();
        SessionAffinityKey = string.IsNullOrWhiteSpace(sessionAffinityKey) ? null : sessionAffinityKey.Trim();
        Priority = priority;
        DueAtUtc = dueAtUtc;
        DeadlineUtc = deadlineUtc;
        DedupPolicy = dedupPolicy ?? DedupPolicy.Default;
        RetryPolicy = retryPolicy ?? RetryPolicy.Default;
        ParentTaskId = parentTaskId;
    }

    /// <summary>
    /// Gets the logical task kind.
    /// </summary>
    public TaskKind Kind { get; }

    /// <summary>
    /// Gets the owning spider identifier.
    /// </summary>
    public SpiderId SpiderId { get; }

    /// <summary>
    /// Gets the pinned spider version identity.
    /// </summary>
    public SpiderVersionId SpiderVersion { get; }

    /// <summary>
    /// Gets the stable operation or handler identifier.
    /// </summary>
    public string TargetName { get; }

    /// <summary>
    /// Gets the versioned input schema identifier.
    /// </summary>
    public string SchemaId { get; }

    /// <summary>
    /// Gets the serialized UTF-8 JSON business input.
    /// </summary>
    public ReadOnlyMemory<byte> InputUtf8Json { get; }

    /// <summary>
    /// Gets an optional external object reference for oversized inputs.
    /// </summary>
    public StoredObjectRef? LargeInputRef { get; }

    /// <summary>
    /// Gets the declarative request specification for <see cref="TaskKind.Handler"/> or <see cref="TaskKind.AssetDownload"/>.
    /// </summary>
    public RequestSpec? DeclarativeRequest { get; }

    /// <summary>
    /// Gets the optional business correlation key (e.g., SKU or order ID).
    /// </summary>
    public string? BusinessKey { get; }

    /// <summary>
    /// Gets the owning tenant identifier.
    /// </summary>
    public TenantId TenantId { get; }

    /// <summary>
    /// Gets the owning solution identifier.
    /// </summary>
    public SolutionId SolutionId { get; }

    /// <summary>
    /// Gets the authorized source identifier.
    /// </summary>
    public string SourceId { get; }

    /// <summary>
    /// Gets the authorization isolation scope.
    /// </summary>
    public string AuthorizationScope { get; }

    /// <summary>
    /// Gets the optional session affinity key.
    /// </summary>
    public string? SessionAffinityKey { get; }

    /// <summary>
    /// Gets the task scheduling priority.
    /// </summary>
    public int Priority { get; }

    /// <summary>
    /// Gets the optional earliest execution time in UTC.
    /// </summary>
    public DateTimeOffset? DueAtUtc { get; }

    /// <summary>
    /// Gets the optional execution deadline in UTC.
    /// </summary>
    public DateTimeOffset? DeadlineUtc { get; }

    /// <summary>
    /// Gets the deduplication policy.
    /// </summary>
    public DedupPolicy DedupPolicy { get; }

    /// <summary>
    /// Gets the retry policy.
    /// </summary>
    public RetryPolicy RetryPolicy { get; }

    /// <summary>
    /// Gets the optional parent task identifier.
    /// </summary>
    public GlobalTaskId? ParentTaskId { get; }
}
