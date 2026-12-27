using System.Net;
using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Models;
using Maguire.Abstractions.Ports;

namespace Maguire.Assets;

/// <summary>
/// Configuration options for <see cref="AssetEngine"/> (<c>TECHNICAL-SPEC.md</c> §9.2, §11.2, §12.5).
/// </summary>
public sealed class AssetEngineOptions
{
    /// <summary>
    /// Gets the logical store identifier recorded in committed <see cref="StoredObjectRef"/> records.
    /// </summary>
    public string StoreId { get; init; } = "local";

    /// <summary>
    /// Gets the default bucket or container name for committed CAS assets.
    /// </summary>
    public string DefaultBucket { get; init; } = "assets";

    /// <summary>
    /// Gets the local staging directory used for durable <see cref="RandomAccess"/> range-resume files.
    /// </summary>
    public string StagingDirectory { get; init; } = Path.Combine(Path.GetTempPath(), "maguire-asset-staging");

    /// <summary>
    /// Gets the pooled chunk buffer size in bytes used during streaming download and hashing (defaults to 64 KiB).
    /// </summary>
    public int StreamChunkSizeBytes { get; init; } = 64 * 1024;

    /// <summary>
    /// Gets the maximum number of flushed bytes between durable checkpoint persistence writes (defaults to 128 KiB).
    /// </summary>
    public long CheckpointFlushIntervalBytes { get; init; } = 128 * 1024;

    /// <summary>
    /// Gets the maximum ceiling in bytes for a single immutable <see cref="AssetPackWriter"/> pack (defaults to 64 MiB; range 64–256 MiB).
    /// </summary>
    public long PackCeilingBytes { get; init; } = 64L * 1024 * 1024;

    /// <summary>
    /// Gets the maximum allowed response bytes for a single asset download (defaults to 2 GiB).
    /// </summary>
    public long MaxAssetBytes { get; init; } = 2L * 1024 * 1024 * 1024;

    /// <summary>
    /// Gets the maximum number of hop-by-hop HTTP redirects allowed per asset download (defaults to 5).
    /// </summary>
    public int MaxRedirects { get; init; } = 5;

    /// <summary>
    /// Gets a value indicating whether hop-by-hop SSRF protection is enforced on asset requests and redirects (defaults to <see langword="true"/>).
    /// </summary>
    public bool EnforceSsrfProtection { get; init; } = true;

    /// <summary>
    /// Gets explicitly authorized loopback authorities (<c>host:port</c>) permitted for local test servers.
    /// </summary>
    public IReadOnlySet<string> AllowedLoopbackAuthorities { get; init; } =
        new HashSet<string>(StringComparer.OrdinalIgnoreCase);

    /// <summary>
    /// Gets an optional custom DNS resolver callback used for SSRF validation and deterministic testing.
    /// </summary>
    public Func<string, CancellationToken, ValueTask<IPAddress[]>>? DnsResolver { get; init; }

    /// <summary>
    /// Gets the <see cref="System.TimeProvider"/> used for timestamps.
    /// </summary>
    public TimeProvider TimeProvider { get; init; } = TimeProvider.System;
}

/// <summary>
/// Request submitted to <see cref="AssetEngine.DownloadAndCommitAsync"/>.
/// </summary>
public sealed record AssetDownloadRequest
{
    /// <summary>
    /// Initializes a new <see cref="AssetDownloadRequest"/>.
    /// </summary>
    public AssetDownloadRequest(
        TenantId tenantId,
        SolutionId solutionId,
        SpiderId spiderId,
        SpiderVersionId spiderVersion,
        RunId runId,
        GlobalTaskId taskId,
        AttemptEpoch attemptEpoch,
        WorkerIdentity worker,
        RequestSpec request,
        string assetKey,
        AssetId? expectedDigest = null,
        bool allowRangeResume = true,
        string? bucket = null)
    {
        if (!tenantId.IsValid)
        {
            throw new ArgumentException("TenantId must be valid.", nameof(tenantId));
        }

        if (!solutionId.IsValid)
        {
            throw new ArgumentException("SolutionId must be valid.", nameof(solutionId));
        }

        if (!spiderId.IsValid)
        {
            throw new ArgumentException("SpiderId must be valid.", nameof(spiderId));
        }

        ArgumentNullException.ThrowIfNull(spiderVersion);
        ArgumentNullException.ThrowIfNull(request);
        ArgumentException.ThrowIfNullOrWhiteSpace(assetKey);

        TenantId = tenantId;
        SolutionId = solutionId;
        SpiderId = spiderId;
        SpiderVersion = spiderVersion;
        RunId = runId;
        TaskId = taskId;
        AttemptEpoch = attemptEpoch;
        Worker = worker;
        Request = request;
        AssetKey = assetKey.Trim();
        ExpectedDigest = expectedDigest;
        AllowRangeResume = allowRangeResume;
        Bucket = string.IsNullOrWhiteSpace(bucket) ? null : bucket.Trim();
    }

    /// <summary>Gets the owning tenant identifier.</summary>
    public TenantId TenantId { get; }

    /// <summary>Gets the owning solution identifier.</summary>
    public SolutionId SolutionId { get; }

    /// <summary>Gets the spider identifier.</summary>
    public SpiderId SpiderId { get; }

    /// <summary>Gets the pinned spider version.</summary>
    public SpiderVersionId SpiderVersion { get; }

    /// <summary>Gets the owning run identifier.</summary>
    public RunId RunId { get; }

    /// <summary>Gets the owning task identifier.</summary>
    public GlobalTaskId TaskId { get; }

    /// <summary>Gets the current attempt epoch.</summary>
    public AttemptEpoch AttemptEpoch { get; }

    /// <summary>Gets the executing worker identity.</summary>
    public WorkerIdentity Worker { get; }

    /// <summary>Gets the declarative request specification.</summary>
    public RequestSpec Request { get; }

    /// <summary>Gets the stable logical asset key used for durable checkpoint tracking.</summary>
    public string AssetKey { get; }

    /// <summary>Gets the optional expected SHA-256 content digest.</summary>
    public AssetId? ExpectedDigest { get; }

    /// <summary>Gets a value indicating whether HTTP <c>Range</c> checkpoint resume is enabled.</summary>
    public bool AllowRangeResume { get; }

    /// <summary>Gets an optional bucket override.</summary>
    public string? Bucket { get; }
}

/// <summary>
/// Result returned by <see cref="AssetEngine.DownloadAndCommitAsync"/> after object store verification and catalog commit.
/// </summary>
/// <param name="ObjectRecord">Committed tenant-scoped CAS object record.</param>
/// <param name="StoredRef">Immutable <see cref="StoredObjectRef"/>.</param>
/// <param name="DeduplicatedByCas"><see langword="true"/> if an existing verified CAS object was reused.</param>
/// <param name="ResumedFromCheckpoint"><see langword="true"/> if completed via HTTP <c>206</c> checkpoint resume.</param>
/// <param name="RestartedFromZeroOnFallback"><see langword="true"/> if a resume was cleanly restarted from byte 0 (e.g., server returned <c>200</c> or changed strong ETag).</param>
/// <param name="FinalHttpStatusCode">Final HTTP status code observed for the completed transfer.</param>
/// <param name="ETag">Observed response ETag.</param>
/// <param name="BytesWrittenThisCall">Bytes written to disk during this invocation.</param>
public sealed record AssetDownloadResult(
    AssetObjectRecord ObjectRecord,
    StoredObjectRef StoredRef,
    bool DeduplicatedByCas,
    bool ResumedFromCheckpoint,
    bool RestartedFromZeroOnFallback,
    int FinalHttpStatusCode,
    string? ETag,
    long BytesWrittenThisCall);
