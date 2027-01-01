using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Models;
using Maguire.Abstractions.Observability;

namespace Maguire.Abstractions.Ports;

/// <summary>
/// Scope hierarchy and cross-cutting constraint dimension for resource governance (<c>08-CONCURRENCY-OPTIONS.md</c>).
/// </summary>
public enum ResourceScopeKind
{
    /// <summary>
    /// Cluster-wide global limit.
    /// </summary>
    Global = 0,

    /// <summary>
    /// Per-tenant limit.
    /// </summary>
    Tenant = 1,

    /// <summary>
    /// Per-solution limit.
    /// </summary>
    Solution = 2,

    /// <summary>
    /// Per-spider limit.
    /// </summary>
    Spider = 3,

    /// <summary>
    /// Per-run limit.
    /// </summary>
    Run = 4,

    /// <summary>
    /// Cross-cutting authorized data source limit.
    /// </summary>
    Source = 5,

    /// <summary>
    /// Cross-cutting target domain limit.
    /// </summary>
    Domain = 6,

    /// <summary>
    /// Cross-cutting target IP limit.
    /// </summary>
    Ip = 7,

    /// <summary>
    /// Per-worker capacity limit.
    /// </summary>
    Worker = 8,
}

/// <summary>
/// Execution stage whose resource permits are tracked independently (<c>08-CONCURRENCY-OPTIONS.md</c> §4.2).
/// </summary>
public enum ResourceStageKind
{
    /// <summary>
    /// Physical HTTP request execution permit.
    /// </summary>
    Http = 0,

    /// <summary>
    /// CPU parsing/computation slot (never held across network waits).
    /// </summary>
    CpuParse = 1,

    /// <summary>
    /// Persistent storage commit slot.
    /// </summary>
    Storage = 2,

    /// <summary>
    /// Streaming file transfer slot.
    /// </summary>
    FileTransfer = 3,

    /// <summary>
    /// Isolated headless browser slot.
    /// </summary>
    Browser = 4,

    /// <summary>
    /// Isolated JavaScript sandbox execution slot (<c>ADR-0018</c>).
    /// </summary>
    JsSandbox = 5,
}

/// <summary>
/// Enforcement state of a dynamic resource policy update (<c>08-CONCURRENCY-OPTIONS.md</c> §4.3).
/// </summary>
public enum PolicyEnforcementState
{
    /// <summary>
    /// Policy revision accepted and applied to new admissions.
    /// </summary>
    Applied = 0,

    /// <summary>
    /// Reduced ceiling accepted; new admissions halted while in-flight permits drain naturally.
    /// </summary>
    Draining = 1,

    /// <summary>
    /// In-flight occupancy has reached or fallen below the policy limit.
    /// </summary>
    Satisfied = 2,
}

/// <summary>
/// Identifies a specific resource quota scope instance.
/// </summary>
/// <param name="Kind">Scope dimension.</param>
/// <param name="ScopeId">Concrete scope identifier.</param>
public readonly record struct ResourceScopeKey(ResourceScopeKind Kind, string ScopeId);

/// <summary>
/// Versioned resource quota policy for a scope (<c>08-CONCURRENCY-OPTIONS.md</c>).
/// Note: <c>MaxConcurrency == 0</c> explicitly forbids new admissions.
/// </summary>
/// <param name="Scope">Target scope key.</param>
/// <param name="Revision">Monotonic policy revision.</param>
/// <param name="MaxConcurrency">Maximum concurrent permits (<c>0</c> blocks all new admissions).</param>
/// <param name="MaxRequestsPerSecond">Optional rate limit in requests per second.</param>
/// <param name="MaxBufferedBytes">Optional maximum buffered byte budget.</param>
/// <param name="State">Enforcement state.</param>
public sealed record ResourceQuotaPolicy(
    ResourceScopeKey Scope,
    PolicyRevision Revision,
    int MaxConcurrency,
    double? MaxRequestsPerSecond,
    long? MaxBufferedBytes,
    PolicyEnforcementState State = PolicyEnforcementState.Applied);

/// <summary>
/// Point-in-time observability and enforcement snapshot for a resource scope.
/// </summary>
/// <param name="Policy">Effective versioned policy.</param>
/// <param name="CurrentInFlight">Currently occupied concurrency permits.</param>
/// <param name="AvailableConcurrency">Remaining concurrency permits.</param>
/// <param name="CurrentBufferedBytes">Currently reserved buffered bytes.</param>
/// <param name="PrimaryWaitReason">Primary wait reason when constrained.</param>
public sealed record ResourcePolicySnapshot(
    ResourceQuotaPolicy Policy,
    int CurrentInFlight,
    int AvailableConcurrency,
    long CurrentBufferedBytes,
    ResourceWaitReason PrimaryWaitReason);

/// <summary>
/// Multi-scope admission request evaluated atomically by <see cref="IResourceGovernor"/> before physical HTTP transmission.
/// </summary>
/// <param name="TenantId">Tenant scope.</param>
/// <param name="SolutionId">Solution scope.</param>
/// <param name="SpiderId">Spider scope.</param>
/// <param name="RunId">Run scope.</param>
/// <param name="Target">Pre-admission target declaration.</param>
/// <param name="Worker">Requesting worker identity.</param>
/// <param name="EstimatedResponseBytes">Initial byte budget reservation.</param>
/// <param name="ConsumeRateToken">Whether a non-refundable rate token must be consumed on admission.</param>
/// <param name="TargetIp">Optional resolved target IP scope identifier.</param>
public sealed record HttpAdmissionRequest(
    TenantId TenantId,
    SolutionId SolutionId,
    SpiderId SpiderId,
    RunId RunId,
    RequestTarget Target,
    WorkerIdentity Worker,
    long EstimatedResponseBytes = 0,
    bool ConsumeRateToken = true,
    string? TargetIp = null);

/// <summary>
/// Hierarchical admission request evaluated before acquiring an isolated JS sandbox worker slot (<c>ADR-0018</c>).
/// Separate from <see cref="HttpAdmissionRequest"/> so JS execution is governed by <c>Global/Tenant/Solution/Spider/Run/Worker</c>
/// concurrency limits without consuming HTTP rate tokens.
/// </summary>
public sealed record JsSandboxAdmissionRequest(
    TenantId TenantId,
    SolutionId SolutionId,
    SpiderId SpiderId,
    RunId RunId,
    WorkerIdentity Worker,
    string BundleId);

/// <summary>
/// Optional metadata and early concurrency-release extension implemented by governor-issued permits.
/// </summary>
public interface IResourcePermitMetadata : IResourcePermit
{
    /// <summary>
    /// Gets the primary resource wait reason observed while acquiring this permit.
    /// </summary>
    ResourceWaitReason WaitReason { get; }

    /// <summary>
    /// Releases concurrency capacity early (e.g., after wire body buffering) while retaining byte budget until disposal.
    /// </summary>
    void ReleaseConcurrencyEarly();
}

/// <summary>
/// Exception thrown when resource admission fails closed (e.g., quota authority partitioned or scope limit zero).
/// </summary>
public sealed class QuotaAdmissionException : InvalidOperationException
{
    /// <summary>
    /// Initializes a new <see cref="QuotaAdmissionException"/>.
    /// </summary>
    /// <param name="waitReason">Primary resource wait reason.</param>
    /// <param name="message">Diagnostic error message.</param>
    /// <param name="scope">Optional constrained scope key.</param>
    /// <param name="innerException">Optional underlying exception.</param>
    public QuotaAdmissionException(
        ResourceWaitReason waitReason,
        string message,
        ResourceScopeKey? scope = null,
        Exception? innerException = null)
        : base(message, innerException)
    {
        WaitReason = waitReason;
        Scope = scope;
    }

    /// <summary>
    /// Gets the primary resource wait reason that prevented admission.
    /// </summary>
    public ResourceWaitReason WaitReason { get; }

    /// <summary>
    /// Gets the constrained scope key when applicable.
    /// </summary>
    public ResourceScopeKey? Scope { get; }
}

/// <summary>
/// Held resource concurrency/stage/byte permit released idempotently on <see cref="IAsyncDisposable.DisposeAsync"/>.
/// Rate tokens are non-refundable and are not restored on disposal.
/// </summary>
public interface IResourcePermit : IAsyncDisposable, IDisposable
{
    /// <summary>
    /// Gets the unique permit identifier.
    /// </summary>
    long PermitId { get; }

    /// <summary>
    /// Gets the policy revision under which this permit was granted.
    /// </summary>
    PolicyRevision PolicyRevision { get; }

    /// <summary>
    /// Gets the governed execution stage.
    /// </summary>
    ResourceStageKind Stage { get; }

    /// <summary>
    /// Gets the number of byte credits reserved by this permit.
    /// </summary>
    long ReservedBytes { get; }
}

/// <summary>
/// Authoritative admission control port governing hierarchical quotas, cross-cutting source/domain/IP limits,
/// non-refundable rate tokens, stage permits, and byte budgets (<c>08-CONCURRENCY-OPTIONS.md</c>).
/// </summary>
public interface IResourceGovernor
{
    /// <summary>
    /// Atomically acquires all applicable hierarchical and cross-cutting HTTP concurrency permits,
    /// rate tokens, and initial byte credits.
    /// </summary>
    ValueTask<IResourcePermit> AcquireHttpPermitAsync(
        HttpAdmissionRequest request,
        CancellationToken ct = default);

    /// <summary>
    /// Acquires an execution stage permit (e.g., <see cref="ResourceStageKind.CpuParse"/>, <see cref="ResourceStageKind.Storage"/>).
    /// </summary>
    ValueTask<IResourcePermit> AcquireStagePermitAsync(
        ResourceStageKind stage,
        ResourceScopeKey scope,
        long estimatedBytes = 0,
        CancellationToken ct = default);

    /// <summary>
    /// Acquires a scoped <see cref="ResourceStageKind.JsSandbox"/> permit governed by hierarchical concurrency
    /// ceilings (<c>Global/Tenant/Solution/Spider/Run/Worker</c>) and the worker's JS sandbox stage slot limit.
    /// </summary>
    ValueTask<IResourcePermit> AcquireJsSandboxPermitAsync(
        JsSandboxAdmissionRequest request,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        return AcquireStagePermitAsync(
            ResourceStageKind.JsSandbox,
            new ResourceScopeKey(ResourceScopeKind.Spider, request.SpiderId.Value),
            estimatedBytes: 0,
            ct);
    }

    /// <summary>
    /// Attempts to synchronously reserve additional byte credits without waiting.
    /// </summary>
    bool TryReserveBytes(
        ResourceScopeKey scope,
        long bytes,
        out IResourcePermit? permit);

    /// <summary>
    /// Asynchronously reserves byte credits for streaming or buffered consumption.
    /// </summary>
    ValueTask<IResourcePermit> AcquireBytesAsync(
        ResourceScopeKey scope,
        long bytes,
        CancellationToken ct = default);

    /// <summary>
    /// Retrieves the current policy and occupancy snapshot for <paramref name="scope"/>.
    /// </summary>
    ValueTask<ResourcePolicySnapshot?> GetPolicySnapshotAsync(
        ResourceScopeKey scope,
        CancellationToken ct = default);

    /// <summary>
    /// Applies a versioned dynamic policy update, enforcing drain semantics when limits decrease.
    /// </summary>
    ValueTask<ResourcePolicySnapshot> UpdatePolicyAsync(
        ResourceQuotaPolicy policy,
        CancellationToken ct = default);
}
