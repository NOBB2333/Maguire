using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Observability;

namespace Maguire.Abstractions.Ports;

/// <summary>
/// Lifecycle state of an authoritative cluster quota grant (<c>TECHNICAL-SPEC.md</c> §12.3.4, <c>A01</c>).
/// </summary>
public enum QuotaGrantState
{
    /// <summary>
    /// Grant is active and holds unreturned concurrency slots on the owning worker incarnation.
    /// </summary>
    Active = 0,

    /// <summary>
    /// All granted concurrency slots have been settled (completed or returned unused).
    /// </summary>
    Completed = 1,

    /// <summary>
    /// Grant TTL expired with unreturned credits; slots remain frozen (unavailable for re-issuance) until worker stop confirmation.
    /// </summary>
    FrozenInFlight = 2,

    /// <summary>
    /// Owning worker incarnation was confirmed stopped/fenced and frozen concurrency slots were safely reclaimed.
    /// </summary>
    ReclaimedAfterFence = 3,
}

/// <summary>
/// Hierarchical and cross-cutting concurrency limits matching <c>08-CONCURRENCY-OPTIONS.md</c> §1.
/// Note: <c>0</c> explicitly forbids new admissions; <see langword="null"/> imposes no additional limit at that scope.
/// </summary>
public sealed class ConcurrencyLimitOptions
{
    /// <summary>
    /// Gets or sets the cluster-wide concurrent request ceiling.
    /// </summary>
    public int? GlobalRequests { get; set; }

    /// <summary>
    /// Gets or sets the default per-worker concurrent request ceiling.
    /// </summary>
    public int? PerWorkerRequests { get; set; }

    /// <summary>
    /// Gets or sets the default per-tenant concurrent request ceiling.
    /// </summary>
    public int? PerTenantRequests { get; set; }

    /// <summary>
    /// Gets or sets the default per-solution concurrent request ceiling.
    /// </summary>
    public int? PerSolutionRequests { get; set; }

    /// <summary>
    /// Gets or sets the default per-spider concurrent request ceiling.
    /// </summary>
    public int? PerSpiderRequests { get; set; }

    /// <summary>
    /// Gets or sets the default per-run concurrent request ceiling.
    /// </summary>
    public int? PerRunRequests { get; set; }

    /// <summary>
    /// Gets or sets the default per-source concurrent request ceiling.
    /// </summary>
    public int? PerSourceRequests { get; set; }

    /// <summary>
    /// Gets or sets the default per-domain concurrent request ceiling.
    /// </summary>
    public int? PerDomainRequests { get; set; }

    /// <summary>
    /// Gets or sets the default per-IP concurrent request ceiling.
    /// </summary>
    public int? PerIpRequests { get; set; }
}

/// <summary>
/// Rate-limiting options matching <c>08-CONCURRENCY-OPTIONS.md</c> §1.
/// </summary>
public sealed class RateLimitOptions
{
    /// <summary>
    /// Gets or sets the global requests-per-second limit.
    /// </summary>
    public double? GlobalRps { get; set; }

    /// <summary>
    /// Gets or sets the default per-source requests-per-second limit.
    /// </summary>
    public double? PerSourceRps { get; set; }
}

/// <summary>
/// Worker-local execution stage concurrency limits matching <c>08-CONCURRENCY-OPTIONS.md</c> §1.
/// </summary>
public sealed class PipelineSlotOptions
{
    /// <summary>
    /// Gets or sets local CPU parse slot concurrency (defaults to 16).
    /// </summary>
    public int ParseSlots { get; set; } = 16;

    /// <summary>
    /// Gets or sets local storage commit slot concurrency (defaults to 32).
    /// </summary>
    public int StorageSlots { get; set; } = 32;

    /// <summary>
    /// Gets or sets local file transfer slot concurrency (defaults to 20).
    /// </summary>
    public int FileSlots { get; set; } = 20;

    /// <summary>
    /// Gets or sets local isolated browser slot concurrency (defaults to 5).
    /// </summary>
    public int BrowserSlots { get; set; } = 5;

    /// <summary>
    /// Gets or sets local isolated JavaScript sandbox slot concurrency (defaults to 4).
    /// </summary>
    public int JsSandboxSlots { get; set; } = 4;
}

/// <summary>
/// Worker-local buffered memory budget options matching <c>08-CONCURRENCY-OPTIONS.md</c> §1.
/// </summary>
public sealed class ResourceBudgetOptions
{
    /// <summary>
    /// Gets or sets the maximum buffered response bytes per worker (defaults to 512 MiB).
    /// </summary>
    public long MaxBufferedBytesPerWorker { get; set; } = 536_870_912;
}

/// <summary>
/// Feedback auto-throttling options strictly bounded inside hard quota limits (<c>08-CONCURRENCY-OPTIONS.md</c> §1–2).
/// </summary>
public sealed class AutoThrottleOptions
{
    /// <summary>
    /// Gets or sets whether adaptive throttling feedback is enabled.
    /// </summary>
    public bool Enabled { get; set; }

    /// <summary>
    /// Gets or sets the minimum adaptive concurrency floor.
    /// </summary>
    public int MinConcurrency { get; set; } = 1;

    /// <summary>
    /// Gets or sets the maximum adaptive concurrency ceiling (never exceeds hard quota).
    /// </summary>
    public int MaxConcurrency { get; set; } = 200;

    /// <summary>
    /// Gets or sets the target response latency threshold used by feedback control.
    /// </summary>
    public TimeSpan TargetLatency { get; set; } = TimeSpan.FromMilliseconds(250);

    /// <summary>
    /// Gets or sets the transient error ratio threshold above which concurrency backs off.
    /// </summary>
    public double ErrorRateThreshold { get; set; } = 0.05;

    /// <summary>
    /// Gets or sets the hard upper bound on distinct scope entries tracked by <c>AutoThrottleController</c> (default 4,096; P18).
    /// </summary>
    public int MaxTrackedScopes { get; set; } = 4_096;

    /// <summary>
    /// Gets or sets the idle duration after which untouched scope entries may be evicted (default 30 minutes; P18).
    /// </summary>
    public TimeSpan IdleScopeEvictionThreshold { get; set; } = TimeSpan.FromMinutes(30);
}

/// <summary>
/// Root concurrency, rate limit, pipeline slot, byte budget, and auto-throttle options (<c>08-CONCURRENCY-OPTIONS.md</c> §1).
/// </summary>
public sealed class MaguireConcurrencyOptions
{
    /// <summary>
    /// Gets the hierarchical and cross-cutting concurrency limit configuration.
    /// </summary>
    public ConcurrencyLimitOptions Concurrency { get; init; } = new();

    /// <summary>
    /// Gets the rate limit configuration.
    /// </summary>
    public RateLimitOptions RateLimit { get; init; } = new();

    /// <summary>
    /// Gets the execution stage slot configuration.
    /// </summary>
    public PipelineSlotOptions Pipeline { get; init; } = new();

    /// <summary>
    /// Gets the worker byte budget configuration.
    /// </summary>
    public ResourceBudgetOptions Resource { get; init; } = new();

    /// <summary>
    /// Gets the bounded auto-throttle configuration.
    /// </summary>
    public AutoThrottleOptions AutoThrottle { get; init; } = new();
}

/// <summary>
/// Request to atomically acquire a batch of concurrency and optional rate tokens across a canonical scope vector.
/// </summary>
/// <param name="Worker">Requesting worker identity (logical id + incarnation).</param>
/// <param name="Scopes">Canonical sorted vector of applicable scope keys.</param>
/// <param name="RequestedCount">Requested batch credit count (<c>&gt;= 1</c>).</param>
/// <param name="ConsumeRateTokens">Whether non-refundable rate tokens must be consumed on grant issuance.</param>
/// <param name="GrantTtl">Lease validity duration for unreturned local batch credits (defaults to 30 seconds).</param>
/// <param name="GrantId">Optional caller-supplied grant identifier.</param>
public sealed record QuotaGrantRequest(
    WorkerIdentity Worker,
    IReadOnlyList<ResourceScopeKey> Scopes,
    int RequestedCount,
    bool ConsumeRateTokens,
    TimeSpan? GrantTtl = null,
    string? GrantId = null);

/// <summary>
/// Authoritative grant receipt returned by <see cref="IQuotaGrantAuthority.TryAcquireGrantAsync"/>.
/// </summary>
/// <param name="GrantId">Unique authoritative grant identifier.</param>
/// <param name="GrantedCount">Granted credit count (<c>0</c> if denied or fenced).</param>
/// <param name="EffectiveMinPolicyRevision">Minimum policy revision across constrained scopes.</param>
/// <param name="WaitReason">Primary wait reason when <see cref="GrantedCount"/> is <c>0</c>.</param>
/// <param name="ExpiresAtUtc">UTC expiry timestamp of the grant lease.</param>
/// <param name="State">Authoritative grant state.</param>
/// <param name="SuggestedRetryDelay">Optional suggested retry delay when rate-limited.</param>
/// <param name="ScopeRevisions">Effective per-scope revisions observed during grant issuance.</param>
public sealed record QuotaGrantReceipt(
    string GrantId,
    int GrantedCount,
    PolicyRevision EffectiveMinPolicyRevision,
    ResourceWaitReason WaitReason,
    DateTimeOffset ExpiresAtUtc,
    QuotaGrantState State = QuotaGrantState.Active,
    TimeSpan? SuggestedRetryDelay = null,
    IReadOnlyDictionary<ResourceScopeKey, PolicyRevision>? ScopeRevisions = null);

/// <summary>
/// Authoritative occupancy projection for a single resource scope, separating active from frozen in-flight credits.
/// </summary>
/// <param name="Scope">Target scope key.</param>
/// <param name="PolicyRevision">Current policy revision.</param>
/// <param name="MaxConcurrency">Configured concurrency ceiling (<c>0</c> blocks all new admissions).</param>
/// <param name="MaxRequestsPerSecond">Configured RPS limit, if any.</param>
/// <param name="MaxBufferedBytes">Configured buffered byte budget, if any.</param>
/// <param name="EnforcementState">Current enforcement state.</param>
/// <param name="ActiveConcurrency">Active concurrency slots currently held by non-expired grants.</param>
/// <param name="FrozenConcurrency">Frozen concurrency slots from expired grants awaiting stop confirmation.</param>
/// <param name="AvailableConcurrency">Remaining issuable concurrency slots (<c>max(0, MaxConcurrency - Active - Frozen)</c>).</param>
/// <param name="AvailableRateTokens">Current available rate tokens in the scope bucket, if rate-limited.</param>
public sealed record QuotaScopeOccupancy(
    ResourceScopeKey Scope,
    PolicyRevision PolicyRevision,
    int MaxConcurrency,
    double? MaxRequestsPerSecond,
    long? MaxBufferedBytes,
    PolicyEnforcementState EnforcementState,
    int ActiveConcurrency,
    int FrozenConcurrency,
    int AvailableConcurrency,
    double? AvailableRateTokens);

/// <summary>
/// Authoritative distributed quota grant port (<c>TECHNICAL-SPEC.md</c> §12.3.4, <c>08-CONCURRENCY-OPTIONS.md</c> §4.1).
/// Atomically enforces multi-scope concurrency and non-refundable rate buckets in a single transaction.
/// </summary>
public interface IQuotaGrantAuthority
{
    /// <summary>
    /// Creates or updates a versioned policy for a scope, computing <see cref="PolicyEnforcementState"/>
    /// from active + frozen occupancy and updating rate limits without resetting bucket burst capacity.
    /// </summary>
    ValueTask<ResourcePolicySnapshot> UpsertPolicyAsync(
        ResourceQuotaPolicy policy,
        CancellationToken ct = default);

    /// <summary>
    /// Retrieves the authoritative policy and occupancy snapshot for <paramref name="scope"/>.
    /// </summary>
    ValueTask<ResourcePolicySnapshot?> GetPolicySnapshotAsync(
        ResourceScopeKey scope,
        CancellationToken ct = default);

    /// <summary>
    /// Retrieves detailed occupancy (including active vs frozen concurrency and token level) for <paramref name="scope"/>.
    /// </summary>
    ValueTask<QuotaScopeOccupancy?> GetScopeOccupancyAsync(
        ResourceScopeKey scope,
        CancellationToken ct = default);

    /// <summary>
    /// Atomically checks and deducts concurrency and optional rate tokens across all scopes in <see cref="QuotaGrantRequest.Scopes"/>.
    /// Rejects fenced worker incarnations.
    /// </summary>
    ValueTask<QuotaGrantReceipt> TryAcquireGrantAsync(
        QuotaGrantRequest request,
        CancellationToken ct = default);

    /// <summary>
    /// Idempotently settles completed and unused concurrency credits for <paramref name="grantId"/>.
    /// Never over-returns and never refunds consumed rate tokens.
    /// </summary>
    ValueTask ReturnCreditsAsync(
        string grantId,
        WorkerIdentity worker,
        int completedCount,
        int unusedReturnedCount,
        CancellationToken ct = default);

    /// <summary>
    /// Transitions expired active grants with unreturned credits to <see cref="QuotaGrantState.FrozenInFlight"/>
    /// WITHOUT freeing their concurrency slots back into the available pool (<c>A01 P0</c>).
    /// </summary>
    ValueTask<int> SweepExpiredGrantsAsync(
        DateTimeOffset utcNow,
        CancellationToken ct = default);

    /// <summary>
    /// Fences <paramref name="stoppedWorker"/> incarnation and safely reclaims <see cref="QuotaGrantState.Active"/>
    /// and <see cref="QuotaGrantState.FrozenInFlight"/> concurrency credits belonging to that stopped incarnation.
    /// </summary>
    ValueTask<int> ConfirmWorkerStoppedAsync(
        WorkerIdentity stoppedWorker,
        CancellationToken ct = default);
}

/// <summary>
/// Optional notification surface exposed by <see cref="IQuotaGrantAuthority"/> implementations
/// to trigger prompt recall of unused worker batch credits on policy revisions.
/// </summary>
public interface IQuotaPolicyChangeNotifier
{
    /// <summary>
    /// Raised when a scope policy revision changes.
    /// </summary>
    event Action<ResourceScopeKey, PolicyRevision>? PolicyUpdated;
}

/// <summary>
/// Optional read-only inspection surface exposed by <see cref="IQuotaGrantAuthority"/> implementations (<c>F03</c>).
/// Implementations must never acquire permits or mutate rate tokens when listing scope occupancies.
/// </summary>
public interface IQuotaScopeInspector
{
    /// <summary>
    /// Lists read-only occupancy snapshots for configured quota scopes, optionally filtered by <paramref name="kind"/>.
    /// </summary>
    ValueTask<IReadOnlyList<QuotaScopeOccupancy>> ListScopeOccupanciesAsync(
        ResourceScopeKind? kind = null,
        CancellationToken ct = default);
}
