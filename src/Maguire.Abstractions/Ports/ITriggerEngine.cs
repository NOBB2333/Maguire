using Maguire.Abstractions.Identifiers;

namespace Maguire.Abstractions.Ports;

/// <summary>
/// Defines how missed scheduled trigger occurrences are handled when evaluating overdue plans (<c>TECHNICAL-SPEC.md</c> §8.3).
/// </summary>
public enum MisfirePolicy
{
    /// <summary>
    /// Skip missed occurrences and advance directly to the next future occurrence.
    /// </summary>
    Skip = 0,

    /// <summary>
    /// Coalesce any missed occurrences into a single immediate trigger and advance past <c>utcNow</c>.
    /// </summary>
    FireOnceCoalesced = 1,

    /// <summary>
    /// Catch up missed occurrences in bounded batches up to <see cref="TriggerPlanSpec.MaxCatchUpCount"/>.
    /// </summary>
    CatchUpBounded = 2,
}

/// <summary>
/// Defines how a scheduled trigger behaves if a previously triggered Run for the same plan is still active.
/// </summary>
public enum OverlapPolicy
{
    /// <summary>
    /// Always allow concurrent overlapping Runs.
    /// </summary>
    Allow = 0,

    /// <summary>
    /// Create the new Run in <see cref="Lifecycle.RunState.Created"/> queued state while the prior Run finishes.
    /// </summary>
    Queue = 1,

    /// <summary>
    /// Skip creating a new Run while an active Run exists for this plan (still records the occurrence).
    /// </summary>
    Forbid = 2,

    /// <summary>
    /// Atomically cancel the active Run and replace it with the newly triggered Run.
    /// </summary>
    ReplaceCancelActive = 3,
}

/// <summary>
/// Durable schedule specification registered with <see cref="ITriggerEngine"/> (<c>TECHNICAL-SPEC.md</c> §8.3).
/// </summary>
/// <param name="PlanId">Unique plan identifier.</param>
/// <param name="TenantId">Owning tenant.</param>
/// <param name="SpiderId">Target spider.</param>
/// <param name="CronExpression">Optional Cron expression parsed via Cronos (5-field or 6-field with seconds).</param>
/// <param name="Interval">Optional fixed recurrence interval.</param>
/// <param name="TimeZoneId">IANA or system timezone identifier for DST-aware firing.</param>
/// <param name="Enabled">Whether the plan is enabled.</param>
/// <param name="SolutionId">Owning solution identifier (defaults to <c>"default"</c> when omitted).</param>
/// <param name="SpiderVersion">Pinned spider version snapshot (defaults to placeholder version when omitted).</param>
/// <param name="OneShotAtUtc">Optional one-shot UTC trigger time.</param>
/// <param name="MisfirePolicy">Misfire handling policy.</param>
/// <param name="OverlapPolicy">Concurrent Run overlap policy.</param>
/// <param name="MaxCatchUpCount">Maximum occurrences fired per sweep under <see cref="MisfirePolicy.CatchUpBounded"/>.</param>
/// <param name="ExcludedDates">Optional local calendar dates (in <paramref name="TimeZoneId"/>) excluded from firing.</param>
/// <param name="ScheduleRevision">Monotonic schedule revision.</param>
/// <param name="IdempotencyPrefix">Optional prefix for triggered Run idempotency keys.</param>
/// <param name="TargetOperation">Optional operation identifier materialized as a seed <see cref="Models.TaskKind.Operation"/> task when triggered.</param>
/// <param name="InputUtf8Json">Optional UTF-8 JSON business input for the triggered seed task.</param>
/// <param name="SourceId">Source identifier for triggered seed tasks (defaults to <c>"scheduled"</c>).</param>
/// <param name="AuthorizationScope">Authorization scope for triggered seed tasks (defaults to <c>"default"</c>).</param>
/// <param name="SealInput">Whether triggered Runs with a seed operation are immediately input-sealed (defaults to <see langword="true"/>).</param>
/// <param name="RootMaxAttempts">Authoritative retry budget (<c>1</c> for non-retryable operations, <c>3</c> by default).</param>
public sealed record TriggerPlanSpec(
    string PlanId,
    TenantId TenantId,
    SpiderId SpiderId,
    string? CronExpression,
    TimeSpan? Interval,
    string TimeZoneId = "UTC",
    bool Enabled = true,
    SolutionId? SolutionId = null,
    SpiderVersionId? SpiderVersion = null,
    DateTimeOffset? OneShotAtUtc = null,
    MisfirePolicy MisfirePolicy = MisfirePolicy.FireOnceCoalesced,
    OverlapPolicy OverlapPolicy = OverlapPolicy.Allow,
    int MaxCatchUpCount = 5,
    IReadOnlyList<DateOnly>? ExcludedDates = null,
    long ScheduleRevision = 1,
    string? IdempotencyPrefix = null,
    string? TargetOperation = null,
    ReadOnlyMemory<byte>? InputUtf8Json = null,
    string SourceId = "scheduled",
    string AuthorizationScope = "default",
    bool SealInput = true,
    int RootMaxAttempts = 3);

/// <summary>
/// Authoritative persisted schedule state projection stored by <see cref="ITriggerStore"/>.
/// </summary>
/// <param name="Plan">Normalized plan specification.</param>
/// <param name="NextFireAtUtc">Next scheduled UTC fire timestamp, or <see langword="null"/> when completed/unscheduled.</param>
/// <param name="LastFireAtUtc">Most recent scheduled fire timestamp, if any.</param>
/// <param name="ActiveRunId">Most recently triggered Run identifier tracked for overlap control.</param>
/// <param name="UpdatedAtUtc">Last state update UTC timestamp.</param>
public sealed record TriggerPlanStateRecord(
    TriggerPlanSpec Plan,
    DateTimeOffset? NextFireAtUtc,
    DateTimeOffset? LastFireAtUtc,
    RunId? ActiveRunId,
    DateTimeOffset UpdatedAtUtc);

/// <summary>
/// Atomic occurrence-commit request passed to <see cref="ITriggerStore.TryFireOccurrenceAsync"/>.
/// </summary>
/// <param name="PlanId">Target schedule plan identifier.</param>
/// <param name="ExpectedScheduleRevision">Expected schedule revision fence.</param>
/// <param name="ScheduledFireUtc">Deterministic scheduled fire timestamp forming the occurrence primary key.</param>
/// <param name="NextFireAtUtc">Computed next scheduled fire timestamp after this occurrence.</param>
/// <param name="FiredAtUtc">Actual UTC evaluation timestamp.</param>
/// <param name="RunRequest">Run creation request when a Run should be created; <see langword="null"/> for skip records.</param>
/// <param name="OverlapPolicy">Overlap enforcement mode.</param>
/// <param name="MarkPlanCompleted">Whether to disable the plan after this firing (e.g., one-shot).</param>
/// <param name="SkipStatus">Optional explicit status string when <paramref name="RunRequest"/> is <see langword="null"/>.</param>
/// <param name="Reason">Optional sanitized decision reason (e.g., <c>"OverlapActiveRun"</c>, <c>"MisfireSkipped"</c>, <c>"MisfireCoalesced"</c>).</param>
/// <param name="AdvancePlanCursor">Whether committing this occurrence advances <c>last_fire_at</c>/<c>next_fire_at</c>/<c>active_run_id</c> (false for supplemental coalesced/skipped history rows or manual triggers).</param>
/// <param name="AllowDisabledPlan">Whether to permit firing even when <c>enabled</c> is <see langword="false"/> (used by manual <c>POST /v1/plans/{id}/trigger</c>).</param>
public sealed record TriggerFireRequest(
    string PlanId,
    long ExpectedScheduleRevision,
    DateTimeOffset ScheduledFireUtc,
    DateTimeOffset? NextFireAtUtc,
    DateTimeOffset FiredAtUtc,
    CreateRunRequest? RunRequest,
    OverlapPolicy OverlapPolicy,
    bool MarkPlanCompleted = false,
    string? SkipStatus = null,
    string? Reason = null,
    bool AdvancePlanCursor = true,
    bool AllowDisabledPlan = false);

/// <summary>
/// Durably committed occurrence record returned when <see cref="ITriggerStore.TryFireOccurrenceAsync"/> succeeds.
/// </summary>
/// <param name="PlanId">Schedule plan identifier.</param>
/// <param name="ScheduledFireUtc">Unique scheduled occurrence UTC timestamp.</param>
/// <param name="ActualFiredAtUtc">Actual commit UTC timestamp.</param>
/// <param name="CreatedRunId">Created Run identifier, or <see langword="null"/> when skipped.</param>
/// <param name="ReplacedRunId">Previously active Run identifier cancelled under <see cref="OverlapPolicy.ReplaceCancelActive"/>.</param>
/// <param name="Status">Recorded occurrence status (<c>Fired</c>, <c>Queued</c>, <c>Replaced</c>, <c>Skipped</c>, <c>Failed</c>, or fail-closed plugin/metadata rejection codes).</param>
/// <param name="FireId">Deterministic occurrence identifier (<c>{planId}:{yyyyMMddHHmmssfff}</c>).</param>
/// <param name="Reason">Optional sanitized decision reason.</param>
public sealed record TriggeredOccurrenceRecord(
    string PlanId,
    DateTimeOffset ScheduledFireUtc,
    DateTimeOffset ActualFiredAtUtc,
    RunId? CreatedRunId,
    RunId? ReplacedRunId,
    string Status,
    string? FireId = null,
    string? Reason = null);

/// <summary>
/// Deterministic formatter for logical schedule occurrence identifiers (<c>F02</c>).
/// </summary>
public static class TriggerPlanFireId
{
    /// <summary>
    /// Formats the deterministic <c>fire_id</c> for <paramref name="planId"/> and <paramref name="scheduledFireUtc"/>.
    /// </summary>
    public static string Format(string planId, DateTimeOffset scheduledFireUtc) =>
        $"{planId}:{scheduledFireUtc.ToUniversalTime().UtcDateTime.ToString("yyyyMMddHHmmssfff", System.Globalization.CultureInfo.InvariantCulture)}";
}

/// <summary>
/// Filter and keyset-pagination specification for <see cref="ITriggerStore.QueryPlansCatalogAsync"/> (<c>F02</c>).
/// </summary>
public sealed record PlansCatalogQuery(
    IReadOnlyList<string>? AllowedTenantIds = null,
    TenantId? TenantId = null,
    SpiderId? SpiderId = null,
    bool? Enabled = null,
    string? Cursor = null,
    int Limit = 50);

/// <summary>
/// Plan catalog row enriched with the latest persisted execution occurrence (<c>F02</c>).
/// </summary>
public sealed record PlanCatalogEntry(
    TriggerPlanSpec Plan,
    DateTimeOffset? NextFireAtUtc,
    DateTimeOffset? LastFireAtUtc,
    RunId? ActiveRunId,
    DateTimeOffset UpdatedAtUtc,
    string? LastStatus,
    string? LastReason,
    RunId? LastRunId,
    DateTimeOffset? LastOccurrenceFiredAtUtc);

/// <summary>
/// Durable logical occurrence decision row returned by <see cref="ITriggerStore.QueryPlanExecutionsPagedAsync"/> (<c>F02</c>).
/// </summary>
public sealed record PlanExecutionRecord(
    string PlanId,
    string FireId,
    DateTimeOffset ScheduledAtUtc,
    DateTimeOffset ActualTriggeredAtUtc,
    string Status,
    string? Reason,
    RunId? RunId,
    RunId? ReplacedRunId);

/// <summary>
/// Authoritative persistence port for durable trigger plans and atomic occurrence-plus-Run commits (<c>A09</c>, <c>P17</c>).
/// </summary>
public interface ITriggerStore
{
    /// <summary>
    /// Creates or updates a durable schedule plan and sets its initial next-fire timestamp.
    /// </summary>
    ValueTask UpsertPlanAsync(
        TriggerPlanSpec plan,
        DateTimeOffset? initialNextFireAtUtc,
        CancellationToken ct = default);

    /// <summary>
    /// Retrieves a durable schedule plan state record if it exists.
    /// </summary>
    ValueTask<TriggerPlanStateRecord?> GetPlanAsync(
        string planId,
        CancellationToken ct = default);

    /// <summary>
    /// Returns the permanently registered owning tenant for <paramref name="planId"/>, or <see langword="null"/> if never owned.
    /// </summary>
    async ValueTask<TenantId?> GetPlanOwnerTenantAsync(
        string planId,
        CancellationToken ct = default) =>
        (await GetPlanAsync(planId, ct).ConfigureAwait(false))?.Plan.TenantId;

    /// <summary>
    /// Returns enabled plans whose <c>next_fire_at_utc &lt;= utcNow</c>, ordered by due timestamp.
    /// </summary>
    ValueTask<IReadOnlyList<TriggerPlanStateRecord>> GetDuePlansAsync(
        DateTimeOffset utcNow,
        int maxPlans = 100,
        CancellationToken ct = default);

    /// <summary>
    /// Enables or pauses a schedule plan.
    /// </summary>
    ValueTask<bool> SetPlanEnabledAsync(
        string planId,
        bool enabled,
        CancellationToken ct = default);

    /// <summary>
    /// Atomically persists <c>(plan_id, scheduled_fire_utc)</c> uniqueness, enforces <see cref="OverlapPolicy"/>,
    /// creates the <c>Run</c> in <c>runtime.run</c> (when applicable), and advances <c>next_fire_at</c> in ONE transaction.
    /// Returns <see langword="null"/> if the occurrence was already committed by another coordinator or revision changed.
    /// </summary>
    ValueTask<TriggeredOccurrenceRecord?> TryFireOccurrenceAsync(
        TriggerFireRequest request,
        CancellationToken ct = default);

    /// <summary>
    /// Queries scheduled plans with keyset pagination and latest occurrence summary (<c>F02</c>).
    /// </summary>
    ValueTask<PagedQueryResult<PlanCatalogEntry>> QueryPlansCatalogAsync(
        PlansCatalogQuery query,
        CancellationToken ct = default);

    /// <summary>
    /// Queries persisted execution decisions for <paramref name="planId"/> ordered by <c>scheduled_fire_utc DESC</c> (<c>F02</c>).
    /// </summary>
    ValueTask<PagedQueryResult<PlanExecutionRecord>> QueryPlanExecutionsPagedAsync(
        string planId,
        DateTimeOffset? fromUtc = null,
        DateTimeOffset? toUtc = null,
        string? cursor = null,
        int limit = 50,
        CancellationToken ct = default);

    /// <summary>
    /// Deletes a durable schedule plan owned by <paramref name="tenantId"/> while preserving historical occurrence audit rows.
    /// </summary>
    /// <returns><see langword="true"/> if deleted; <see langword="false"/> if not found for <paramref name="tenantId"/>.</returns>
    ValueTask<bool> DeletePlanAsync(
        string planId,
        TenantId tenantId,
        CancellationToken ct = default) =>
        throw new NotSupportedException("DeletePlanAsync is not implemented by this ITriggerStore.");
}

/// <summary>
/// Port for durable Cron/interval/event trigger scheduling (never relies on Quartz or Hangfire).
/// </summary>
public interface ITriggerEngine
{
    /// <summary>
    /// Registers or updates a schedule plan.
    /// </summary>
    ValueTask RegisterPlanAsync(TriggerPlanSpec plan, CancellationToken ct = default);

    /// <summary>
    /// Evaluates and triggers due plans up to <paramref name="utcNow"/>, returning triggered occurrence count.
    /// </summary>
    ValueTask<int> TriggerDuePlansAsync(DateTimeOffset utcNow, CancellationToken ct = default);

    /// <summary>
    /// Pauses an active schedule plan.
    /// </summary>
    ValueTask<bool> PausePlanAsync(string planId, CancellationToken ct = default);

    /// <summary>
    /// Resumes a paused schedule plan.
    /// </summary>
    ValueTask<bool> ResumePlanAsync(string planId, CancellationToken ct = default);
}
