using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Lifecycle;
using Maguire.Abstractions.Ports;

namespace Maguire.Scheduling;

/// <summary>
/// Thread-safe in-memory implementation of <see cref="ITriggerStore"/> for unit tests and embedded scenarios.
/// Enforces <c>(plan_id, scheduled_fire_utc)</c> uniqueness and atomic <see cref="OverlapPolicy"/> handling.
/// </summary>
public sealed class InMemoryTriggerStore : ITriggerStore
{
    private readonly Lock _gate = new();
    private readonly TimeProvider _timeProvider;
    private readonly Dictionary<string, TriggerPlanStateRecord> _plans = new(StringComparer.Ordinal);
    private readonly Dictionary<string, TenantId> _planOwners = new(StringComparer.Ordinal);
    private readonly HashSet<(string PlanId, DateTimeOffset ScheduledFireUtc)> _occurrences = [];
    private readonly Dictionary<RunId, RunState> _runStates = new();
    private readonly List<TriggeredOccurrenceRecord> _committedOccurrences = [];
    private long _nextRunId = 1;

    /// <summary>
    /// Initializes a new <see cref="InMemoryTriggerStore"/>.
    /// </summary>
    public InMemoryTriggerStore(TimeProvider? timeProvider = null)
    {
        _timeProvider = timeProvider ?? TimeProvider.System;
    }

    /// <summary>
    /// Gets a snapshot of all committed occurrence records.
    /// </summary>
    public IReadOnlyList<TriggeredOccurrenceRecord> CommittedOccurrences
    {
        get
        {
            using (_gate.EnterScope())
            {
                return [.. _committedOccurrences];
            }
        }
    }

    /// <summary>
    /// Updates an in-memory Run's lifecycle state (useful for testing overlap resolution when Runs finish).
    /// </summary>
    public void SetRunState(RunId runId, RunState state)
    {
        using (_gate.EnterScope())
        {
            _runStates[runId] = state;
        }
    }

    /// <summary>
    /// Gets the tracked lifecycle state for <paramref name="runId"/>, if present.
    /// </summary>
    public RunState? GetRunState(RunId runId)
    {
        using (_gate.EnterScope())
        {
            return _runStates.TryGetValue(runId, out RunState state) ? state : null;
        }
    }

    /// <inheritdoc />
    public ValueTask UpsertPlanAsync(
        TriggerPlanSpec plan,
        DateTimeOffset? initialNextFireAtUtc,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(plan);
        ArgumentException.ThrowIfNullOrWhiteSpace(plan.PlanId);
        ct.ThrowIfCancellationRequested();

        string planId = plan.PlanId.Trim();
        DateTimeOffset now = _timeProvider.GetUtcNow().ToUniversalTime();
        using (_gate.EnterScope())
        {
            TriggerPlanStateRecord? existing = _plans.GetValueOrDefault(planId);
            if (existing is not null && existing.Plan.TenantId != plan.TenantId)
            {
                throw new UnauthorizedAccessException($"Plan '{plan.PlanId}' belongs to another tenant.");
            }

            if (_planOwners.TryGetValue(planId, out TenantId owner))
            {
                if (owner != plan.TenantId)
                {
                    throw new UnauthorizedAccessException($"Plan '{plan.PlanId}' belongs to another tenant.");
                }
            }
            else
            {
                if (existing is null && _committedOccurrences.Any(o => string.Equals(o.PlanId, planId, StringComparison.Ordinal)))
                {
                    throw new InvalidOperationException(
                        $"Plan '{plan.PlanId}' has existing unowned execution history and cannot be claimed.");
                }

                _planOwners[planId] = plan.TenantId;
            }

            _plans[planId] = new TriggerPlanStateRecord(
                plan,
                initialNextFireAtUtc?.ToUniversalTime(),
                existing?.LastFireAtUtc,
                existing?.ActiveRunId,
                now);
        }

        return ValueTask.CompletedTask;
    }

    /// <inheritdoc />
    public ValueTask<TenantId?> GetPlanOwnerTenantAsync(string planId, CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(planId);
        ct.ThrowIfCancellationRequested();

        using (_gate.EnterScope())
        {
            return ValueTask.FromResult(_planOwners.TryGetValue(planId.Trim(), out TenantId owner) ? owner : (TenantId?)null);
        }
    }

    /// <inheritdoc />
    public ValueTask<TriggerPlanStateRecord?> GetPlanAsync(string planId, CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(planId);
        ct.ThrowIfCancellationRequested();

        using (_gate.EnterScope())
        {
            return ValueTask.FromResult(_plans.GetValueOrDefault(planId.Trim()));
        }
    }

    /// <inheritdoc />
    public ValueTask<IReadOnlyList<TriggerPlanStateRecord>> GetDuePlansAsync(
        DateTimeOffset utcNow,
        int maxPlans = 100,
        CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        DateTimeOffset utc = utcNow.ToUniversalTime();

        using (_gate.EnterScope())
        {
            List<TriggerPlanStateRecord> due = _plans.Values
                .Where(p => p.Plan.Enabled && p.NextFireAtUtc.HasValue && p.NextFireAtUtc.Value <= utc)
                .OrderBy(static p => p.NextFireAtUtc!.Value)
                .ThenBy(static p => p.Plan.PlanId, StringComparer.Ordinal)
                .Take(maxPlans)
                .ToList();

            return ValueTask.FromResult<IReadOnlyList<TriggerPlanStateRecord>>(due);
        }
    }

    /// <inheritdoc />
    public ValueTask<bool> SetPlanEnabledAsync(string planId, bool enabled, CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(planId);
        ct.ThrowIfCancellationRequested();
        DateTimeOffset now = _timeProvider.GetUtcNow().ToUniversalTime();

        using (_gate.EnterScope())
        {
            if (!_plans.TryGetValue(planId.Trim(), out TriggerPlanStateRecord? existing))
            {
                return ValueTask.FromResult(false);
            }

            _plans[planId.Trim()] = existing with
            {
                Plan = existing.Plan with { Enabled = enabled },
                UpdatedAtUtc = now,
            };
            return ValueTask.FromResult(true);
        }
    }

    /// <inheritdoc />
    public ValueTask<bool> DeletePlanAsync(string planId, TenantId tenantId, CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(planId);
        ct.ThrowIfCancellationRequested();

        using (_gate.EnterScope())
        {
            if (!_plans.TryGetValue(planId.Trim(), out TriggerPlanStateRecord? existing) ||
                existing.Plan.TenantId != tenantId)
            {
                return ValueTask.FromResult(false);
            }

            return ValueTask.FromResult(_plans.Remove(planId.Trim()));
        }
    }

    /// <inheritdoc />
    public ValueTask<TriggeredOccurrenceRecord?> TryFireOccurrenceAsync(
        TriggerFireRequest request,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        ct.ThrowIfCancellationRequested();

        DateTimeOffset scheduledUtc = request.ScheduledFireUtc.ToUniversalTime();
        DateTimeOffset firedAtUtc = request.FiredAtUtc.ToUniversalTime();
        string fireId = TriggerPlanFireId.Format(request.PlanId, scheduledUtc);

        using (_gate.EnterScope())
        {
            if (!_plans.TryGetValue(request.PlanId, out TriggerPlanStateRecord? existing) ||
                (!existing.Plan.Enabled && !request.AllowDisabledPlan) ||
                existing.Plan.ScheduleRevision != request.ExpectedScheduleRevision)
            {
                return ValueTask.FromResult<TriggeredOccurrenceRecord?>(null);
            }

            if (!_occurrences.Add((request.PlanId, scheduledUtc)))
            {
                return ValueTask.FromResult<TriggeredOccurrenceRecord?>(null);
            }

            bool hasActiveRun = existing.ActiveRunId is RunId activeId &&
                                _runStates.TryGetValue(activeId, out RunState activeState) &&
                                activeState is RunState.Created or RunState.Running or RunState.Pausing or RunState.Paused;

            RunId? createdRunId = null;
            RunId? replacedRunId = null;
            RunId? nextActiveRunId = existing.ActiveRunId;
            string status;
            string? reason = null;

            if (request.RunRequest is null)
            {
                status = string.IsNullOrWhiteSpace(request.SkipStatus) ? "Skipped" : request.SkipStatus.Trim();
                reason = string.IsNullOrWhiteSpace(request.Reason) ? "MisfireSkipped" : request.Reason.Trim();
            }
            else if (hasActiveRun && request.OverlapPolicy == OverlapPolicy.Forbid)
            {
                status = "Skipped";
                reason = "OverlapActiveRun";
            }
            else
            {
                RunState initialState = request.RunRequest.InitialState;
                if (hasActiveRun && request.OverlapPolicy == OverlapPolicy.ReplaceCancelActive && existing.ActiveRunId.HasValue)
                {
                    _runStates[existing.ActiveRunId.Value] = RunState.Cancelled;
                    replacedRunId = existing.ActiveRunId.Value;
                    status = "Replaced";
                    reason = "OverlapReplaced";
                }
                else if (hasActiveRun && request.OverlapPolicy == OverlapPolicy.Queue)
                {
                    initialState = RunState.Created;
                    status = "Queued";
                    reason = "OverlapQueued";
                }
                else
                {
                    status = "Fired";
                    if (!string.IsNullOrWhiteSpace(request.Reason))
                    {
                        reason = request.Reason.Trim();
                    }
                }

                RunId runId = request.RunRequest.RunId ?? new RunId(_nextRunId++);
                _runStates[runId] = initialState;
                createdRunId = runId;
                nextActiveRunId = runId;
            }

            if (request.AdvancePlanCursor)
            {
                _plans[request.PlanId] = existing with
                {
                    Plan = request.MarkPlanCompleted ? existing.Plan with { Enabled = false } : existing.Plan,
                    LastFireAtUtc = scheduledUtc,
                    NextFireAtUtc = request.NextFireAtUtc?.ToUniversalTime(),
                    ActiveRunId = nextActiveRunId,
                    UpdatedAtUtc = firedAtUtc,
                };
            }
            else if (createdRunId.HasValue)
            {
                _plans[request.PlanId] = existing with
                {
                    ActiveRunId = createdRunId,
                    UpdatedAtUtc = firedAtUtc,
                };
            }

            TriggeredOccurrenceRecord record = new(
                request.PlanId,
                scheduledUtc,
                firedAtUtc,
                createdRunId,
                replacedRunId,
                status,
                fireId,
                reason);
            _committedOccurrences.Add(record);
            return ValueTask.FromResult<TriggeredOccurrenceRecord?>(record);
        }
    }

    /// <inheritdoc />
    public ValueTask<PagedQueryResult<PlanCatalogEntry>> QueryPlansCatalogAsync(
        PlansCatalogQuery query,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(query);
        ct.ThrowIfCancellationRequested();

        int clampedLimit = Math.Clamp(query.Limit, 1, 200);
        (bool wildcard, string[] allowedTenants) = ResolveTenantScope(query.AllowedTenantIds, query.TenantId);
        string scopeHash = ComputePlansScopeHash(wildcard, allowedTenants, query);
        string? cursorPlanId = DecodePlanCursor(query.Cursor, scopeHash);

        if (!wildcard && allowedTenants.Length == 0)
        {
            return ValueTask.FromResult(new PagedQueryResult<PlanCatalogEntry>([], null, false));
        }

        using (_gate.EnterScope())
        {
            IEnumerable<TriggerPlanStateRecord> filtered = _plans.Values;
            if (!wildcard)
            {
                HashSet<string> allowedSet = new(allowedTenants, StringComparer.Ordinal);
                filtered = filtered.Where(p => allowedSet.Contains(p.Plan.TenantId.Value));
            }

            if (query.TenantId.HasValue)
            {
                filtered = filtered.Where(p => p.Plan.TenantId == query.TenantId.Value);
            }

            if (query.SpiderId.HasValue)
            {
                filtered = filtered.Where(p => p.Plan.SpiderId == query.SpiderId.Value);
            }

            if (query.Enabled.HasValue)
            {
                filtered = filtered.Where(p => p.Plan.Enabled == query.Enabled.Value);
            }

            if (cursorPlanId is not null)
            {
                filtered = filtered.Where(p => string.CompareOrdinal(p.Plan.PlanId, cursorPlanId) > 0);
            }

            List<TriggerPlanStateRecord> page = filtered
                .OrderBy(static p => p.Plan.PlanId, StringComparer.Ordinal)
                .Take(clampedLimit + 1)
                .ToList();

            bool hasMore = page.Count > clampedLimit;
            if (hasMore)
            {
                page.RemoveAt(page.Count - 1);
            }

            List<PlanCatalogEntry> entries = new(page.Count);
            foreach (TriggerPlanStateRecord planState in page)
            {
                TriggeredOccurrenceRecord? latest = _committedOccurrences
                    .Where(o => string.Equals(o.PlanId, planState.Plan.PlanId, StringComparison.Ordinal))
                    .OrderByDescending(static o => o.ScheduledFireUtc)
                    .FirstOrDefault();

                entries.Add(new PlanCatalogEntry(
                    planState.Plan,
                    planState.NextFireAtUtc,
                    planState.LastFireAtUtc,
                    planState.ActiveRunId,
                    planState.UpdatedAtUtc,
                    latest?.Status,
                    latest?.Reason,
                    latest?.CreatedRunId,
                    latest?.ActualFiredAtUtc));
            }

            string? nextCursor = hasMore && entries.Count > 0
                ? EncodePlanCursor(entries[^1].Plan.PlanId, scopeHash)
                : null;
            return ValueTask.FromResult(new PagedQueryResult<PlanCatalogEntry>(entries, nextCursor, hasMore));
        }
    }

    /// <inheritdoc />
    public ValueTask<PagedQueryResult<PlanExecutionRecord>> QueryPlanExecutionsPagedAsync(
        string planId,
        DateTimeOffset? fromUtc = null,
        DateTimeOffset? toUtc = null,
        string? cursor = null,
        int limit = 50,
        CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(planId);
        ct.ThrowIfCancellationRequested();

        string trimmedPlanId = planId.Trim();
        int clampedLimit = Math.Clamp(limit, 1, 200);
        DateTimeOffset? from = fromUtc?.ToUniversalTime();
        DateTimeOffset? to = toUtc?.ToUniversalTime();
        string scopeHash = ComputeExecutionsScopeHash(trimmedPlanId, from, to);
        long? cursorTicks = DecodeExecutionCursor(cursor, scopeHash);

        using (_gate.EnterScope())
        {
            IEnumerable<TriggeredOccurrenceRecord> filtered = _committedOccurrences
                .Where(o => string.Equals(o.PlanId, trimmedPlanId, StringComparison.Ordinal));

            if (from.HasValue)
            {
                filtered = filtered.Where(o => o.ScheduledFireUtc >= from.Value);
            }

            if (to.HasValue)
            {
                filtered = filtered.Where(o => o.ScheduledFireUtc < to.Value);
            }

            if (cursorTicks.HasValue)
            {
                filtered = filtered.Where(o => o.ScheduledFireUtc.UtcTicks < cursorTicks.Value);
            }

            List<PlanExecutionRecord> rows = filtered
                .OrderByDescending(static o => o.ScheduledFireUtc)
                .Take(clampedLimit + 1)
                .Select(o => new PlanExecutionRecord(
                    o.PlanId,
                    o.FireId ?? TriggerPlanFireId.Format(o.PlanId, o.ScheduledFireUtc),
                    o.ScheduledFireUtc,
                    o.ActualFiredAtUtc,
                    o.Status,
                    o.Reason,
                    o.CreatedRunId,
                    o.ReplacedRunId))
                .ToList();

            bool hasMore = rows.Count > clampedLimit;
            if (hasMore)
            {
                rows.RemoveAt(rows.Count - 1);
            }

            string? nextCursor = hasMore && rows.Count > 0
                ? EncodeExecutionCursor(rows[^1].ScheduledAtUtc.UtcTicks, scopeHash)
                : null;
            return ValueTask.FromResult(new PagedQueryResult<PlanExecutionRecord>(rows, nextCursor, hasMore));
        }
    }

    private static (bool Wildcard, string[] AllowedTenants) ResolveTenantScope(IReadOnlyList<string>? allowed, TenantId? requested)
    {
        if (allowed is null)
        {
            return (true, []);
        }

        if (allowed.Any(static t => string.Equals(t?.Trim(), "*", StringComparison.Ordinal)))
        {
            return (true, []);
        }

        string[] normalized = allowed
            .Where(static t => !string.IsNullOrWhiteSpace(t))
            .Select(static t => t.Trim())
            .Distinct(StringComparer.Ordinal)
            .Order(StringComparer.Ordinal)
            .ToArray();

        if (requested.HasValue && !normalized.Contains(requested.Value.Value, StringComparer.Ordinal))
        {
            throw new UnauthorizedAccessException($"Caller is not authorized for tenant '{requested.Value.Value}'.");
        }

        return (false, normalized);
    }

    private static string ComputePlansScopeHash(bool wildcard, string[] allowedTenants, PlansCatalogQuery query)
    {
        string raw = string.Join(
            '|',
            wildcard ? "*" : string.Join(',', allowedTenants),
            query.TenantId?.Value ?? string.Empty,
            query.SpiderId?.Value ?? string.Empty,
            query.Enabled?.ToString() ?? string.Empty);
        return Convert.ToHexStringLower(SHA256.HashData(Encoding.UTF8.GetBytes(raw)));
    }

    private static string ComputeExecutionsScopeHash(string planId, DateTimeOffset? fromUtc, DateTimeOffset? toUtc)
    {
        string raw = string.Join(
            '|',
            planId,
            fromUtc?.UtcTicks.ToString(System.Globalization.CultureInfo.InvariantCulture) ?? string.Empty,
            toUtc?.UtcTicks.ToString(System.Globalization.CultureInfo.InvariantCulture) ?? string.Empty);
        return Convert.ToHexStringLower(SHA256.HashData(Encoding.UTF8.GetBytes(raw)));
    }

    private static string EncodePlanCursor(string planId, string scopeHash)
    {
        byte[] json = JsonSerializer.SerializeToUtf8Bytes(new PlanCursorPayload(planId, scopeHash));
        return Convert.ToBase64String(json).TrimEnd('=').Replace('+', '-').Replace('/', '_');
    }

    private static string? DecodePlanCursor(string? cursor, string expectedScopeHash)
    {
        if (string.IsNullOrWhiteSpace(cursor))
        {
            return null;
        }

        try
        {
            string b64 = cursor.Trim().Replace('-', '+').Replace('_', '/');
            int pad = b64.Length % 4;
            if (pad > 0)
            {
                b64 += new string('=', 4 - pad);
            }

            PlanCursorPayload? payload = JsonSerializer.Deserialize<PlanCursorPayload>(Convert.FromBase64String(b64));
            if (payload is null || !string.Equals(payload.H, expectedScopeHash, StringComparison.Ordinal))
            {
                throw new ArgumentException("Cursor does not match the current query scope and filters.", nameof(cursor));
            }

            return payload.P;
        }
        catch (FormatException ex)
        {
            throw new ArgumentException("Cursor format is invalid.", nameof(cursor), ex);
        }
        catch (JsonException ex)
        {
            throw new ArgumentException("Cursor payload is invalid.", nameof(cursor), ex);
        }
    }

    private static string EncodeExecutionCursor(long ticks, string scopeHash)
    {
        byte[] json = JsonSerializer.SerializeToUtf8Bytes(new ExecutionCursorPayload(ticks, scopeHash));
        return Convert.ToBase64String(json).TrimEnd('=').Replace('+', '-').Replace('/', '_');
    }

    private static long? DecodeExecutionCursor(string? cursor, string expectedScopeHash)
    {
        if (string.IsNullOrWhiteSpace(cursor))
        {
            return null;
        }

        try
        {
            string b64 = cursor.Trim().Replace('-', '+').Replace('_', '/');
            int pad = b64.Length % 4;
            if (pad > 0)
            {
                b64 += new string('=', 4 - pad);
            }

            ExecutionCursorPayload? payload = JsonSerializer.Deserialize<ExecutionCursorPayload>(Convert.FromBase64String(b64));
            if (payload is null || !string.Equals(payload.H, expectedScopeHash, StringComparison.Ordinal))
            {
                throw new ArgumentException("Cursor does not match the current plan execution query scope.", nameof(cursor));
            }

            return payload.T;
        }
        catch (FormatException ex)
        {
            throw new ArgumentException("Cursor format is invalid.", nameof(cursor), ex);
        }
        catch (JsonException ex)
        {
            throw new ArgumentException("Cursor payload is invalid.", nameof(cursor), ex);
        }
    }

    private sealed record PlanCursorPayload(string P, string H);

    private sealed record ExecutionCursorPayload(long T, string H);
}
