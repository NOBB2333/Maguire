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
        ct.ThrowIfCancellationRequested();

        DateTimeOffset now = _timeProvider.GetUtcNow().ToUniversalTime();
        using (_gate.EnterScope())
        {
            TriggerPlanStateRecord? existing = _plans.GetValueOrDefault(plan.PlanId);
            _plans[plan.PlanId] = new TriggerPlanStateRecord(
                plan,
                initialNextFireAtUtc?.ToUniversalTime(),
                existing?.LastFireAtUtc,
                existing?.ActiveRunId,
                now);
        }

        return ValueTask.CompletedTask;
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
    public ValueTask<TriggeredOccurrenceRecord?> TryFireOccurrenceAsync(
        TriggerFireRequest request,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        ct.ThrowIfCancellationRequested();

        DateTimeOffset scheduledUtc = request.ScheduledFireUtc.ToUniversalTime();
        DateTimeOffset firedAtUtc = request.FiredAtUtc.ToUniversalTime();

        using (_gate.EnterScope())
        {
            if (!_plans.TryGetValue(request.PlanId, out TriggerPlanStateRecord? existing) ||
                !existing.Plan.Enabled ||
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

            if (request.RunRequest is null)
            {
                status = "SkippedMisfire";
            }
            else if (hasActiveRun && request.OverlapPolicy == OverlapPolicy.Forbid)
            {
                status = "SkippedOverlap";
            }
            else
            {
                RunState initialState = request.RunRequest.InitialState;
                if (hasActiveRun && request.OverlapPolicy == OverlapPolicy.ReplaceCancelActive && existing.ActiveRunId.HasValue)
                {
                    _runStates[existing.ActiveRunId.Value] = RunState.Cancelled;
                    replacedRunId = existing.ActiveRunId.Value;
                    status = "Replaced";
                }
                else if (hasActiveRun && request.OverlapPolicy == OverlapPolicy.Queue)
                {
                    initialState = RunState.Created;
                    status = "Queued";
                }
                else
                {
                    status = "Fired";
                }

                RunId runId = request.RunRequest.RunId ?? new RunId(_nextRunId++);
                _runStates[runId] = initialState;
                createdRunId = runId;
                nextActiveRunId = runId;
            }

            _plans[request.PlanId] = existing with
            {
                Plan = request.MarkPlanCompleted ? existing.Plan with { Enabled = false } : existing.Plan,
                LastFireAtUtc = scheduledUtc,
                NextFireAtUtc = request.NextFireAtUtc?.ToUniversalTime(),
                ActiveRunId = nextActiveRunId,
                UpdatedAtUtc = firedAtUtc,
            };

            TriggeredOccurrenceRecord record = new(
                request.PlanId,
                scheduledUtc,
                firedAtUtc,
                createdRunId,
                replacedRunId,
                status);
            _committedOccurrences.Add(record);
            return ValueTask.FromResult<TriggeredOccurrenceRecord?>(record);
        }
    }
}
